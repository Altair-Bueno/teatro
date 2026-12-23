//! Awaiting the reply of a call.

use alloc::boxed::Box;
use core::fmt;
use core::future::Future;
use core::marker::PhantomData;
use core::pin::Pin;
use core::pin::pin;
use core::time::Duration;

use futures_util::future::Either;
use futures_util::future::select;
use teatro::CallError;
use teatro::NoReply;
use teatro::Undelivered;

use crate::binding::Binding as _;
use crate::binding::Capacity;
use crate::binding::Channels as _;
use crate::binding::Silo;
use crate::context::downcast;
use crate::delivery::local;
use crate::host::ChannelsOf;
use crate::host::Envelope;
use crate::host::Reply;
use crate::host::ReplyReceiver;
use crate::host::Sink;

/// A reply being awaited, resolving to [`CallError::NoReply`] once the
/// silo's response timeout passed since the call was made, however much of
/// it the call spent waiting for room.
pub struct Awaiting<S: Silo, T> {
    silo: &'static S,
    receiver: ReplyReceiver<S>,
    until: Duration,
    reply: PhantomData<fn() -> T>,
    #[cfg(feature = "tracing")]
    call: tracing::Span,
}

impl<S: Silo, T> fmt::Debug for Awaiting<S, T> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("Awaiting")
    }
}

impl<S: Silo, T: 'static> Awaiting<S, T> {
    /// A reply awaited for the silo's response timeout from now on.
    pub(crate) fn new(silo: &'static S, receiver: ReplyReceiver<S>) -> Self {
        Self::ending(silo, receiver, local::until(silo, None))
    }

    /// A reply awaited until `until`.
    pub(crate) const fn ending(
        silo: &'static S,
        receiver: ReplyReceiver<S>,
        until: Duration,
    ) -> Self {
        Self {
            silo,
            receiver,
            until,
            reply: PhantomData,
            #[cfg(feature = "tracing")]
            call: tracing::Span::none(),
        }
    }

    /// [`ending`](Self::ending), for a call whose span is the current one
    /// and lasts until the reply.
    pub(crate) fn called(silo: &'static S, receiver: ReplyReceiver<S>, until: Duration) -> Self {
        Self {
            #[cfg(feature = "tracing")]
            call: tracing::Span::current(),
            ..Self::ending(silo, receiver, until)
        }
    }

    /// Wait for the reply, until the response timeout passed since the call
    /// was made. A reply that is already here is returned even later.
    ///
    /// # Errors
    ///
    /// [`CallError::Refused`] when the call was given up and never ran, as
    /// when a grain on another silo had no room for it until the response
    /// timeout passed, or it expired before its turn. [`CallError::NoReply`]
    /// when the turn failed, the reply was lost, the response timeout passed
    /// while the call was on its way to its grain or there, or nobody knows
    /// whether the call ran.
    pub async fn reply(self) -> Result<T, CallError> {
        let reply = self.outcome().await?;
        downcast::<T>(reply).map_err(|NoReply| CallError::NoReply)
    }

    /// Wait until the grain answered, whatever its reply.
    pub(crate) async fn answered(self) -> Result<(), CallError> {
        self.outcome().await.map(drop)
    }

    async fn outcome(mut self) -> Result<Reply, CallError> {
        let wait = self.until.saturating_sub(self.silo.binding().now());
        let lapsed = pin!(self.silo.binding().sleep(wait));
        let reply = select(ChannelsOf::<S>::recv(&mut self.receiver), lapsed).await;
        let reply = match reply {
            Either::Left((reply, _)) => reply,
            Either::Right(_) if timed_out(self.silo, self.until).await => {
                ChannelsOf::<S>::try_recv(&mut self.receiver)
            }
            Either::Right(_) => None,
        };
        let reply = reply.unwrap_or(Err(CallError::NoReply));
        #[cfg(feature = "tracing")]
        self.call.record(
            "outcome",
            match reply {
                Ok(_) => "ok",
                Err(CallError::Refused) => "refused",
                Err(CallError::NoReply) => "no reply",
            },
        );
        reply
    }
}

/// Whether the calls to other silos given up by `until`, when their caller
/// stops waiting, heard how they ended: the calls grain knows whether each may
/// have run. Without a network, or when that grain has no room to be asked, as
/// on a binding that bounds its mailbox, nobody can tell.
async fn timed_out<S: Silo>(silo: &'static S, until: Duration) -> bool {
    let (answer, mut answered) = ChannelsOf::<S>::channel(Capacity::ONE);
    let asked = silo.network().is_some_and(|network| {
        let msg = crate::cluster::TimeOut { at: until };
        let asking = network.calls.try_deliver(silo, (), msg, |key, msg| {
            Envelope::new(key, msg.into(), Sink::awaiting(answer), None)
        });
        asking.is_ok()
    });
    asked && ChannelsOf::<S>::recv(&mut answered).await.is_some()
}

pub(super) async fn ask<S: Silo, T: 'static, M>(
    awaiting: impl Future<Output = Result<Awaiting<S, T>, Undelivered<M>>>,
) -> Result<T, CallError> {
    match awaiting.await {
        Ok(awaiting) => awaiting.reply().await,
        Err(undelivered) => Err(undelivered.error()),
    }
}

/// Future of a reply awaited through [`LocalCaller`](teatro::LocalCaller).
pub type LocalPending<T> = Pin<Box<dyn Future<Output = Result<T, CallError>>>>;

/// Future of a reply awaited through [`Caller`](teatro::Caller).
pub type SendPending<T> = Pin<Box<dyn Future<Output = Result<T, CallError>> + Send>>;

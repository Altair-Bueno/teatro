//! Awaiting the reply of a call.

use core::fmt;
use core::future::Future;
use core::future::poll_fn;
use core::marker::PhantomData;
use core::pin::Pin;
use core::pin::pin;
use core::task::Context;
use core::task::Poll;
use core::task::ready;
use core::time::Duration;

use teatro::CallError;
use teatro::Undelivered;

use crate::binding::Binding;
use crate::binding::Capacity;
use crate::binding::Channels as _;
use crate::binding::Silo;
use crate::context::downcast;
use crate::delivery;
use crate::handle::SiloHandle;
use crate::host::ChannelsOf;
use crate::host::Envelope;
use crate::host::ReplyReceiver;
use crate::host::Sink;

/// The reply to a call, without a handle of the silo it was made on: who waits
/// for it lends one.
pub(crate) struct Called<S: Silo, T> {
    receiver: ReplyReceiver<S>,
    until: Duration,
    reply: PhantomData<fn() -> T>,
    #[cfg(feature = "tracing")]
    call: tracing::Span,
}

impl<S: Silo, T: 'static> Called<S, T> {
    /// A reply awaited for the silo's response timeout from now on.
    pub(crate) fn new(silo: &SiloHandle<S>, receiver: ReplyReceiver<S>) -> Self {
        Self::ending(receiver, delivery::until::<S>(silo, None))
    }

    /// A reply awaited until `until`.
    pub(crate) const fn ending(receiver: ReplyReceiver<S>, until: Duration) -> Self {
        Self {
            receiver,
            until,
            reply: PhantomData,
            #[cfg(feature = "tracing")]
            call: tracing::Span::none(),
        }
    }

    /// [`ending`](Self::ending), for a call whose span is the current one
    /// and lasts until the reply.
    pub(crate) fn spanned(receiver: ReplyReceiver<S>, until: Duration) -> Self {
        Self {
            #[cfg(feature = "tracing")]
            call: tracing::Span::current(),
            ..Self::ending(receiver, until)
        }
    }

    /// Wait for the reply, as [`Awaiting::reply`] does.
    pub(crate) async fn reply(self, silo: &SiloHandle<S>) -> Result<T, CallError> {
        let mut wait = pin!(self.wait());
        poll_fn(|cx| wait.as_mut().poll_on(silo, cx)).await
    }

    const fn wait(self) -> Wait<S, T> {
        Wait {
            called: Some(self),
            lapsed: None,
            asked: None,
        }
    }

    #[cfg(feature = "tracing")]
    fn record(&self, reply: &Result<crate::host::Reply, CallError>) {
        self.call.record(
            "outcome",
            match reply {
                Ok(_) => "ok",
                Err(CallError::Refused(_)) => "refused",
                Err(CallError::NoReply) => "no reply",
            },
        );
    }
}

/// A reply being awaited, resolving to [`CallError::NoReply`] once the
/// silo's response timeout passed since the call was made, however much of
/// it the call spent waiting for room.
pub struct Awaiting<S: Silo, T> {
    called: Called<S, T>,
    silo: SiloHandle<S>,
}

impl<S: Silo, T> fmt::Debug for Awaiting<S, T> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("Awaiting")
    }
}

impl<S: Silo, T: 'static> Awaiting<S, T> {
    /// The reply to `called`, which was made on `silo`.
    pub(crate) const fn on(silo: SiloHandle<S>, called: Called<S, T>) -> Self {
        Self { called, silo }
    }

    /// Wait for the reply, until the response timeout passed since the call
    /// was made. A reply that is already here is returned even later.
    ///
    /// # Errors
    ///
    /// [`CallError::Refused`] when the call was given up and never ran: with
    /// [`Refusal::Full`](teatro::Refusal::Full) when a grain on another silo
    /// had no room for it until the response timeout passed, and with
    /// [`Refusal::Other`](teatro::Refusal::Other) otherwise, as when it
    /// expired before its turn. [`CallError::NoReply`]
    /// when the turn failed, the reply was lost, the response timeout passed
    /// while the call was on its way to its grain or there, or nobody knows
    /// whether the call ran.
    pub fn reply(self) -> Pending<S, T> {
        Pending {
            wait: self.called.wait(),
            silo: self.silo,
        }
    }
}

pin_project_lite::pin_project! {
    /// The wait for the reply to a call, polled with the silo it was made on.
    struct Wait<S: Silo, T> {
        // Dropped with the reply, as that ends the span of the call.
        called: Option<Called<S, T>>,
        // Made only once there is no reply yet.
        #[pin]
        lapsed: Option<<S::Binding as Binding>::Sleep>,
        // Where the calls grain answers, once the time is up.
        asked: Option<ReplyReceiver<S>>,
    }
}

pin_project_lite::pin_project! {
    /// The future of a reply, as [`Awaiting::reply`] describes it, which
    /// [`Caller`](teatro::Caller) gives on every silo.
    ///
    /// It is `Send` on a [`SharedSilo`](crate::SharedSilo). Once it gave the
    /// reply it stays pending.
    ///
    /// # Examples
    ///
    /// ```
    /// use teatro::CallError;
    /// use teatro_silo::{Pending, SharedSilo};
    ///
    /// fn held<S: SharedSilo, T: 'static>(
    ///     reply: Pending<S, T>,
    /// ) -> impl Future<Output = Result<T, CallError>> + Send {
    ///     reply
    /// }
    /// ```
    #[must_use = "futures do nothing unless polled"]
    pub struct Pending<S: Silo, T> {
        #[pin]
        wait: Wait<S, T>,
        silo: SiloHandle<S>,
    }
}

impl<S: Silo, T> fmt::Debug for Pending<S, T> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("Pending")
    }
}

impl<S: Silo, T: 'static> Future for Pending<S, T> {
    type Output = Result<T, CallError>;

    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        let this = self.project();
        this.wait.poll_on(this.silo, cx)
    }
}

impl<S: Silo, T: 'static> Wait<S, T> {
    fn poll_on(
        self: Pin<&mut Self>,
        silo: &SiloHandle<S>,
        cx: &mut Context<'_>,
    ) -> Poll<Result<T, CallError>> {
        let mut this = self.project();
        let Some(called) = this.called else {
            return Poll::Pending;
        };
        let reply = 'reply: {
            if this.asked.is_none() {
                let received = ChannelsOf::<S>::poll_recv(&mut called.receiver, cx);
                if let Poll::Ready(reply) = received {
                    break 'reply reply;
                }
                if this.lapsed.is_none() {
                    let lapsed = silo.binding().sleep_until(called.until);
                    this.lapsed.set(Some(lapsed));
                }
                if let Some(lapsed) = this.lapsed.as_mut().as_pin_mut() {
                    ready!(lapsed.poll(cx));
                }
                *this.asked = time_out(silo, called.until);
            }
            let answered = match this.asked {
                Some(asked) => ready!(ChannelsOf::<S>::poll_recv(asked, cx)),
                None => None,
            };
            answered.and_then(|_| ChannelsOf::<S>::try_recv(&mut called.receiver))
        };
        let reply = reply.unwrap_or(Err(CallError::NoReply));
        #[cfg(feature = "tracing")]
        called.record(&reply);
        *this.called = None;
        this.lapsed.set(None);
        *this.asked = None;
        Poll::Ready(reply.and_then(|reply| Ok(downcast(reply)?)))
    }
}

/// Have the calls grain end the calls to other silos given up by `until`, when
/// their caller stops waiting: it knows whether each may have run. Gives where
/// it answers once their callers heard. Without a network, or when that grain
/// has no room to be asked, as on a binding that bounds its mailbox, nobody can
/// tell.
fn time_out<S: Silo>(silo: &SiloHandle<S>, until: Duration) -> Option<ReplyReceiver<S>> {
    let network = silo.network()?;
    let (answer, answered) = ChannelsOf::<S>::channel(Capacity::ONE);
    let msg = crate::cluster::TimeOut { at: until };
    let asking = network.calls.try_deliver(silo, (), msg, |key, msg| {
        Envelope::new(key, msg.into(), Sink::awaiting(answer), None)
    });
    asking.is_ok().then_some(answered)
}

/// The reply to a call made on `silo`, once `called` delivered it.
pub(crate) async fn ask<S: Silo, T: 'static, M>(
    silo: &SiloHandle<S>,
    called: impl Future<Output = Result<Called<S, T>, Undelivered<M>>>,
) -> Result<T, CallError> {
    match called.await {
        Ok(called) => called.reply(silo).await,
        Err(undelivered) => Err(undelivered.error()),
    }
}

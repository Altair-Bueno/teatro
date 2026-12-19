use core::convert::Infallible;
use core::fmt;
use core::future::Future;
use core::future::ready;
use core::time::Duration;

use hashbrown::HashMap;
use teatro::Dispatch;
use teatro::Grain;
use teatro::Handle;
use teatro::LocalDispatch;
use teatro::LocalHandle;
use teatro::Message;
use teatro::NoReply;
use teatro::Pinned;
use teatro::SiloOnly;

use super::BufferOf;
use super::Decoder;
use crate::binding::Binding as _;
use crate::binding::Channels as _;
use crate::binding::Silo;
use crate::context::Cx;
use crate::host::ChannelsOf;
use crate::host::ReplySender;

/// The calls a silo awaits from other silos: callers register each before
/// its frame leaves, and the silo's ingress files each reply here.
///
/// Both go through the same mailbox, so a call is always registered before
/// its reply arrives.
#[teatro::interface(name = "_teatro.calls", version = 1, key = (), placement = SiloOnly)]
pub trait CallsApi<S: Silo> {
    #[accepts]
    #[local]
    fn expect(_: Expect<S>);
    #[accepts]
    #[local]
    fn answer(_: Answer<BufferOf<S>>);
    #[accepts]
    #[local]
    fn forget(_: Forget);
}

/// A call `id` is about to leave: its reply, decoded with `decode`, goes to
/// `reply`, unless it arrives after `until`.
#[derive(Message)]
#[message(name = "_teatro.calls.expect", reply = ())]
pub struct Expect<S: Silo> {
    /// Correlation id of the call.
    pub id: u64,
    /// Where the reply goes.
    pub reply: ReplySender<S>,
    /// Reads the reply.
    pub decode: Decoder<S>,
    /// When the caller stops waiting.
    pub until: Duration,
}

impl<S: Silo> fmt::Debug for Expect<S> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Expect")
            .field("id", &self.id)
            .field("until", &self.until)
            .finish_non_exhaustive()
    }
}

/// The reply to call `id` arrived: its encoding, or `None` when the call
/// produced none.
#[derive(Debug, Message)]
#[message(name = "_teatro.calls.answer", reply = (), bounds(B: 'static))]
pub struct Answer<B> {
    /// Correlation id of the call.
    pub id: u64,
    /// The encoded reply.
    pub reply: Option<B>,
}

/// Call `id` never left: stop waiting for it.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Message)]
#[message(name = "_teatro.calls.forget", reply = ())]
pub struct Forget {
    /// Correlation id of the call.
    pub id: u64,
}

struct Pending<S: Silo> {
    reply: ReplySender<S>,
    decode: Decoder<S>,
    until: Duration,
}

/// The grain behind [`CallsApi`].
#[derive(LocalDispatch, Dispatch)]
pub struct Calls<S: Silo> {
    pending: HashMap<u64, Pending<S>>,
    capacity: Option<usize>,
}

impl<S: Silo> fmt::Debug for Calls<S> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Calls")
            .field("pending", &self.pending.len())
            .finish_non_exhaustive()
    }
}

impl<S: Silo> Grain for Calls<S> {
    type Interface = CallsApi<S>;
    type Error = Infallible;
}

impl<S: Silo> Pinned for Calls<S> {}

impl<S: Silo> Calls<S> {
    /// No call awaited yet, and at most `capacity` at once.
    pub(crate) fn new(capacity: Option<usize>) -> Self {
        Self {
            pending: HashMap::new(),
            capacity,
        }
    }

    fn expire(&mut self, silo: &'static S) {
        let now = silo.binding().now();
        self.pending.retain(|_, pending| pending.until > now);
    }

    fn expect(
        &mut self,
        silo: &'static S,
        Expect {
            id,
            reply,
            decode,
            until,
        }: Expect<S>,
    ) {
        self.expire(silo);
        if self
            .capacity
            .is_none_or(|capacity| self.pending.len() < capacity)
        {
            self.pending.insert(
                id,
                Pending {
                    reply,
                    decode,
                    until,
                },
            );
        } else {
            #[cfg(feature = "tracing")]
            tracing::warn!(
                target: crate::trace::CLUSTER,
                pending = self.pending.len(),
                "too many calls awaited from other silos: this one gets no reply"
            );
        }
    }

    fn answer(&mut self, silo: &'static S, Answer { id, reply }: Answer<BufferOf<S>>) {
        self.expire(silo);
        let Some(pending) = self.pending.remove(&id) else {
            return;
        };
        let outcome = silo
            .network()
            .zip(reply)
            .and_then(|(network, reply)| (pending.decode)(&network.codec, reply.as_ref()))
            .ok_or(NoReply);
        let _caller_gone = ChannelsOf::<S>::try_send(&pending.reply, outcome);
    }

    fn forget(&mut self, silo: &'static S, Forget { id }: Forget) {
        self.expire(silo);
        self.pending.remove(&id);
    }
}

macro_rules! handlers {
    ($handle:ident, [$($send:tt)*], [$($bounds:tt)*]) => {
        impl<S: Silo> $handle<Expect<S>, Cx<S, CallsApi<S>>> for Calls<S>
        where
            $($bounds)*
        {
            fn handle(
                &mut self,
                msg: Expect<S>,
                cx: &mut Cx<S, CallsApi<S>>,
            ) -> impl Future<Output = Result<(), Infallible>> $($send)* {
                self.expect(cx.silo(), msg);
                ready(Ok(()))
            }
        }

        impl<S: Silo> $handle<Answer<BufferOf<S>>, Cx<S, CallsApi<S>>> for Calls<S>
        where
            $($bounds)*
        {
            fn handle(
                &mut self,
                msg: Answer<BufferOf<S>>,
                cx: &mut Cx<S, CallsApi<S>>,
            ) -> impl Future<Output = Result<(), Infallible>> $($send)* {
                self.answer(cx.silo(), msg);
                ready(Ok(()))
            }
        }

        impl<S: Silo> $handle<Forget, Cx<S, CallsApi<S>>> for Calls<S>
        where
            $($bounds)*
        {
            fn handle(
                &mut self,
                msg: Forget,
                cx: &mut Cx<S, CallsApi<S>>,
            ) -> impl Future<Output = Result<(), Infallible>> $($send)* {
                self.forget(cx.silo(), msg);
                ready(Ok(()))
            }
        }
    };
}

handlers!(LocalHandle, [], []);
handlers!(Handle, [+ Send], [Self: Send,]);

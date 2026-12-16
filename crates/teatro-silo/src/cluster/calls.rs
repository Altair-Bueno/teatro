use core::convert::Infallible;
use core::fmt;
use core::future::Future;
use core::future::ready;
use core::marker::PhantomData;
use core::time::Duration;

use hashbrown::HashMap;
use teatro::Accepts;
use teatro::Grain;
use teatro::GrainInterface;
use teatro::Message;
use teatro::NoReply;
use teatro::Pinned;
use teatro::SiloOnly;
use teatro::runtime::Access;
use teatro::runtime::Dispatch;
use teatro::runtime::LocalDispatch;
use teatro::runtime::Respond;

use super::BufferOf;
use super::Decoder;
use crate::binding::Binding as _;
use crate::binding::Channels as _;
use crate::binding::Silo;
use crate::context::Cx;
use crate::context::Responder;
use crate::host::ChannelsOf;
use crate::host::ReplySender;

/// The calls a silo awaits from other silos: callers register each before
/// its frame leaves, and the silo's ingress files each reply here.
///
/// Both go through the same mailbox, so a call is always registered before
/// its reply arrives.
pub struct CallsApi<S>(PhantomData<fn() -> S>);

impl<S> fmt::Debug for CallsApi<S> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("CallsApi")
    }
}

impl<S: Silo> GrainInterface for CallsApi<S> {
    const NAME: &'static str = "teatro.calls";
    const VERSION: u16 = 1;
    type Key = ();
    type Request = CallsRequest<S>;
    type Placement = SiloOnly;
}

/// Mailbox of [`CallsApi`].
pub enum CallsRequest<S: Silo> {
    /// See [`Expect`].
    Expect(Expect<S>),
    /// See [`Answer`].
    Answer(Answer<BufferOf<S>>),
    /// See [`Forget`].
    Forget(Forget),
}

impl<S: Silo> fmt::Debug for CallsRequest<S> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Expect(expect) => f.debug_tuple("Expect").field(expect).finish(),
            Self::Answer(answer) => f.debug_tuple("Answer").field(answer).finish(),
            Self::Forget(forget) => f.debug_tuple("Forget").field(forget).finish(),
        }
    }
}

/// A call `id` is about to leave: its reply, decoded with `decode`, goes to
/// `reply`, unless it arrives after `until`.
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

impl<S: Silo> Message for Expect<S> {
    const NAME: &'static str = "teatro.calls.expect";
    type Reply = ();
}

impl<S: Silo> From<Expect<S>> for CallsRequest<S> {
    fn from(msg: Expect<S>) -> Self {
        Self::Expect(msg)
    }
}

impl<S: Silo> Accepts<Expect<S>> for CallsApi<S> {}

/// The reply to call `id` arrived: its encoding, or `None` when the call
/// produced none.
#[derive(Debug)]
pub struct Answer<B> {
    /// Correlation id of the call.
    pub id: u64,
    /// The encoded reply.
    pub reply: Option<B>,
}

impl<B: 'static> Message for Answer<B> {
    const NAME: &'static str = "teatro.calls.answer";
    type Reply = ();
}

impl<S: Silo> From<Answer<BufferOf<S>>> for CallsRequest<S> {
    fn from(msg: Answer<BufferOf<S>>) -> Self {
        Self::Answer(msg)
    }
}

impl<S: Silo> Accepts<Answer<BufferOf<S>>> for CallsApi<S> {}

/// Call `id` never left: stop waiting for it.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct Forget {
    /// Correlation id of the call.
    pub id: u64,
}

impl Message for Forget {
    const NAME: &'static str = "teatro.calls.forget";
    type Reply = ();
}

impl<S: Silo> From<Forget> for CallsRequest<S> {
    fn from(msg: Forget) -> Self {
        Self::Forget(msg)
    }
}

impl<S: Silo> Accepts<Forget> for CallsApi<S> {}

struct Pending<S: Silo> {
    reply: ReplySender<S>,
    decode: Decoder<S>,
    until: Duration,
}

/// The grain behind [`CallsApi`].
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

    fn handle(&mut self, silo: &'static S, request: CallsRequest<S>) {
        let now = silo.binding().now();
        self.pending.retain(|_, pending| pending.until > now);
        match request {
            CallsRequest::Expect(Expect {
                id,
                reply,
                decode,
                until,
            }) => {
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
            CallsRequest::Answer(Answer { id, reply }) => {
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
            CallsRequest::Forget(Forget { id }) => {
                self.pending.remove(&id);
            }
        }
    }
}

fn respond<S: Silo>(request: &CallsRequest<S>, responder: &mut Responder<S, CallsApi<S>>) {
    match request {
        CallsRequest::Expect(_) => Respond::<Expect<S>>::respond(responder, ()),
        CallsRequest::Answer(_) => Respond::<Answer<BufferOf<S>>>::respond(responder, ()),
        CallsRequest::Forget(_) => Respond::<Forget>::respond(responder, ()),
    }
}

impl<S: Silo> LocalDispatch<Cx<S, CallsApi<S>>, Responder<S, CallsApi<S>>> for Calls<S> {
    fn access(_: &CallsRequest<S>) -> Access {
        Access::Write
    }

    fn dispatch(
        &mut self,
        request: CallsRequest<S>,
        cx: &mut Cx<S, CallsApi<S>>,
        responder: &mut Responder<S, CallsApi<S>>,
    ) -> impl Future<Output = Result<(), Infallible>> {
        respond(&request, responder);
        self.handle(cx.silo(), request);
        ready(Ok(()))
    }

    fn query(
        &self,
        request: CallsRequest<S>,
        _: &mut Cx<S, CallsApi<S>>,
        _: &mut Responder<S, CallsApi<S>>,
    ) -> impl Future<Output = Result<Result<(), Infallible>, CallsRequest<S>>> {
        ready(Err(request))
    }
}

impl<S> Dispatch<Cx<S, CallsApi<S>>, Responder<S, CallsApi<S>>> for Calls<S>
where
    S: Silo + Sync,
    Self: Send + Sync,
    CallsRequest<S>: Send,
{
    fn access(_: &CallsRequest<S>) -> Access {
        Access::Write
    }

    fn dispatch(
        &mut self,
        request: CallsRequest<S>,
        cx: &mut Cx<S, CallsApi<S>>,
        responder: &mut Responder<S, CallsApi<S>>,
    ) -> impl Future<Output = Result<(), Infallible>> + Send {
        respond(&request, responder);
        self.handle(cx.silo(), request);
        ready(Ok(()))
    }

    fn query(
        &self,
        request: CallsRequest<S>,
        _: &mut Cx<S, CallsApi<S>>,
        _: &mut Responder<S, CallsApi<S>>,
    ) -> impl Future<Output = Result<Result<(), Infallible>, CallsRequest<S>>> + Send {
        ready(Err(request))
    }
}

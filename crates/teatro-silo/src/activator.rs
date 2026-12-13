use core::convert::Infallible;
use core::fmt;
use core::future::{Future, ready};
use core::hash::Hash;
use core::marker::PhantomData;

use hashbrown::HashMap;
use teatro::runtime::{Access, Dispatch, LocalDispatch, Respond};
use teatro::{Accepts, Grain, GrainInterface, InterfaceId, Message, Pinned, SiloOnly};

use crate::binding::{Channels as _, Silo};
use crate::context::{Cx, Responder};
use crate::host::{Activate, ChannelsOf, Envelope, Mailbox};

/// The activator of interface `I` on silo `S`: the pinned grain that owns
/// the silo's activations of `I`, starting them on demand and forwarding
/// every request to them.
///
/// Being the only writer to each activation's mailbox, it knows how many
/// requests each activation was given, which is how an idle activation
/// retires without losing a request or racing a fresh activation.
pub struct ActivatorApi<I, S>(PhantomData<fn() -> (I, S)>);

impl<I, S> fmt::Debug for ActivatorApi<I, S> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("ActivatorApi")
    }
}

impl<I: GrainInterface, S: Silo> GrainInterface for ActivatorApi<I, S> {
    const NAME: &'static str = "teatro.activator";
    const VERSION: u16 = 1;
    const PARAMS: &'static [InterfaceId] = &[InterfaceId::of::<I>()];
    type Key = ();
    type Request = ActivatorRequest<I, S>;
    type Placement = SiloOnly;
}

/// Mailbox of [`ActivatorApi`].
pub enum ActivatorRequest<I: GrainInterface, S: Silo> {
    /// See [`Deliver`].
    Deliver(Deliver<I, S>),
    /// See [`Retire`].
    Retire(Retire<I>),
}

impl<I: GrainInterface, S: Silo> fmt::Debug for ActivatorRequest<I, S> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Deliver(Deliver(envelope)) => f.debug_tuple("Deliver").field(envelope).finish(),
            Self::Retire(retire) => f.debug_tuple("Retire").field(retire).finish(),
        }
    }
}

/// Hand a request to the activation of its grain, starting one if needed.
pub struct Deliver<I: GrainInterface, S: Silo>(pub Envelope<I, S>);

impl<I: GrainInterface, S: Silo> fmt::Debug for Deliver<I, S> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_tuple("Deliver").field(&self.0).finish()
    }
}

impl<I: GrainInterface, S: Silo> Message for Deliver<I, S> {
    const NAME: &'static str = "teatro.activator.deliver";
    type Reply = ();
}

impl<I: GrainInterface, S: Silo> From<Deliver<I, S>> for ActivatorRequest<I, S> {
    fn from(msg: Deliver<I, S>) -> Self {
        Self::Deliver(msg)
    }
}

impl<I: GrainInterface, S: Silo> Accepts<Deliver<I, S>> for ActivatorApi<I, S> {}

/// An idle activation asks to end, having taken `handled` requests from its
/// mailbox. The reply is whether it may: only when it was given no more.
pub struct Retire<I: GrainInterface> {
    /// The grain of the activation.
    pub key: I::Key,
    /// How many requests it took from its mailbox.
    pub handled: u64,
}

impl<I: GrainInterface> fmt::Debug for Retire<I> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Retire")
            .field("key", &self.key)
            .field("handled", &self.handled)
            .finish()
    }
}

impl<I: GrainInterface> Message for Retire<I> {
    const NAME: &'static str = "teatro.activator.retire";
    type Reply = bool;
}

impl<I: GrainInterface, S: Silo> From<Retire<I>> for ActivatorRequest<I, S> {
    fn from(msg: Retire<I>) -> Self {
        Self::Retire(msg)
    }
}

impl<I: GrainInterface, S: Silo> Accepts<Retire<I>> for ActivatorApi<I, S> {}

#[derive(Clone, Copy, PartialEq, Eq)]
pub(crate) enum Mode {
    /// One activation per key, kept until it retires.
    PerKey,
    /// A fresh activation for every request.
    PerRequest,
}

struct Slot<I: GrainInterface, S: Silo> {
    mailbox: Mailbox<I, S>,
    forwarded: u64,
}

/// The grain behind [`ActivatorApi`].
pub struct Activator<I: GrainInterface, S: Silo> {
    slots: HashMap<I::Key, Slot<I, S>>,
    activate: Activate<I, S>,
    mode: Mode,
}

impl<I: GrainInterface, S: Silo> fmt::Debug for Activator<I, S> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Activator")
            .field("interface", &I::NAME)
            .field("active", &self.slots.len())
            .finish_non_exhaustive()
    }
}

impl<I: GrainInterface, S: Silo> Grain for Activator<I, S> {
    type Interface = ActivatorApi<I, S>;
    type Error = Infallible;
}

impl<I: GrainInterface, S: Silo> Pinned for Activator<I, S> {}

impl<I: GrainInterface<Key: Hash>, S: Silo> Activator<I, S> {
    pub(crate) fn new(activate: Activate<I, S>, mode: Mode) -> Self {
        Self {
            slots: HashMap::new(),
            activate,
            mode,
        }
    }

    fn start(&mut self, silo: &'static S, envelope: Envelope<I, S>) {
        let key = envelope.key.clone();
        let (mailbox, inbox) = ChannelsOf::<S>::channel();
        if let Err(lost) = ChannelsOf::<S>::try_send(&mailbox, envelope) {
            lost.sink.fail(silo);
            return;
        }
        if self.mode == Mode::PerKey {
            self.slots.insert(
                key.clone(),
                Slot {
                    mailbox,
                    forwarded: 1,
                },
            );
        }
        (self.activate)(silo, key, inbox);
    }

    fn deliver(&mut self, silo: &'static S, envelope: Envelope<I, S>) {
        let Some(slot) = self.slots.get_mut(&envelope.key) else {
            return self.start(silo, envelope);
        };
        match ChannelsOf::<S>::room(&slot.mailbox) {
            None => {
                self.slots.remove(&envelope.key);
                self.start(silo, envelope);
            }
            Some(0) => envelope.sink.fail(silo),
            Some(_) => match ChannelsOf::<S>::try_send(&slot.mailbox, envelope) {
                Ok(()) => slot.forwarded += 1,
                Err(lost) => lost.sink.fail(silo),
            },
        }
    }

    fn retire(&mut self, Retire { key, handled }: Retire<I>) -> bool {
        let idle = self
            .slots
            .get(&key)
            .is_none_or(|slot| slot.forwarded == handled);
        if idle {
            self.slots.remove(&key);
        }
        idle
    }

    fn turn(
        &mut self,
        silo: &'static S,
        request: ActivatorRequest<I, S>,
        responder: &mut Responder,
    ) {
        match request {
            ActivatorRequest::Deliver(Deliver(envelope)) => {
                self.deliver(silo, envelope);
                Respond::<Deliver<I, S>>::respond(responder, ());
            }
            ActivatorRequest::Retire(retire) => {
                let retired = self.retire(retire);
                Respond::<Retire<I>>::respond(responder, retired);
            }
        }
    }
}

impl<I, S> LocalDispatch<Cx<S, ActivatorApi<I, S>>, Responder> for Activator<I, S>
where
    I: GrainInterface<Key: Hash>,
    S: Silo,
{
    fn access(_: &ActivatorRequest<I, S>) -> Access {
        Access::Write
    }

    fn dispatch(
        &mut self,
        request: ActivatorRequest<I, S>,
        cx: &mut Cx<S, ActivatorApi<I, S>>,
        responder: &mut Responder,
    ) -> impl Future<Output = Result<(), Infallible>> {
        self.turn(cx.silo(), request, responder);
        ready(Ok(()))
    }

    fn query(
        &self,
        request: ActivatorRequest<I, S>,
        _: &mut Cx<S, ActivatorApi<I, S>>,
        _: &mut Responder,
    ) -> impl Future<Output = Result<Result<(), Infallible>, ActivatorRequest<I, S>>> {
        ready(Err(request))
    }
}

impl<I, S> Dispatch<Cx<S, ActivatorApi<I, S>>, Responder> for Activator<I, S>
where
    I: GrainInterface<Key: Hash>,
    S: Silo,
    Self: Send + Sync,
    ActivatorRequest<I, S>: Send,
{
    fn access(_: &ActivatorRequest<I, S>) -> Access {
        Access::Write
    }

    fn dispatch(
        &mut self,
        request: ActivatorRequest<I, S>,
        cx: &mut Cx<S, ActivatorApi<I, S>>,
        responder: &mut Responder,
    ) -> impl Future<Output = Result<(), Infallible>> + Send {
        self.turn(cx.silo(), request, responder);
        ready(Ok(()))
    }

    fn query(
        &self,
        request: ActivatorRequest<I, S>,
        _: &mut Cx<S, ActivatorApi<I, S>>,
        _: &mut Responder,
    ) -> impl Future<Output = Result<Result<(), Infallible>, ActivatorRequest<I, S>>> + Send {
        ready(Err(request))
    }
}

use alloc::collections::VecDeque;
use core::convert::Infallible;
use core::fmt;
use core::future::{Future, ready};
use core::hash::Hash;
use core::marker::PhantomData;

use hashbrown::HashMap;
use sync_wrapper::SyncWrapper;
use teatro::runtime::{Access, Dispatch, LocalDispatch, Respond};
use teatro::{Accepts, Grain, GrainInterface, InterfaceId, Message, Pinned, SiloOnly};

use crate::binding::{Capacity, Channels as _, Silo};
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
    /// See [`Drained`].
    Drained(Drained<I>),
    /// See [`Retire`].
    Retire(Retire<I>),
}

impl<I: GrainInterface, S: Silo> fmt::Debug for ActivatorRequest<I, S> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Deliver(Deliver(envelope)) => f.debug_tuple("Deliver").field(envelope).finish(),
            Self::Drained(drained) => f.debug_tuple("Drained").field(drained).finish(),
            Self::Retire(retire) => f.debug_tuple("Retire").field(retire).finish(),
        }
    }
}

/// The activation of `key` took a request from its full mailbox: requests
/// held for it may move in.
pub struct Drained<I: GrainInterface> {
    /// The grain of the activation.
    pub key: I::Key,
}

impl<I: GrainInterface> fmt::Debug for Drained<I> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Drained").field("key", &self.key).finish()
    }
}

impl<I: GrainInterface> Message for Drained<I> {
    const NAME: &'static str = "teatro.activator.drained";
    type Reply = ();
}

impl<I: GrainInterface, S: Silo> From<Drained<I>> for ActivatorRequest<I, S> {
    fn from(msg: Drained<I>) -> Self {
        Self::Drained(msg)
    }
}

impl<I: GrainInterface, S: Silo> Accepts<Drained<I>> for ActivatorApi<I, S> {}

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
    backlog: SyncWrapper<VecDeque<Envelope<I, S>>>,
}

/// The grain behind [`ActivatorApi`].
pub struct Activator<I: GrainInterface, S: Silo> {
    slots: HashMap<I::Key, Slot<I, S>>,
    activate: Activate<I, S>,
    mode: Mode,
    mailbox: Capacity,
    backlog: Capacity,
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

impl<I: GrainInterface, S: Silo> Slot<I, S> {
    /// Move held requests into the mailbox while it has room.
    fn flush(&mut self) {
        while ChannelsOf::<S>::room(&self.mailbox).is_some_and(|room| room > 0) {
            let Some(envelope) = self.backlog.get_mut().pop_front() else {
                return;
            };
            match ChannelsOf::<S>::try_send(&self.mailbox, envelope) {
                Ok(()) => self.forwarded += 1,
                Err(envelope) => return self.backlog.get_mut().push_front(envelope),
            }
        }
    }
}

impl<I: GrainInterface<Key: Hash>, S: Silo> Activator<I, S> {
    pub(crate) fn new(
        activate: Activate<I, S>,
        mode: Mode,
        mailbox: Capacity,
        backlog: Capacity,
    ) -> Self {
        Self {
            slots: HashMap::new(),
            activate,
            mode,
            mailbox,
            backlog,
        }
    }

    /// Start an activation for `envelope`'s grain; a request the silo
    /// cannot start an activation for is dropped, answering no reply.
    fn start(&mut self, silo: &'static S, envelope: Envelope<I, S>) {
        let key = envelope.key.clone();
        let (mailbox, inbox) = ChannelsOf::<S>::channel(self.mailbox);
        if !(self.activate)(silo, key.clone(), inbox, mailbox.clone()) {
            return;
        }
        let Ok(()) = ChannelsOf::<S>::try_send(&mailbox, envelope) else {
            return;
        };
        if self.mode == Mode::PerKey {
            self.slots.insert(
                key,
                Slot {
                    mailbox,
                    forwarded: 1,
                    backlog: SyncWrapper::new(VecDeque::new()),
                },
            );
        }
    }

    fn deliver(&mut self, silo: &'static S, envelope: Envelope<I, S>) {
        let Some(slot) = self.slots.get_mut(&envelope.key) else {
            return self.start(silo, envelope);
        };
        if ChannelsOf::<S>::room(&slot.mailbox).is_none() {
            let held = core::mem::take(slot.backlog.get_mut());
            self.slots.remove(&envelope.key);
            self.start(silo, envelope);
            for envelope in held {
                self.deliver(silo, envelope);
            }
            return;
        }
        let room = match self.backlog {
            Capacity::Unbounded => true,
            Capacity::Bounded(limit) => slot.backlog.get_mut().len() < limit.get(),
        };
        if room {
            slot.backlog.get_mut().push_back(envelope);
            slot.flush();
        }
    }

    fn drained(&mut self, Drained { key }: Drained<I>) {
        if let Some(slot) = self.slots.get_mut(&key) {
            slot.flush();
        }
    }

    fn retire(&mut self, Retire { key, handled }: Retire<I>) -> bool {
        let idle = self
            .slots
            .get_mut(&key)
            .is_none_or(|slot| slot.backlog.get_mut().is_empty() && slot.forwarded == handled);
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
            ActivatorRequest::Drained(drained) => {
                self.drained(drained);
                Respond::<Drained<I>>::respond(responder, ());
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

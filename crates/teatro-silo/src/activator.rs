use core::convert::Infallible;
use core::fmt;
use core::future::Future;
use core::hash::Hash;
use core::marker::PhantomData;

use hashbrown::HashMap;
use teatro::runtime::{Access, Dispatch, LocalDispatch, Respond};
use teatro::system::{Spawn as Run, SpawnApi};
use teatro::{Accepts, Grain, GrainInterface, InterfaceId, Message, Pinned, SiloOnly};

use crate::binding::{Capacity, Channels as _, LocalTask, Route, SendTask, Silo};
use crate::context::{Cx, Responder};
use crate::host::{
    Activate, ChannelsOf, Done, Envelope, Finished, Lineage, Mailbox, Resolver, Sink, Stopper,
};

/// The activator of interface `I` on silo `S`: the pinned grain that owns
/// the silo's activations of `I`, starting them on demand and telling
/// senders which mailbox reaches each.
///
/// Senders wait for room in that mailbox themselves, so a busy activation
/// only slows the senders of its own grain. An idle activation closes its
/// mailbox, handles what was already queued and ends; the next sender
/// finds the mailbox closed and asks again, and the activation started
/// then waits for its predecessor to end before loading its grain.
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
    /// See [`Resolve`].
    Resolve(Resolve<I, S>),
    /// See [`Retired`].
    Retired(Retired<I>),
    /// See [`Drain`].
    Drain(Drain<S>),
}

impl<I: GrainInterface, S: Silo> fmt::Debug for ActivatorRequest<I, S> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Resolve(resolve) => f.debug_tuple("Resolve").field(resolve).finish(),
            Self::Retired(retired) => f.debug_tuple("Retired").field(retired).finish(),
            Self::Drain(drain) => f.debug_tuple("Drain").field(drain).finish(),
        }
    }
}

/// Send `reply` the mailbox of the activation of `key`, starting one if
/// there is none or its mailbox closed. `reply` is dropped unanswered when
/// no activation could be started.
pub struct Resolve<I: GrainInterface, S: Silo> {
    /// The grain to reach.
    pub key: I::Key,
    /// Where the mailbox goes.
    pub reply: Resolver<I, S>,
}

impl<I: GrainInterface, S: Silo> fmt::Debug for Resolve<I, S> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Resolve")
            .field("key", &self.key)
            .finish_non_exhaustive()
    }
}

impl<I: GrainInterface, S: Silo> Message for Resolve<I, S> {
    const NAME: &'static str = "teatro.activator.resolve";
    type Reply = ();
}

impl<I: GrainInterface, S: Silo> From<Resolve<I, S>> for ActivatorRequest<I, S> {
    fn from(msg: Resolve<I, S>) -> Self {
        Self::Resolve(msg)
    }
}

impl<I: GrainInterface, S: Silo> Accepts<Resolve<I, S>> for ActivatorApi<I, S> {}

/// The activation `generation` of `key` ended: the activator forgets it
/// unless a newer one replaced it.
pub struct Retired<I: GrainInterface> {
    /// The grain of the activation.
    pub key: I::Key,
    /// Which of its activations ended.
    pub generation: u64,
}

impl<I: GrainInterface> fmt::Debug for Retired<I> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Retired")
            .field("key", &self.key)
            .field("generation", &self.generation)
            .finish()
    }
}

impl<I: GrainInterface> Message for Retired<I> {
    const NAME: &'static str = "teatro.activator.retired";
    type Reply = ();
}

impl<I: GrainInterface, S: Silo> From<Retired<I>> for ActivatorRequest<I, S> {
    fn from(msg: Retired<I>) -> Self {
        Self::Retired(msg)
    }
}

impl<I: GrainInterface, S: Silo> Accepts<Retired<I>> for ActivatorApi<I, S> {}

/// Retire every activation and start no more: each activation holds a
/// clone of `done` until it ends, and every later [`Resolve`] is dropped
/// unanswered.
pub struct Drain<S: Silo> {
    /// Dropped by the activator, and by every activation once it ends.
    pub done: Done<S>,
}

impl<S: Silo> fmt::Debug for Drain<S> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("Drain")
    }
}

impl<S: Silo> Message for Drain<S> {
    const NAME: &'static str = "teatro.activator.drain";
    type Reply = ();
}

impl<I: GrainInterface, S: Silo> From<Drain<S>> for ActivatorRequest<I, S> {
    fn from(msg: Drain<S>) -> Self {
        Self::Drain(msg)
    }
}

impl<I: GrainInterface, S: Silo> Accepts<Drain<S>> for ActivatorApi<I, S> {}

#[derive(Clone, Copy, PartialEq, Eq)]
pub(crate) enum Mode {
    /// One activation per key, kept until it retires.
    PerKey,
    /// A fresh activation for every request.
    PerRequest,
}

/// The latest activation of a key: its mailbox, the channel that ends when
/// it does, and the one that asks it to retire.
struct Slot<I: GrainInterface, S: Silo> {
    mailbox: Mailbox<I, S>,
    finished: Finished<S>,
    generation: u64,
    stopper: Stopper<S>,
}

/// What an activation is started from, handed back when the spawner grain
/// could not take it.
struct Seed<I: GrainInterface, S: Silo> {
    key: I::Key,
    inbox: crate::host::Inbox<I, S>,
    lineage: Lineage<S>,
    /// Asks the activation it follows to retire, kept while that one may
    /// still be running.
    previous: Option<Stopper<S>>,
}

/// The grain behind [`ActivatorApi`], starting activations as tasks of type
/// `F` through the silo's spawner grain.
pub struct Activator<I: GrainInterface, S: Silo, F> {
    slots: HashMap<I::Key, Slot<I, S>>,
    activate: Activate<I, S, F>,
    mode: Mode,
    mailbox: Capacity,
    generations: u64,
    draining: bool,
}

impl<I: GrainInterface, S: Silo, F> fmt::Debug for Activator<I, S, F> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Activator")
            .field("interface", &I::NAME)
            .field("active", &self.slots.len())
            .field("draining", &self.draining)
            .finish_non_exhaustive()
    }
}

impl<I: GrainInterface, S: Silo, F: 'static> Grain for Activator<I, S, F> {
    type Interface = ActivatorApi<I, S>;
    type Error = Infallible;
}

impl<I: GrainInterface, S: Silo, F: 'static> Pinned for Activator<I, S, F> {}

/// What a resolve turn does once it knows whether to start an activation.
enum Plan<I: GrainInterface, S: Silo> {
    Done,
    Start(
        Seed<I, S>,
        Mailbox<I, S>,
        Finished<S>,
        Stopper<S>,
        Resolver<I, S>,
    ),
}

impl<I: GrainInterface<Key: Hash>, S: Silo, F> Activator<I, S, F> {
    pub(crate) fn new(activate: Activate<I, S, F>, mode: Mode, mailbox: Capacity) -> Self {
        Self {
            slots: HashMap::new(),
            activate,
            mode,
            mailbox,
            generations: 0,
            draining: false,
        }
    }

    /// Answer with a live mailbox, or prepare a fresh activation that
    /// follows the latest one. While draining, drop `reply` unanswered.
    fn plan(&mut self, Resolve { key, reply }: Resolve<I, S>) -> Plan<I, S> {
        if self.draining {
            return Plan::Done;
        }
        if let Some(slot) = self.slots.get(&key)
            && ChannelsOf::<S>::room(&slot.mailbox).is_some()
        {
            let _caller_gone = ChannelsOf::<S>::try_send(&reply, slot.mailbox.clone());
            return Plan::Done;
        }
        let (after, previous) = self
            .slots
            .remove(&key)
            .map(|slot| (slot.finished, slot.stopper))
            .unzip();
        let (mailbox, inbox) = ChannelsOf::<S>::channel(self.mailbox);
        let (done, finished): (Done<S>, Finished<S>) = ChannelsOf::<S>::channel(Capacity::ONE);
        let (stopper, stop) = ChannelsOf::<S>::channel(Capacity::Unbounded);
        self.generations += 1;
        let lineage = Lineage {
            after,
            done,
            generation: self.generations,
            stop,
        };
        let seed = Seed {
            key,
            inbox,
            lineage,
            previous,
        };
        Plan::Start(seed, mailbox, finished, stopper, reply)
    }

    /// Record the activation `seed` started, and answer its mailbox.
    fn started(
        &mut self,
        key: I::Key,
        mailbox: Mailbox<I, S>,
        finished: Finished<S>,
        stopper: Stopper<S>,
        reply: &Resolver<I, S>,
    ) {
        let _caller_gone = ChannelsOf::<S>::try_send(reply, mailbox.clone());
        if self.mode == Mode::PerKey {
            self.slots.insert(
                key,
                Slot {
                    mailbox,
                    finished,
                    generation: self.generations,
                    stopper,
                },
            );
        }
    }

    /// The activation in `seed` was never started: keep waiting on the one
    /// it would have followed.
    fn unstarted(&mut self, seed: Seed<I, S>) {
        let Seed {
            key,
            lineage,
            previous,
            ..
        } = seed;
        if let (Some(after), Some(stopper)) = (lineage.after, previous) {
            let (mailbox, _closed) = ChannelsOf::<S>::channel(Capacity::ONE);
            self.slots.insert(
                key,
                Slot {
                    mailbox,
                    finished: after,
                    generation: lineage.generation,
                    stopper,
                },
            );
        }
    }

    /// Hand every activation a clone of `done` to hold until it ends, and
    /// start no more.
    fn drain(&mut self, Drain { done }: Drain<S>) {
        self.draining = true;
        for slot in self.slots.values() {
            let _ended = ChannelsOf::<S>::try_send(&slot.stopper, done.clone());
        }
    }

    fn retired(&mut self, Retired { key, generation }: Retired<I>) {
        if self
            .slots
            .get(&key)
            .is_some_and(|slot| slot.generation == generation)
        {
            self.slots.remove(&key);
        }
    }
}

macro_rules! dispatch {
    ($dispatch:ident, $task:ty, $delivery:ident, [$($send:tt)*], [$($bounds:tt)*]) => {
        impl<I, S> $dispatch<Cx<S, ActivatorApi<I, S>>, Responder> for Activator<I, S, $task>
        where
            I: GrainInterface<Key: Hash>,
            S: Route<SpawnApi<$task>>,
            $($bounds)*
        {
            fn access(_: &ActivatorRequest<I, S>) -> Access {
                Access::Write
            }

            fn dispatch(
                &mut self,
                request: ActivatorRequest<I, S>,
                cx: &mut Cx<S, ActivatorApi<I, S>>,
                responder: &mut Responder,
            ) -> impl Future<Output = Result<(), Infallible>> $($send)* {
                let silo = cx.silo();
                let plan = match request {
                    ActivatorRequest::Resolve(resolve) => {
                        Respond::<Resolve<I, S>>::respond(responder, ());
                        self.plan(resolve)
                    }
                    ActivatorRequest::Retired(retired) => {
                        Respond::<Retired<I>>::respond(responder, ());
                        self.retired(retired);
                        Plan::Done
                    }
                    ActivatorRequest::Drain(drain) => {
                        Respond::<Drain<S>>::respond(responder, ());
                        self.drain(drain);
                        Plan::Done
                    }
                };
                let activate = self.activate;
                let start = match plan {
                    Plan::Done => None,
                    Plan::Start(seed, mailbox, finished, stopper, reply) => {
                        let key = seed.key.clone();
                        let spawning = crate::delivery::$delivery::forward::<SpawnApi<$task>, S, _>(
                            silo,
                            (),
                            seed,
                            None,
                            move |key, seed: Seed<I, S>| Envelope {
                                key,
                                request: Run(activate(silo, seed.key, seed.inbox, seed.lineage)),
                                sink: Sink::ignore(),
                                deadline: None,
                            },
                        );
                        Some((spawning, key, mailbox, finished, stopper, reply))
                    }
                };
                async move {
                    if let Some((spawning, key, mailbox, finished, stopper, reply)) = start {
                        match spawning.await {
                            Ok(()) => self.started(key, mailbox, finished, stopper, &reply),
                            Err(seed) => self.unstarted(seed),
                        }
                    }
                    Ok(())
                }
            }

            fn query(
                &self,
                request: ActivatorRequest<I, S>,
                _: &mut Cx<S, ActivatorApi<I, S>>,
                _: &mut Responder,
            ) -> impl Future<Output = Result<Result<(), Infallible>, ActivatorRequest<I, S>>> $($send)* {
                core::future::ready(Err(request))
            }
        }
    };
}

dispatch!(LocalDispatch, LocalTask, local, [], []);

dispatch!(
    Dispatch,
    SendTask,
    shared,
    [+ Send],
    [
        S: Sync,
        Self: Send + Sync,
        ActivatorRequest<I, S>: Send,
        I::Key: Send,
        crate::host::Inbox<I, S>: Send,
        Done<S>: Send,
        crate::host::Stop<S>: Send,
        Stopper<S>: Send,
        Mailbox<I, S>: Send,
        Finished<S>: Send,
        Resolver<I, S>: Send,
        ChannelsOf<S>: crate::binding::SendChannels,
        <S::Binding as crate::binding::Binding>::Sleep: Send,
        Envelope<SpawnApi<SendTask>, S>: Send,
        Envelope<ActivatorApi<SpawnApi<SendTask>, S>, S>: Send,
        Mailbox<SpawnApi<SendTask>, S>: Send,
        Mailbox<ActivatorApi<SpawnApi<SendTask>, S>, S>: Send,
        crate::host::Resolution<SpawnApi<SendTask>, S>: Send,
        Resolver<SpawnApi<SendTask>, S>: Send,
        crate::host::ReplySender<S>: Send,
    ]
);

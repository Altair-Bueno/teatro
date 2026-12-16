use alloc::boxed::Box;
use alloc::vec;
use alloc::vec::Vec;
use core::convert::Infallible;
use core::fmt;
use core::future::Future;
use core::hash::Hash;
use core::marker::PhantomData;
use core::time::Duration;

use hashbrown::HashMap;
use teatro::Accepts;
use teatro::Grain;
use teatro::GrainInterface;
use teatro::InterfaceId;
use teatro::Message;
use teatro::NoReply;
use teatro::Pinned;
use teatro::SiloOnly;
use teatro::runtime::Access;
use teatro::runtime::Dispatch;
use teatro::runtime::Encode;
use teatro::runtime::Fingerprint;
use teatro::runtime::LocalDispatch;
use teatro::runtime::Respond;
use teatro::system::Claim;
use teatro::system::Claimed;
use teatro::system::Locate;
use teatro::system::Release;
use teatro::system::Spawn as Run;
use teatro::system::SpawnApi;

use crate::binding::Binding as _;
use crate::binding::Capacity;
use crate::binding::Channels as _;
use crate::binding::LocalTask;
use crate::binding::Route;
use crate::binding::SendTask;
use crate::binding::Silo;
use crate::cluster::BufferOf;
use crate::cluster::CodecOf;
use crate::cluster::PeerOf;
use crate::cluster::encode;
use crate::config::Locating;
use crate::config::SiloSettings as _;
use crate::context::Cx;
use crate::context::Responder;
use crate::context::downcast;
use crate::host::Activate;
use crate::host::Allows;
use crate::host::ChannelsOf;
use crate::host::Done;
use crate::host::Envelope;
use crate::host::Finished;
use crate::host::Lineage;
use crate::host::Mailbox;
use crate::host::Reply;
use crate::host::Resolved;
use crate::host::Resolver;
use crate::host::Sink;
use crate::host::Stopper;

/// The activator of interface `I` on silo `S`: the pinned grain that owns
/// the silo's activations of `I`, starting them on demand and telling
/// senders where each message goes.
///
/// Senders wait for room in that mailbox themselves, so a busy activation
/// only slows the senders of its own grain. An idle activation closes its
/// mailbox, handles what was already queued and ends; the next sender
/// finds the mailbox closed and asks again, and the activation started
/// then waits for its predecessor to end before loading its grain.
///
/// On a silo in a cluster, the activator is also where the silo learns
/// where grains live. Before it starts the first activation of a virtual
/// grain it claims the grain in the directory, and releases it once the
/// activation ends; when another silo holds the grain, or the grain cannot
/// live here, it sends senders to that silo and remembers it.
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
    /// See [`Settled`].
    Settled(Settled<I, S>),
    /// See [`Evict`].
    Evict(Evict<I, S>),
    /// See [`Relocated`].
    Relocated(Relocated<I, S>),
    /// See [`Fence`].
    Fence(Fence),
}

impl<I: GrainInterface, S: Silo> fmt::Debug for ActivatorRequest<I, S> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Resolve(resolve) => f.debug_tuple("Resolve").field(resolve).finish(),
            Self::Retired(retired) => f.debug_tuple("Retired").field(retired).finish(),
            Self::Drain(drain) => f.debug_tuple("Drain").field(drain).finish(),
            Self::Settled(settled) => f.debug_tuple("Settled").field(settled).finish(),
            Self::Evict(evict) => f.debug_tuple("Evict").field(evict).finish(),
            Self::Relocated(moved) => f.debug_tuple("Relocated").field(moved).finish(),
            Self::Fence(fence) => f.debug_tuple("Fence").field(fence).finish(),
        }
    }
}

/// Send `reply` where messages to `key` go: the mailbox of its activation,
/// started if there is none or its mailbox closed, or the silo holding it.
/// `reply` is dropped unanswered when the message can go nowhere.
pub struct Resolve<I: GrainInterface, S: Silo> {
    /// The grain to reach.
    pub key: I::Key,
    /// Where the answer goes.
    pub reply: Resolver<I, S>,
    /// Whether to distrust where the activator remembers the grain lives,
    /// as for a request another silo forwarded here because its directory
    /// named this silo.
    pub fresh: bool,
}

impl<I: GrainInterface, S: Silo> fmt::Debug for Resolve<I, S> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Resolve")
            .field("key", &self.key)
            .field("fresh", &self.fresh)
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

/// What the directory answered about a grain.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Settlement<P> {
    /// This silo now holds the grain.
    Claimed,
    /// The directory chose this silo for the grain, which it must claim.
    Placed,
    /// The silo `P` holds the grain, or the directory chose it.
    Held(P),
    /// The grain can live nowhere now, or the directory did not answer.
    Failed,
}

/// The directory answered a claim or a lookup of `key`.
pub struct Settled<I: GrainInterface, S: Silo> {
    /// The grain asked about.
    pub key: I::Key,
    /// The answer.
    pub settlement: Settlement<PeerOf<S>>,
}

impl<I: GrainInterface, S: Silo> fmt::Debug for Settled<I, S> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Settled")
            .field("key", &self.key)
            .field("settlement", &self.settlement)
            .finish()
    }
}

impl<I: GrainInterface, S: Silo> Message for Settled<I, S> {
    const NAME: &'static str = "teatro.activator.settled";
    type Reply = ();
}

impl<I: GrainInterface, S: Silo> From<Settled<I, S>> for ActivatorRequest<I, S> {
    fn from(msg: Settled<I, S>) -> Self {
        Self::Settled(msg)
    }
}

impl<I: GrainInterface, S: Silo> Accepts<Settled<I, S>> for ActivatorApi<I, S> {}

/// The link to `peer` refused a message to `key`: forget that `peer` holds
/// it.
pub struct Evict<I: GrainInterface, S: Silo> {
    /// The grain.
    pub key: I::Key,
    /// The silo it was thought to live on.
    pub peer: PeerOf<S>,
}

impl<I: GrainInterface, S: Silo> fmt::Debug for Evict<I, S> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Evict")
            .field("key", &self.key)
            .field("peer", &self.peer)
            .finish()
    }
}

impl<I: GrainInterface, S: Silo> Message for Evict<I, S> {
    const NAME: &'static str = "teatro.activator.evict";
    type Reply = ();
}

impl<I: GrainInterface, S: Silo> From<Evict<I, S>> for ActivatorRequest<I, S> {
    fn from(msg: Evict<I, S>) -> Self {
        Self::Evict(msg)
    }
}

impl<I: GrainInterface, S: Silo> Accepts<Evict<I, S>> for ActivatorApi<I, S> {}

/// Another silo found that `peer` holds `key`: remember it, unless the
/// grain runs or is being placed here.
pub struct Relocated<I: GrainInterface, S: Silo> {
    /// The grain.
    pub key: I::Key,
    /// The silo holding it.
    pub peer: PeerOf<S>,
}

impl<I: GrainInterface, S: Silo> fmt::Debug for Relocated<I, S> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Relocated")
            .field("key", &self.key)
            .field("peer", &self.peer)
            .finish()
    }
}

impl<I: GrainInterface, S: Silo> Message for Relocated<I, S> {
    const NAME: &'static str = "teatro.activator.relocated";
    type Reply = ();
}

impl<I: GrainInterface, S: Silo> From<Relocated<I, S>> for ActivatorRequest<I, S> {
    fn from(msg: Relocated<I, S>) -> Self {
        Self::Relocated(msg)
    }
}

impl<I: GrainInterface, S: Silo> Accepts<Relocated<I, S>> for ActivatorApi<I, S> {}

/// The silo could not renew its lease, so another silo may claim its
/// grains: retire every activation, and forget where other silos hold
/// grains. The next request claims its grain again.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct Fence;

impl Message for Fence {
    const NAME: &'static str = "teatro.activator.fence";
    type Reply = ();
}

impl<I: GrainInterface, S: Silo> From<Fence> for ActivatorRequest<I, S> {
    fn from(msg: Fence) -> Self {
        Self::Fence(msg)
    }
}

impl<I: GrainInterface, S: Silo> Accepts<Fence> for ActivatorApi<I, S> {}

#[derive(Clone, Copy, PartialEq, Eq)]
pub(crate) enum Mode {
    /// One activation per key, kept until it retires.
    PerKey,
    /// A fresh activation for every request.
    PerRequest,
    /// No activation here: every grain lives on another silo.
    Remote,
}

/// The latest activation of a key: its mailbox, the channel that ends when
/// it does, and the one that asks it to retire.
struct Active<I: GrainInterface, S: Silo> {
    mailbox: Mailbox<I, S>,
    finished: Finished<S>,
    generation: u64,
    stopper: Stopper<S>,
}

/// What the activator knows about a key.
enum Slot<I: GrainInterface, S: Silo> {
    /// An activation runs here.
    Active(Active<I, S>),
    /// The directory was asked about the key at `since`; `parked` senders
    /// wait for its answer.
    Pending {
        parked: Vec<Resolver<I, S>>,
        since: Duration,
    },
    /// The silo `peer` holds the grain, as learnt at `since`.
    Elsewhere { peer: PeerOf<S>, since: Duration },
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
    allows: Allows<I, S>,
    mode: Mode,
    mailbox: Capacity,
    locating: Locating,
    remembered: usize,
    generations: u64,
    draining: bool,
    /// Held while draining, until every activation ended and its claim's
    /// release reached the directory.
    drained: Option<Done<S>>,
}

impl<I: GrainInterface, S: Silo, F> fmt::Debug for Activator<I, S, F> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Activator")
            .field("interface", &I::NAME)
            .field("known", &self.slots.len())
            .field("remembered", &self.remembered)
            .field("draining", &self.draining)
            .finish_non_exhaustive()
    }
}

impl<I: GrainInterface, S: Silo, F: 'static> Grain for Activator<I, S, F> {
    type Interface = ActivatorApi<I, S>;
    type Error = Infallible;
}

impl<I: GrainInterface, S: Silo, F: 'static> Pinned for Activator<I, S, F> {}

/// What a turn does once it decided, without waiting.
enum Plan<I: GrainInterface, S: Silo> {
    Done,
    Start(
        Seed<I, S>,
        Mailbox<I, S>,
        Finished<S>,
        Stopper<S>,
        Vec<Resolver<I, S>>,
    ),
    Claim(I::Key),
    Locate(I::Key),
    Release(I::Key),
}

impl<I: GrainInterface<Key: Hash>, S: Silo, F> Activator<I, S, F> {
    pub(crate) fn new(
        activate: Activate<I, S, F>,
        allows: Allows<I, S>,
        mode: Mode,
        mailbox: Capacity,
        locating: Locating,
    ) -> Self {
        Self {
            slots: HashMap::new(),
            activate,
            allows,
            mode,
            mailbox,
            locating,
            remembered: 0,
            generations: 0,
            draining: false,
            drained: None,
        }
    }

    /// Whether this silo may run the grain `key`.
    fn local(&self, silo: &'static S, key: &I::Key) -> bool {
        self.mode != Mode::Remote && (self.allows)(silo, key)
    }

    /// Answer from what is known about `key`, or plan how to learn more.
    fn plan(
        &mut self,
        silo: &'static S,
        Resolve { key, reply, fresh }: Resolve<I, S>,
    ) -> Plan<I, S> {
        if self.draining {
            return Plan::Done;
        }
        let now = silo.binding().now();
        let patience = silo.config().response_timeout();
        let ttl = self.locating.ttl;
        match self.slots.get_mut(&key) {
            Some(Slot::Active(active)) if ChannelsOf::<S>::room(&active.mailbox).is_some() => {
                let _caller_gone =
                    ChannelsOf::<S>::try_send(&reply, Resolved::Local(active.mailbox.clone()));
                return Plan::Done;
            }
            Some(Slot::Pending { parked, since }) if now < since.saturating_add(patience) => {
                parked.push(reply);
                return Plan::Done;
            }
            Some(Slot::Elsewhere { peer, since })
                if !fresh && ttl.is_none_or(|ttl| now < since.saturating_add(ttl)) =>
            {
                let _caller_gone =
                    ChannelsOf::<S>::try_send(&reply, Resolved::Remote(peer.clone()));
                return Plan::Done;
            }
            Some(_) | None => {}
        }
        match self.slots.remove(&key) {
            Some(Slot::Active(active)) => {
                self.prepare(key, Some((active.finished, active.stopper)), vec![reply])
            }
            Some(Slot::Elsewhere { .. }) => {
                self.remembered = self.remembered.saturating_sub(1);
                self.place(silo, key, reply, now)
            }
            Some(Slot::Pending { .. }) | None => self.place(silo, key, reply, now),
        }
    }

    /// Decide where the grain `key`, known nowhere, goes.
    fn place(
        &mut self,
        silo: &'static S,
        key: I::Key,
        reply: Resolver<I, S>,
        now: Duration,
    ) -> Plan<I, S> {
        let local = self.local(silo, &key);
        if silo.network().is_none() || (local && self.mode == Mode::PerRequest) {
            return if local {
                self.prepare(key, None, vec![reply])
            } else {
                Plan::Done
            };
        }
        self.slots.insert(
            key.clone(),
            Slot::Pending {
                parked: vec![reply],
                since: now,
            },
        );
        if local && self.locating.prefer_local {
            Plan::Claim(key)
        } else {
            Plan::Locate(key)
        }
    }

    /// Prepare an activation of `key`, following the one `previous` ends
    /// with, answering `replies` once it starts.
    fn prepare(
        &mut self,
        key: I::Key,
        previous: Option<(Finished<S>, Stopper<S>)>,
        replies: Vec<Resolver<I, S>>,
    ) -> Plan<I, S> {
        let (after, previous) = previous.unzip();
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
        Plan::Start(seed, mailbox, finished, stopper, replies)
    }

    /// Record the activation `seed` started, and answer its mailbox.
    fn started(
        &mut self,
        key: I::Key,
        mailbox: Mailbox<I, S>,
        finished: Finished<S>,
        stopper: Stopper<S>,
        replies: &[Resolver<I, S>],
    ) {
        for reply in replies {
            let _caller_gone = ChannelsOf::<S>::try_send(reply, Resolved::Local(mailbox.clone()));
        }
        if self.mode == Mode::PerKey {
            self.slots.insert(
                key,
                Slot::Active(Active {
                    mailbox,
                    finished,
                    generation: self.generations,
                    stopper,
                }),
            );
        }
    }

    /// The activation in `seed` was never started: keep waiting on the one
    /// it would have followed. Returns the key when nothing runs for it
    /// and the claim made for it must be released.
    fn unstarted(&mut self, silo: &'static S, seed: Seed<I, S>) -> Option<I::Key> {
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
                Slot::Active(Active {
                    mailbox,
                    finished: after,
                    generation: lineage.generation,
                    stopper,
                }),
            );
            return None;
        }
        self.claims(silo).then_some(key)
    }

    /// Whether this silo claims the grains it activates.
    fn claims(&self, silo: &'static S) -> bool {
        self.mode == Mode::PerKey && silo.network().is_some()
    }

    /// Remember that `peer` holds `key`, forgetting another location when
    /// the activator remembers as many as it may.
    fn remember(&mut self, silo: &'static S, key: I::Key, peer: PeerOf<S>) {
        if let Capacity::Bounded(most) = self.locating.locations
            && self.remembered >= most.get()
        {
            let evicted = self
                .slots
                .iter()
                .find(|(_, slot)| matches!(slot, Slot::Elsewhere { .. }))
                .map(|(key, _)| key.clone());
            if let Some(evicted) = evicted {
                self.slots.remove(&evicted);
                self.remembered -= 1;
            }
        }
        self.remembered += 1;
        let since = silo.binding().now();
        self.slots.insert(key, Slot::Elsewhere { peer, since });
    }

    /// Act on the directory's answer about `key`.
    fn settle(
        &mut self,
        silo: &'static S,
        Settled { key, settlement }: Settled<I, S>,
    ) -> Plan<I, S> {
        let parked = match self.slots.get(&key) {
            Some(Slot::Pending { .. }) => match self.slots.remove(&key) {
                Some(Slot::Pending { parked, .. }) => parked,
                Some(_) | None => Vec::new(),
            },
            Some(Slot::Active(_)) => return Plan::Done,
            Some(Slot::Elsewhere { .. }) | None => {
                return if settlement == Settlement::Claimed {
                    Plan::Release(key)
                } else {
                    Plan::Done
                };
            }
        };
        if self.draining {
            return if settlement == Settlement::Claimed {
                Plan::Release(key)
            } else {
                Plan::Done
            };
        }
        match settlement {
            Settlement::Claimed => self.prepare(key, None, parked),
            Settlement::Placed if self.local(silo, &key) => match self.mode {
                Mode::PerKey => {
                    let since = silo.binding().now();
                    self.slots
                        .insert(key.clone(), Slot::Pending { parked, since });
                    Plan::Claim(key)
                }
                Mode::PerRequest | Mode::Remote => self.prepare(key, None, parked),
            },
            Settlement::Held(peer) => {
                for reply in &parked {
                    let _caller_gone =
                        ChannelsOf::<S>::try_send(reply, Resolved::Remote(peer.clone()));
                }
                self.remember(silo, key, peer);
                Plan::Done
            }
            Settlement::Placed | Settlement::Failed => Plan::Done,
        }
    }

    /// Hand every activation a clone of `done` to hold until it ends, and
    /// start no more.
    fn drain(&mut self, Drain { done }: Drain<S>) {
        self.draining = true;
        for slot in self.slots.values() {
            if let Slot::Active(active) = slot {
                let _ended = ChannelsOf::<S>::try_send(&active.stopper, done.clone());
            }
        }
        self.drained = Some(done);
    }

    /// Let a drain finish once no activation runs here any more.
    fn settle_drain(&mut self) {
        let running = self
            .slots
            .values()
            .any(|slot| matches!(slot, Slot::Active(_)));
        if !running {
            self.drained = None;
        }
    }

    fn retired(&mut self, silo: &'static S, Retired { key, generation }: Retired<I>) -> Plan<I, S> {
        let ended = matches!(
            self.slots.get(&key),
            Some(Slot::Active(active)) if active.generation == generation
        );
        if !ended {
            return Plan::Done;
        }
        self.slots.remove(&key);
        if self.claims(silo) {
            Plan::Release(key)
        } else {
            Plan::Done
        }
    }

    fn relocated(&mut self, silo: &'static S, Relocated { key, peer }: Relocated<I, S>) {
        match self.slots.get(&key) {
            Some(Slot::Active(_) | Slot::Pending { .. }) => {}
            Some(Slot::Elsewhere { .. }) | None => {
                if matches!(self.slots.remove(&key), Some(Slot::Elsewhere { .. })) {
                    self.remembered = self.remembered.saturating_sub(1);
                }
                if !is_me(silo, &peer) {
                    self.remember(silo, key, peer);
                }
            }
        }
    }

    /// Retire every activation, and forget every remembered location.
    fn fence(&mut self) {
        let (done, _ended): (Done<S>, Finished<S>) = ChannelsOf::<S>::channel(Capacity::ONE);
        self.slots.retain(|_, slot| match slot {
            Slot::Active(active) => {
                let _ended = ChannelsOf::<S>::try_send(&active.stopper, done.clone());
                true
            }
            Slot::Pending { .. } => true,
            Slot::Elsewhere { .. } => false,
        });
        self.remembered = 0;
    }

    /// Answer `request` and decide what its turn does next.
    fn decide<R>(
        &mut self,
        silo: &'static S,
        request: ActivatorRequest<I, S>,
        responder: &mut R,
    ) -> Plan<I, S>
    where
        R: Respond<Resolve<I, S>>
            + Respond<Retired<I>>
            + Respond<Drain<S>>
            + Respond<Settled<I, S>>
            + Respond<Evict<I, S>>
            + Respond<Relocated<I, S>>
            + Respond<Fence>,
    {
        match request {
            ActivatorRequest::Resolve(resolve) => {
                Respond::<Resolve<I, S>>::respond(responder, ());
                self.plan(silo, resolve)
            }
            ActivatorRequest::Retired(retired) => {
                Respond::<Retired<I>>::respond(responder, ());
                self.retired(silo, retired)
            }
            ActivatorRequest::Drain(drain) => {
                Respond::<Drain<S>>::respond(responder, ());
                self.drain(drain);
                Plan::Done
            }
            ActivatorRequest::Settled(settled) => {
                Respond::<Settled<I, S>>::respond(responder, ());
                self.settle(silo, settled)
            }
            ActivatorRequest::Evict(evict) => {
                Respond::<Evict<I, S>>::respond(responder, ());
                self.evict(evict);
                Plan::Done
            }
            ActivatorRequest::Relocated(moved) => {
                Respond::<Relocated<I, S>>::respond(responder, ());
                self.relocated(silo, moved);
                Plan::Done
            }
            ActivatorRequest::Fence(Fence) => {
                Respond::<Fence>::respond(responder, ());
                self.fence();
                Plan::Done
            }
        }
    }

    fn evict(&mut self, Evict { key, peer }: Evict<I, S>) {
        let held = matches!(
            self.slots.get(&key),
            Some(Slot::Elsewhere { peer: at, .. }) if *at == peer
        );
        if held {
            self.slots.remove(&key);
            self.remembered = self.remembered.saturating_sub(1);
        }
    }
}

/// Whether `peer` is this silo.
fn is_me<S: Silo>(silo: &'static S, peer: &PeerOf<S>) -> bool {
    silo.network().is_some_and(|network| network.me == *peer)
}

/// What the directory's reply to a claim of this silo's means.
fn claimed<S: Silo>(silo: &'static S, outcome: Result<Reply, NoReply>) -> Settlement<PeerOf<S>> {
    match outcome.and_then(downcast::<Result<(), Claimed<PeerOf<S>>>>) {
        Ok(Ok(())) => Settlement::Claimed,
        Ok(Err(Claimed(peer))) if is_me(silo, &peer) => Settlement::Claimed,
        Ok(Err(Claimed(peer))) => Settlement::Held(peer),
        Err(NoReply) => Settlement::Failed,
    }
}

/// What the directory's reply to a lookup means for this silo.
fn located<S: Silo>(silo: &'static S, outcome: Result<Reply, NoReply>) -> Settlement<PeerOf<S>> {
    match outcome.and_then(downcast::<Option<PeerOf<S>>>) {
        Ok(Some(peer)) if is_me(silo, &peer) => Settlement::Placed,
        Ok(Some(peer)) => Settlement::Held(peer),
        Ok(None) | Err(NoReply) => Settlement::Failed,
    }
}

/// The encoded key of `key`, as the directory knows it.
fn encoded_key<I, S>(silo: &'static S, key: &I::Key) -> Option<BufferOf<S>>
where
    I: GrainInterface,
    S: Silo,
    CodecOf<S>: Encode<I::Key>,
{
    let network = silo.network()?;
    encode(&network.codec, key, network.frame_limit)
}

macro_rules! dispatch {
    ($dispatch:ident, $task:ty, $delivery:ident, [$($send:tt)*], [$($bounds:tt)*]) => {
        /// `future` as a task of this flavor.
        fn boxed<W: Future<Output = ()> $($send)* + 'static>(future: core::pin::Pin<Box<W>>) -> $task {
            future
        }

        /// A task telling the activator of `I` the directory's answer.
        fn settled_task<I, S>(silo: &'static S, settled: Settled<I, S>) -> $task
        where
            I: GrainInterface<Key: Hash>,
            S: Route<I> + Route<SpawnApi<$task>>,
            $($bounds)*
        {
            Box::pin(async move {
                let Some(activator) = Route::<I>::host(silo).activator().cloned() else {
                    return;
                };
                let until = crate::delivery::$delivery::until(silo, None);
                let _activator_gone = crate::delivery::$delivery::offer(
                    silo,
                    activator,
                    until,
                    settled,
                    |settled| Envelope {
                        key: (),
                        request: settled.into(),
                        sink: Sink::ignore(),
                        deadline: None,
                    },
                )
                .await;
            })
        }

        /// Ask the directory with `msg`, its reply becoming a [`Settled`]
        /// message to the activator of `I` through `settle`.
        async fn ask_directory<I, S, M>(
            silo: &'static S,
            key: I::Key,
            msg: M,
            settle: fn(&'static S, Result<Reply, NoReply>) -> Settlement<PeerOf<S>>,
        ) where
            I: GrainInterface<Key: Hash>,
            S: Route<I> + Route<SpawnApi<$task>>,
            M: Message $($send)*,
            teatro::system::DirectoryRequest<BufferOf<S>, PeerOf<S>>: From<M>,
            $($bounds)*
        {
            if silo.network().is_none() {
                return;
            }
            let next: crate::host::Continue<S> = Box::new(move |silo, outcome| {
                let settled = Settled::<I, S> { key, settlement: settle(silo, outcome) };
                let task = settled_task::<I, S>(silo, settled);
                let _spawner_full = Route::<SpawnApi<$task>>::host(silo).try_deliver(
                    silo,
                    (),
                    task,
                    |key, task| Envelope {
                        key,
                        request: Run(task),
                        sink: Sink::ignore(),
                        deadline: None,
                    },
                );
            });
            let _answered_on_drop = crate::delivery::$delivery::to_pinned(
                silo,
                crate::cluster::directory::<S>,
                (),
                (msg, Sink::then(silo, next)),
                None,
                |key, (msg, sink)| Envelope {
                    key,
                    request: msg.into(),
                    sink,
                    deadline: None,
                },
            )
            .await;
        }

        /// Tell the directory this silo no longer holds `key`.
        async fn release<I, S>(silo: &'static S, key: I::Key)
        where
            I: GrainInterface<Key: Hash>,
            S: Silo,
            CodecOf<S>: Encode<I::Key>,
            $($bounds)*
        {
            let Some(key) = encoded_key::<I, S>(silo, &key) else {
                return;
            };
            let msg = Release { interface: Fingerprint::interface::<I>(), key };
            let _directory_gone = crate::delivery::$delivery::to_pinned(
                silo,
                crate::cluster::directory::<S>,
                (),
                msg,
                None,
                |key, msg| Envelope {
                    key,
                    request: msg.into(),
                    sink: Sink::ignore(),
                    deadline: None,
                },
            )
            .await;
        }

        impl<I, S> $dispatch<Cx<S, ActivatorApi<I, S>>, Responder<S, ActivatorApi<I, S>>>
            for Activator<I, S, $task>
        where
            I: GrainInterface<Key: Hash>,
            S: Route<I> + Route<SpawnApi<$task>>,
            CodecOf<S>: Encode<I::Key>,
            $($bounds)*
        {
            fn access(_: &ActivatorRequest<I, S>) -> Access {
                Access::Write
            }

            fn dispatch(
                &mut self,
                request: ActivatorRequest<I, S>,
                cx: &mut Cx<S, ActivatorApi<I, S>>,
                responder: &mut Responder<S, ActivatorApi<I, S>>,
            ) -> impl Future<Output = Result<(), Infallible>> $($send)* {
                let silo = cx.silo();
                let plan = self.decide(silo, request, responder);
                let activate = self.activate;
                let step: Step<I, S, _, $task> = match plan {
                    Plan::Done => Step::Done,
                    Plan::Start(seed, mailbox, finished, stopper, replies) => {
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
                        Step::Start(spawning, key, mailbox, finished, stopper, replies)
                    }
                    Plan::Claim(key) => match encoded_key::<I, S>(silo, &key) {
                        Some(encoded) => Step::Ask(boxed(Box::pin(ask_directory::<I, S, _>(
                            silo,
                            key,
                            Claim::<BufferOf<S>, PeerOf<S>>::new(
                                Fingerprint::interface::<I>(),
                                encoded,
                            ),
                            claimed::<S>,
                        )))),
                        None => {
                            self.slots.remove(&key);
                            Step::Done
                        }
                    },
                    Plan::Locate(key) => match encoded_key::<I, S>(silo, &key) {
                        Some(encoded) => Step::Ask(boxed(Box::pin(ask_directory::<I, S, _>(
                            silo,
                            key,
                            Locate::<BufferOf<S>, PeerOf<S>>::new(
                                Fingerprint::interface::<I>(),
                                I::VERSION,
                                encoded,
                            ),
                            located::<S>,
                        )))),
                        None => {
                            self.slots.remove(&key);
                            Step::Done
                        }
                    },
                    Plan::Release(key) => Step::Ask(boxed(Box::pin(release::<I, S>(silo, key)))),
                };
                async move {
                    match step {
                        Step::Done => {}
                        Step::Ask(asking) => asking.await,
                        Step::Start(spawning, key, mailbox, finished, stopper, replies) => {
                            match spawning.await {
                                Ok(()) => self.started(key, mailbox, finished, stopper, &replies),
                                Err(seed) => {
                                    if let Some(key) = self.unstarted(silo, seed) {
                                        release::<I, S>(silo, key).await;
                                    }
                                }
                            }
                        }
                    }
                    self.settle_drain();
                    Ok(())
                }
            }

            fn query(
                &self,
                request: ActivatorRequest<I, S>,
                _: &mut Cx<S, ActivatorApi<I, S>>,
                _: &mut Responder<S, ActivatorApi<I, S>>,
            ) -> impl Future<Output = Result<Result<(), Infallible>, ActivatorRequest<I, S>>> $($send)* {
                core::future::ready(Err(request))
            }
        }
    };
}

/// What a turn awaits once it planned.
enum Step<I: GrainInterface, S: Silo, W, A> {
    Done,
    Start(
        W,
        I::Key,
        Mailbox<I, S>,
        Finished<S>,
        Stopper<S>,
        Vec<Resolver<I, S>>,
    ),
    Ask(A),
}

mod local_flavor {
    use super::Access;
    use super::Activator;
    use super::ActivatorApi;
    use super::ActivatorRequest;
    use super::Box;
    use super::BufferOf;
    use super::Claim;
    use super::CodecOf;
    use super::Cx;
    use super::Encode;
    use super::Envelope;
    use super::Fingerprint;
    use super::Future;
    use super::GrainInterface;
    use super::Hash;
    use super::Infallible;
    use super::LocalDispatch;
    use super::LocalTask;
    use super::Locate;
    use super::Message;
    use super::NoReply;
    use super::PeerOf;
    use super::Plan;
    use super::Release;
    use super::Reply;
    use super::Responder;
    use super::Route;
    use super::Run;
    use super::Seed;
    use super::Settled;
    use super::Settlement;
    use super::Silo;
    use super::Sink;
    use super::SpawnApi;
    use super::Step;
    use super::claimed;
    use super::encoded_key;
    use super::located;

    dispatch!(LocalDispatch, LocalTask, local, [], [I::Key: Send,]);
}

mod shared_flavor {
    use super::Access;
    use super::Activator;
    use super::ActivatorApi;
    use super::ActivatorRequest;
    use super::Box;
    use super::BufferOf;
    use super::ChannelsOf;
    use super::Claim;
    use super::CodecOf;
    use super::Cx;
    use super::Dispatch;
    use super::Done;
    use super::Encode;
    use super::Envelope;
    use super::Fingerprint;
    use super::Finished;
    use super::Future;
    use super::GrainInterface;
    use super::Hash;
    use super::Infallible;
    use super::Locate;
    use super::Mailbox;
    use super::Message;
    use super::NoReply;
    use super::PeerOf;
    use super::Plan;
    use super::Release;
    use super::Reply;
    use super::Resolver;
    use super::Responder;
    use super::Route;
    use super::Run;
    use super::Seed;
    use super::SendTask;
    use super::Settled;
    use super::Settlement;
    use super::Silo;
    use super::Sink;
    use super::SpawnApi;
    use super::Step;
    use super::Stopper;
    use super::claimed;
    use super::encoded_key;
    use super::located;

    dispatch!(
        Dispatch,
        SendTask,
        shared,
        [+ Send],
        [
            S: Sync,
            Activator<I, S, SendTask>: Send + Sync,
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
            Envelope<ActivatorApi<I, S>, S>: Send,
            Mailbox<ActivatorApi<I, S>, S>: Send,
            Envelope<teatro::system::DirectoryApi<BufferOf<S>, PeerOf<S>>, S>: Send,
            Mailbox<teatro::system::DirectoryApi<BufferOf<S>, PeerOf<S>>, S>: Send,
        ]
    );
}

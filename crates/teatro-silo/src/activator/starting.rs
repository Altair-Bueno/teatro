//! Starting an activation, and what comes of it.

use alloc::vec;
use alloc::vec::Vec;
use core::hash::Hash;
use core::time::Duration;

use teatro::GrainInterface;
use teatro::system::ClaimNumber;

use super::Activator;
use super::Active;
use super::Asking;
use super::Mode;
use super::Named;
use super::Plan;
use super::Predecessor;
use super::Retained;
use super::Seed;
use super::Slot;
use super::Whereabouts;
use crate::binding::Binding as _;
use crate::binding::Capacity;
use crate::binding::Channels as _;
use crate::binding::Silo;
use crate::cluster::PeerOf;
use crate::handle::SiloHandle;
use crate::host::Ask;
use crate::host::ChannelsOf;
use crate::host::Done;
use crate::host::Finished;
use crate::host::Lineage;
use crate::host::Resolved;

impl<I: GrainInterface<Key: Hash>, S: Silo, F, Q: 'static> Activator<I, S, F, Q> {
    /// Decide where the grain `key`, known nowhere, goes. An activation
    /// started for it follows `previous`; the claims up to `claim` were asked
    /// for before. When there is neither, and no message to it is
    /// [in doubt](Self::doubts), a sender that can finds it `by_name` instead.
    /// Otherwise this silo claims a virtual grain it may run if it prefers to,
    /// or if the message of `reply` was `sent_on` by a peer.
    pub(super) fn place(
        &mut self,
        silo: &SiloHandle<S>,
        key: I::Key,
        (reply, sent_on): (Asking<I, S, Q>, bool),
        (previous, claim): Retained<I, S, Q>,
        by_name: bool,
    ) -> Plan<I, S, Q> {
        let here = self.on_silo(silo, &key);
        if silo.network().is_none() || (here && self.mode == Mode::PerRequest) {
            return if here {
                self.prepare(silo, key, claim, previous.map(Active::lineage), vec![reply])
            } else {
                Plan::Done
            };
        }
        if by_name && previous.is_none() && claim.is_none() && !self.doubts(silo, &key) {
            reply.answer(Resolved::ByName);
            return Plan::Done;
        }
        if here && (sent_on || self.locating.prefer_own_silo) {
            self.claim(silo, key, vec![reply], previous)
        } else {
            let question = self.look_up(silo, &key, vec![reply], (previous, claim));
            Plan::Locate(key, question)
        }
    }

    /// Prepare an activation of `key`, held under `claim`, following the one
    /// `previous` ends with, answering `replies` once it starts.
    pub(super) fn prepare(
        &mut self,
        silo: &SiloHandle<S>,
        key: I::Key,
        claim: Option<ClaimNumber>,
        previous: Option<(Option<Finished<S>>, Predecessor<S>)>,
        replies: Vec<Asking<I, S, Q>>,
    ) -> Plan<I, S, Q> {
        let (seed, active) = self.seed(silo, key, claim, previous);
        Plan::Start(seed, active, replies)
    }

    /// What an activation of `key` starts from, held under `claim` and
    /// following the one `previous` ends with, and what is kept of it.
    pub(super) fn seed(
        &mut self,
        silo: &SiloHandle<S>,
        key: I::Key,
        claim: Option<ClaimNumber>,
        previous: Option<(Option<Finished<S>>, Predecessor<S>)>,
    ) -> (Seed<I, S, Q>, Active<I, S, Q>) {
        let (after, previous) = previous.unzip();
        let (mailbox, inbox) = ChannelsOf::<S>::channel(self.mailbox);
        let (done, finished): (Done<S>, Finished<S>) = ChannelsOf::<S>::channel(Capacity::ONE);
        let (stopper, stop) = ChannelsOf::<S>::channel(Capacity::Unbounded);
        let (fence, fenced) = if self.mode == Mode::PerKey {
            let (fence, fenced) = ChannelsOf::<S>::channel(Capacity::Unbounded);
            (Some(fence), Some(fenced))
        } else {
            (None, None)
        };
        self.generations += 1;
        let lineage = Lineage {
            after: after.flatten(),
            done,
            generation: self.generations,
            stop,
            fence: fenced,
        };
        let active = Active {
            mailbox,
            finished: Some(finished),
            generation: self.generations,
            stopper,
            prepared: silo.binding().now(),
            fenced: false,
            fence,
            before: previous
                .as_ref()
                .and_then(|previous| previous.fence.clone()),
            parking: None,
            waiting: Vec::new(),
            claim,
        };
        let seed = Seed {
            key,
            inbox,
            lineage,
            previous,
        };
        (seed, active)
    }

    /// Record the activation `active` started, and answer its mailbox
    /// unless the silo was fenced while it started, with claims that lapse
    /// at `fenced`: the activation may serve nothing past that fence's
    /// deadline, and its senders learn when the claims lapse.
    pub(super) fn started(
        &mut self,
        silo: &SiloHandle<S>,
        key: I::Key,
        mut active: Active<I, S, Q>,
        replies: &[Asking<I, S, Q>],
        fenced: Option<Duration>,
    ) {
        if let Some(starting) = &self.starting
            && let Some(ending) = active.finished.take()
        {
            let _read_before_the_next_turn =
                ChannelsOf::<S>::try_send(starting, Ask::Started(ending));
        }
        match fenced {
            Some(lapse) => {
                active.fence(Self::deadline(silo, lapse));
                for reply in replies {
                    Self::refuse(silo, reply, lapse);
                }
            }
            None => {
                for reply in replies {
                    reply.answer(active.resolved());
                }
            }
        }
        if self.mode == Mode::PerKey {
            self.slots.insert(key, Slot::Active(active));
        }
    }

    /// The activation in `seed`, held under `claim`, was never started: keep
    /// waiting on the one it would have followed, which now holds that claim.
    /// That one was in no slot when the silo was fenced meanwhile, with claims
    /// that lapse at `fenced`, so it learns of that fence now, even when the
    /// fence was lifted since. Returns the key and the claim to release when
    /// nothing runs for it.
    pub(super) fn unstarted(
        &mut self,
        silo: &SiloHandle<S>,
        seed: Seed<I, S, Q>,
        claim: Option<ClaimNumber>,
        fenced: Option<Duration>,
    ) -> Option<(I::Key, ClaimNumber)> {
        let Seed {
            key,
            lineage,
            previous,
            ..
        } = seed;
        if let (Some(after), Some(previous)) = (lineage.after, previous) {
            let (mailbox, _closed) = ChannelsOf::<S>::channel(Capacity::ONE);
            let mut active = Active {
                mailbox,
                finished: Some(after),
                generation: previous.generation,
                stopper: previous.stopper,
                prepared: silo.binding().now(),
                fenced: previous.fenced,
                fence: previous.fence,
                before: None,
                parking: None,
                waiting: Vec::new(),
                claim,
            };
            if let Some(lapse) = fenced {
                active.fence(Self::deadline(silo, lapse));
            }
            self.slots.insert(key, Slot::Active(active));
            return None;
        }
        claim.map(|claim| (key, claim))
    }

    /// Remember the silos `at` that serve `key`, as the directory told at
    /// `since`, forgetting where another key is served when the activator
    /// remembers that of as many keys as it may.
    pub(super) fn remember(&mut self, key: I::Key, at: Whereabouts<PeerOf<S>>, since: Duration) {
        self.make_room(&key);
        self.slots.insert(key, Slot::Elsewhere { at, since });
    }

    /// Remember the silos `peers` that serve `key`, as the directory told this
    /// silo's ingress for a message that went by the grain's name to nobody,
    /// if nothing else is known of it. The ingress sent the message on itself,
    /// and without this the next would go by name again.
    pub(super) fn learn(&mut self, silo: &SiloHandle<S>, key: I::Key, peers: Vec<PeerOf<S>>) {
        if self.locating.by_name
            && self.lapse.is_none()
            && self.slots.get(&key).is_none()
            && let Some(at) = Whereabouts::of(peers)
        {
            self.remember(key, at, silo.binding().now());
        }
    }

    /// Remember for as long as a location that a message to `key` went by the
    /// grain's name, or to the silo thought to serve it, and that nobody knows
    /// whether it arrived, if messages for the grain may go by its name and
    /// nothing else is known of it. A silo that hangs may still be listened
    /// for, so the next messages ask the directory. It counts among the
    /// locations [remembered](Self::remember).
    pub(super) fn lose_track(&mut self, silo: &SiloHandle<S>, key: I::Key) {
        if !self.locating.by_name || self.slots.get(&key).is_some() {
            return;
        }
        self.make_room(&key);
        self.named().doubt(key, silo.binding().now());
    }

    /// Whether a message to `key` is [in doubt](Self::lose_track).
    fn doubts(&mut self, silo: &SiloHandle<S>, key: &I::Key) -> bool {
        let (now, ttl) = (silo.binding().now(), self.locating.ttl);
        let named = self.named.as_mut();
        named.is_some_and(|named| named.doubts(key, now, ttl))
    }

    /// What it keeps for an interface with a grain link.
    pub(super) fn named(&mut self) -> &mut Named<I::Key> {
        self.named.get_or_insert_default()
    }

    /// Doubt `key` no more, and forget another location when the activator
    /// remembers as many as it may.
    fn make_room(&mut self, key: &I::Key) {
        let doubted = self.named.as_mut().map_or(0, |named| {
            named.settle(key);
            named.doubted()
        });
        if let Capacity::Bounded(most) = self.locating.locations
            && self.slots.remembered() + doubted >= most.get()
        {
            if self.slots.remembered() > 0 {
                self.slots.forget_one();
            } else if let Some(named) = &mut self.named {
                named.settle_one();
            }
        }
    }

    /// Whether this silo holds the grain `key` under a claim that it was
    /// granted and did not give back.
    pub(super) fn holds(&self, key: &I::Key) -> bool {
        match self.slots.get(key) {
            Some(
                Slot::Active(active)
                | Slot::Pending {
                    previous: Some(active),
                    ..
                },
            ) => active.claim.is_some(),
            Some(Slot::Pending { .. } | Slot::Elsewhere { .. }) | None => false,
        }
    }
}

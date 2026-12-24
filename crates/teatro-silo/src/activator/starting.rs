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
use super::Held;
use super::Mode;
use super::Plan;
use super::Predecessor;
use super::Seed;
use super::Slot;
use crate::binding::Binding as _;
use crate::binding::Capacity;
use crate::binding::Channels as _;
use crate::binding::Silo;
use crate::cluster::PeerOf;
use crate::host::Ask;
use crate::host::ChannelsOf;
use crate::host::Done;
use crate::host::Finished;
use crate::host::Lineage;

impl<I: GrainInterface<Key: Hash>, S: Silo, F, Q: 'static> Activator<I, S, F, Q> {
    /// Decide where the grain `key`, known nowhere, goes. An activation
    /// started for it follows `previous`; the claims up to `claim` were asked
    /// for before.
    pub(super) fn place(
        &mut self,
        silo: &'static S,
        key: I::Key,
        reply: Asking<I, S, Q>,
        (previous, claim): Held<I, S, Q>,
    ) -> Plan<I, S, Q> {
        let local = self.local(silo, &key);
        if silo.network().is_none() || (local && self.mode == Mode::PerRequest) {
            return if local {
                self.prepare(silo, key, claim, previous.map(Active::lineage), vec![reply])
            } else {
                Plan::Done
            };
        }
        if local && self.locating.prefer_local {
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
        silo: &'static S,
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
        silo: &'static S,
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
        silo: &'static S,
        key: I::Key,
        mut active: Active<I, S, Q>,
        replies: &[Asking<I, S, Q>],
        fenced: Option<Duration>,
    ) {
        if self.mode == Mode::PerRequest
            && let Some(ending) = active.finished.take()
        {
            let _read_before_the_next_turn =
                ChannelsOf::<S>::try_send(&self.starting, Ask::Started(ending));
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
        silo: &'static S,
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

    /// Remember that `peer` holds `key`, as the directory told at `since`,
    /// forgetting another location when the activator remembers as many as
    /// it may.
    pub(super) fn remember(&mut self, key: I::Key, peer: PeerOf<S>, since: Duration) {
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
        self.slots.insert(key, Slot::Elsewhere { peer, since });
    }
}

//! What the directory's answers settle.

use alloc::vec::Vec;
use core::hash::Hash;

use teatro::GrainInterface;
use teatro::system::ClaimNumber;

use super::Activator;
use super::Active;
use super::Asking;
use super::Mode;
use super::Plan;
use super::Question;
use super::Retained;
use super::Settled;
use super::Settlement;
use super::Slot;
use super::Whereabouts;
use super::directory::is_me;
use crate::binding::Binding as _;
use crate::binding::Silo;
use crate::cluster::PeerOf;
use crate::delivery::Need;
use crate::handle::SiloHandle;

impl<I: GrainInterface<Key: Hash>, S: Silo, F, Q: 'static> Activator<I, S, F, Q> {
    /// Act on the directory's answer about `key`, if it answers what the slot
    /// asked last. Any other answer leaves the slot alone, and the claim it
    /// may have granted is given back unless the slot does so later.
    ///
    /// A silo that may run the
    /// grain takes it when the directory names this silo or none, as before
    /// its advertisements arrived there. Otherwise, while it names no silo
    /// that may host the grain, but one that drains, the senders waiting
    /// for it are told to ask again, so that they wait for a host until
    /// their message's deadline, even once that silo left the directory.
    /// They are dropped when it names none that drains either, names this
    /// silo, which may not run the grain, or did not answer: those not told
    /// of a drain before fail at once.
    pub(super) fn settle(
        &mut self,
        silo: &SiloHandle<S>,
        Settled {
            key,
            settlement,
            question: answered,
        }: Settled<I, S>,
    ) -> Plan<I, S, Q> {
        let held = matches!(settlement, Settlement::Held(_));
        let covered = match self.slots.get(&key) {
            Some(Slot::Pending { question, .. }) if *question == answered => None,
            Some(Slot::Pending { claim, .. } | Slot::Active(Active { claim, .. })) => Some(*claim),
            Some(Slot::Elsewhere { .. }) | None => Some(None),
        };
        if let Some(covered) = covered {
            return match answered {
                Question::Claim(claim) if !held && covered < Some(claim) => {
                    Plan::Release(key, claim)
                }
                Question::Claim(_) | Question::Lookup(_) | Question::Handed(_) => Plan::Done,
            };
        }
        let Some(Slot::Pending {
            parked,
            previous,
            fenced,
            claim,
            sought,
            ..
        }) = self.slots.remove(&key)
        else {
            return Plan::Done;
        };
        let settlement = match settlement {
            Settlement::Among(peers) => self.others(silo, &key, peers, sought.is_some()),
            settlement @ (Settlement::Claimed
            | Settlement::Placed
            | Settlement::Held(_)
            | Settlement::Nowhere
            | Settlement::Draining
            | Settlement::Failed) => settlement,
        };
        let elsewhere = matches!(settlement, Settlement::Held(_) | Settlement::Among(_));
        if self.stage.draining() && !elsewhere {
            if let Question::Claim(claim) = answered
                && claim.0 > self.drained_at
            {
                let granted = settlement == Settlement::Claimed && !fenced;
                return self.wake(silo, key, claim, parked, granted);
            }
            let answer = (answered, settlement);
            return self.settle_draining(silo, key, parked, (previous, claim), answer);
        }
        if sought.is_some() && !elsewhere {
            return self.keep(silo, key, parked, &settlement);
        }
        if let Some(lapse) = self.lapse
            && !elsewhere
        {
            for reply in &parked {
                Self::refuse(silo, reply, lapse);
            }
            return self.leave(key, (previous, claim));
        }
        match settlement {
            Settlement::Claimed if !fenced => {
                self.prepare(silo, key, claim, previous.map(Active::lineage), parked)
            }
            Settlement::Claimed => self.claim(silo, key, parked, previous),
            Settlement::Placed | Settlement::Nowhere | Settlement::Draining
                if self.on_silo(silo, &key) =>
            {
                match self.mode {
                    Mode::PerKey => self.claim(silo, key, parked, previous),
                    Mode::PerRequest | Mode::Remote => {
                        self.prepare(silo, key, claim, previous.map(Active::lineage), parked)
                    }
                }
            }
            Settlement::Draining => {
                for reply in &parked {
                    Self::ask_again(reply);
                }
                self.leave(key, (previous, claim))
            }
            Settlement::Placed | Settlement::Nowhere | Settlement::Failed => {
                self.leave(key, (previous, claim))
            }
            Settlement::Held(peer) => {
                let at = Whereabouts::One(peer);
                self.held(silo, key, at, &parked, (previous, claim))
            }
            Settlement::Among(peers) => {
                let at = Whereabouts::Among(peers);
                self.held(silo, key, at, &parked, (previous, claim))
            }
        }
    }

    /// What an answer that `peers` serve `key` means here. When this silo is
    /// one of them and may run the grain, the grain's place is here, unless the
    /// silo drains, whose stateless grains it `leaves` to others; and so it is
    /// when no other silo is named. Otherwise the others serve it.
    fn others(
        &self,
        silo: &SiloHandle<S>,
        key: &I::Key,
        mut peers: Vec<PeerOf<S>>,
        leaves: bool,
    ) -> Settlement<PeerOf<S>> {
        let named = peers.len();
        peers.retain(|peer| !is_me(silo, peer));
        let runs =
            peers.len() < named && !leaves && !self.stage.draining() && self.on_silo(silo, key);
        if runs || peers.is_empty() {
            Settlement::Placed
        } else {
            Settlement::Among(peers)
        }
    }

    /// The silos `at` serve `key`: send the messages of `parked` there, and
    /// remember them, unless `previous` is still ending here. The claims up to
    /// `claim` are released even when the answer to the last of them named
    /// another silo: an earlier one, served after it, may stand.
    fn held(
        &mut self,
        silo: &SiloHandle<S>,
        key: I::Key,
        at: Whereabouts<PeerOf<S>>,
        parked: &[Asking<I, S, Q>],
        (previous, claim): Retained<I, S, Q>,
    ) -> Plan<I, S, Q> {
        for reply in parked {
            self.choices.send(silo, &at, reply);
        }
        if previous.is_none() {
            self.remember(key.clone(), at, silo.binding().now());
        }
        self.leave(key, (previous, claim))
    }

    /// Act on the directory's answer about `key`, other than that another silo
    /// holds it, while this silo drains: let go of what this silo may have
    /// claimed and ask again where the grain lives, or tell the senders
    /// `parked` to ask again while no other silo may host it, which only an
    /// answer that named none says for certain, whatever became of this
    /// silo's lease. That one [drains](Settlement::Draining) says as much, and
    /// it may be this silo. They are told to ask again too while `previous` is
    /// still ending, which keeps the claim until then: they wait for that when
    /// they ask again, or for the claims to lapse if the silo is fenced.
    /// Without it, a fence tells them nothing: this silo holds nothing of the
    /// grain whose lapse they could wait for.
    ///
    /// When the directory names this silo although nothing of the grain runs
    /// or is claimed here, a release may have been lost, or a claim served
    /// after it, and other silos would send the grain's messages here until
    /// this one left. So it releases the grain again, up to the highest number
    /// it ever asked any claim under. The slot asked the last question about
    /// the grain, so every claim of it was made before, and one made later has
    /// a higher number, which the release leaves alone however late it is
    /// served; and a release removes only claims of the
    /// silo that asks, never another's. It does so once per lookup, since the
    /// directory may also name this silo for an advertisement made before the
    /// drain, which the one that says that it drains did not replace yet.
    /// Outside a drain a lost release needs nothing: the silo is
    /// sent the grain's messages and claims it again.
    ///
    /// When no other silo may host the grain, this one claims it for the
    /// outcomes of calls among `parked`, if it still [`wakes`](Self::wakes)
    /// grains for those, and [`wake`](Self::wake) acts on the answer. Only
    /// then does a draining silo claim anything.
    fn settle_draining(
        &mut self,
        silo: &SiloHandle<S>,
        key: I::Key,
        parked: Vec<Asking<I, S, Q>>,
        (previous, claim): Retained<I, S, Q>,
        (question, settlement): (Question, Settlement<PeerOf<S>>),
    ) -> Plan<I, S, Q> {
        let left = settlement == Settlement::Placed && !matches!(question, Question::Handed(_));
        let stale = claim.or_else(|| self.claimed.filter(|_| left));
        if let Some(claim) = stale
            && previous.is_none()
            && !parked.is_empty()
        {
            return self.hand(silo, key, claim, parked);
        }
        let nowhere = matches!(settlement, Settlement::Nowhere | Settlement::Draining);
        if nowhere
            && previous.is_none()
            && self.wakes()
            && self.on_silo(silo, &key)
            && parked.iter().any(Asking::wants_waking)
        {
            let parked = Self::outcomes(parked);
            return self.claim(silo, key, parked, None);
        }
        for reply in &parked {
            match self.lapse.filter(|_| previous.is_some()) {
                Some(lapse) => Self::refuse(silo, reply, lapse),
                None if nowhere && previous.is_none() => Self::nowhere(reply),
                None => Self::ask_again(reply),
            }
        }
        self.leave(key, (previous, claim))
    }

    /// Act on the answer to `claim`, made for the outcomes of calls while the
    /// silo drains: activate the grain for those among `parked` if it was
    /// `granted` and the silo still [`wakes`](Self::wakes) grains. Otherwise
    /// give it back, and have the senders ask again, which they do after a
    /// rest.
    fn wake(
        &mut self,
        silo: &SiloHandle<S>,
        key: I::Key,
        claim: ClaimNumber,
        parked: Vec<Asking<I, S, Q>>,
        granted: bool,
    ) -> Plan<I, S, Q> {
        if granted && self.wakes() && parked.iter().any(Asking::wants_waking) {
            self.woke();
            let parked = Self::outcomes(parked);
            return self.prepare(silo, key, Some(claim), None, parked);
        }
        for reply in &parked {
            Self::ask_again(reply);
        }
        Plan::Release(key, claim)
    }

    /// Those of `parked` that wait for the outcome of a call, the others told
    /// that no silo may host the grain.
    fn outcomes(mut parked: Vec<Asking<I, S, Q>>) -> Vec<Asking<I, S, Q>> {
        parked.retain(|reply| {
            let outcome = reply.need == Need::Outcome;
            if !outcome {
                Self::nowhere(reply);
            }
            outcome
        });
        parked
    }

    /// Release the claims of `key` up to `claim`, and then ask where it lives,
    /// for the senders `parked`.
    pub(super) fn hand(
        &mut self,
        silo: &SiloHandle<S>,
        key: I::Key,
        claim: ClaimNumber,
        parked: Vec<Asking<I, S, Q>>,
    ) -> Plan<I, S, Q> {
        let question = Question::Handed(self.number());
        self.ask(silo, &key, question, parked, (None, None));
        Plan::Hand(key, claim, question)
    }

    /// Claim `key` for the senders `parked`, its activation following
    /// `previous`.
    pub(super) fn claim(
        &mut self,
        silo: &SiloHandle<S>,
        key: I::Key,
        parked: Vec<Asking<I, S, Q>>,
        previous: Option<Active<I, S, Q>>,
    ) -> Plan<I, S, Q> {
        let claim = ClaimNumber(self.number());
        self.claimed = Some(claim);
        let question = Question::Claim(claim);
        self.ask(silo, &key, question, parked, (previous, Some(claim)));
        Plan::Claim(key, claim)
    }

    /// Start nothing for `key`. The fenced activation `previous`, still
    /// ending, gets its slot back, so its end is awaited and reported as
    /// before, and the claims up to `claim` are released only then, one just
    /// granted included: they keep other silos from running the grain beside
    /// it. Without one they are released now, whatever the directory answered
    /// to them: a claim may stand although its answer was lost.
    fn leave(&mut self, key: I::Key, (previous, claim): Retained<I, S, Q>) -> Plan<I, S, Q> {
        if let Some(previous) = previous {
            self.slots
                .insert(key, Slot::Active(Active { claim, ..previous }));
            return Plan::Done;
        }
        claim.map_or(Plan::Done, |claim| Plan::Release(key, claim))
    }
}

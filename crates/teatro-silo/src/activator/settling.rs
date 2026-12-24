//! What the directory's answers settle.

use alloc::vec::Vec;
use core::hash::Hash;

use teatro::GrainInterface;
use teatro::system::ClaimNumber;

use super::Activator;
use super::Active;
use super::Asking;
use super::Held;
use super::Mode;
use super::Plan;
use super::Question;
use super::Settled;
use super::Settlement;
use super::Slot;
use crate::binding::Binding as _;
use crate::binding::Silo;
use crate::cluster::PeerOf;
use crate::host::Resolved;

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
        silo: &'static S,
        Settled {
            key,
            settlement,
            question: answered,
        }: Settled<I, S>,
    ) -> Plan<I, S, Q> {
        let elsewhere = matches!(settlement, Settlement::Held(_));
        let covered = match self.slots.get(&key) {
            Some(Slot::Pending { question, .. }) if *question == answered => None,
            Some(Slot::Pending { claim, .. } | Slot::Active(Active { claim, .. })) => Some(*claim),
            Some(Slot::Elsewhere { .. }) | None => Some(None),
        };
        if let Some(covered) = covered {
            return match answered {
                Question::Claim(claim) if !elsewhere && covered < Some(claim) => {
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
        if self.stage.draining() && !elsewhere {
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
                for reply in &parked {
                    reply.answer(Resolved::Remote(peer.clone()));
                }
                self.held(silo, key, peer, (previous, claim))
            }
        }
    }

    /// The silo `peer` holds `key`: remember it, unless `previous` is still
    /// ending here. The claims up to `claim` are released even when `peer`
    /// was named in answer to the last of them: an earlier one, served after
    /// it, may stand.
    fn held(
        &mut self,
        silo: &'static S,
        key: I::Key,
        peer: PeerOf<S>,
        (previous, claim): Held<I, S, Q>,
    ) -> Plan<I, S, Q> {
        if previous.is_none() {
            self.remember(key.clone(), peer, silo.binding().now());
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
    /// it ever asked any claim under. That number stands since the drain
    /// began, as a draining silo claims nothing, so no newer claim exists that
    /// the release could remove; and a release removes only claims of the
    /// silo that asks, never another's. It does so once per lookup, since the
    /// directory may also name this silo for an advertisement made before the
    /// drain, which the one that says that it drains did not replace yet.
    /// Outside a drain a lost release needs nothing: the silo is
    /// sent the grain's messages and claims it again.
    fn settle_draining(
        &mut self,
        silo: &'static S,
        key: I::Key,
        parked: Vec<Asking<I, S, Q>>,
        (previous, claim): Held<I, S, Q>,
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
        for reply in &parked {
            match self.lapse.filter(|_| previous.is_some()) {
                Some(lapse) => Self::refuse(silo, reply, lapse),
                None if nowhere && previous.is_none() => Self::nowhere(reply),
                None => Self::ask_again(reply),
            }
        }
        self.leave(key, (previous, claim))
    }

    /// Release the claims of `key` up to `claim`, and then ask where it lives,
    /// for the senders `parked`.
    pub(super) fn hand(
        &mut self,
        silo: &'static S,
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
        silo: &'static S,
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
    fn leave(&mut self, key: I::Key, (previous, claim): Held<I, S, Q>) -> Plan<I, S, Q> {
        if let Some(previous) = previous {
            self.slots
                .insert(key, Slot::Active(Active { claim, ..previous }));
            return Plan::Done;
        }
        claim.map_or(Plan::Done, |claim| Plan::Release(key, claim))
    }
}

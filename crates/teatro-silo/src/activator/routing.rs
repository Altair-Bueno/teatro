//! Where a request for a key goes: placing it here, parking it, sending it
//! away or looking its grain up.

use alloc::vec;
use alloc::vec::Vec;
use core::hash::Hash;
use core::mem;
use core::time::Duration;

use teatro::GrainInterface;

use super::Activator;
use super::Active;
use super::Asking;
use super::Plan;
use super::Question;
use super::Resolve;
use super::Retained;
use super::Settlement;
use super::Slot;
use super::Stage;
use super::Trust;
use super::Whereabouts;
use super::directory::is_me;
use crate::binding::Binding as _;
use crate::binding::Capacity;
use crate::binding::Channels as _;
use crate::binding::Silo;
use crate::cluster::PeerOf;
use crate::delivery::Need;
use crate::handle::SiloHandle;
use crate::host::Ask;
use crate::host::ChannelsOf;
use crate::host::Resolved;

impl<I: GrainInterface<Key: Hash>, S: Silo, F, Q: 'static> Activator<I, S, F, Q> {
    /// Answer from what is known about `key`, or plan how to learn more.
    pub(super) fn plan(
        &mut self,
        silo: &SiloHandle<S>,
        Resolve {
            key,
            reply,
            trust,
            crosses,
            foreign,
            from,
            need,
        }: Resolve<I, S, Q>,
    ) -> Plan<I, S, Q> {
        let reply = Asking { reply, from, need };
        let draining = self.stage.draining();
        let standalone = silo.network().is_none();
        if draining && !(standalone && need == Need::Outcome && self.wakes()) {
            return self.redirect(silo, key, reply, (trust, crosses));
        }
        if self.stage == Stage::Leaving && self.on_silo(silo, &key) {
            return match foreign {
                Some(until) if silo.network().is_some() => self.send_away(silo, key, reply, until),
                Some(_) | None => self.prepare(silo, key, None, None, vec![reply]),
            };
        }
        let now = silo.binding().now();
        let patience = silo.config().response_timeout;
        let ttl = self.locating.ttl;
        // A peer sent the message on, or did not take it. The directory may
        // name that one here until it heard of its drain.
        let sent_on = trust == Trust::Fresh && reply.from.is_some() && self.on_silo(silo, &key);
        match self.slots.get_mut(&key) {
            Some(Slot::Active(active))
                if !active.fenced && ChannelsOf::<S>::room(&active.mailbox).is_some() =>
            {
                reply.answer(active.resolved());
                return Plan::Done;
            }
            Some(Slot::Pending {
                question,
                parked,
                since,
                previous,
                ..
            }) if self.lapse.is_none() && now < since.saturating_add(patience) => {
                parked.push(reply);
                if sent_on && !matches!(question, Question::Claim(_)) {
                    let (parked, previous) = (mem::take(parked), previous.take());
                    return self.claim(silo, key, parked, previous);
                }
                return Plan::Done;
            }
            Some(Slot::Elsewhere { at, since })
                if trust != Trust::Fresh
                    && ttl.is_none_or(|ttl| now < since.saturating_add(ttl)) =>
            {
                self.choices.send(silo, at, &reply);
                return Plan::Done;
            }
            Some(_) | None => {}
        }
        if let Some(lapse) = self.lapse {
            Self::refuse(silo, &reply, lapse);
            return Plan::Done;
        }
        let by_name = trust == Trust::ByName;
        let plan = match self.slots.remove(&key) {
            Some(Slot::Active(active)) if active.fenced => {
                let claim = active.claim;
                self.place(silo, key, (reply, sent_on), (Some(active), claim), false)
            }
            Some(Slot::Active(active)) => {
                let claim = active.claim;
                self.prepare(silo, key, claim, Some(active.lineage()), vec![reply])
            }
            Some(Slot::Pending {
                previous, claim, ..
            }) => self.place(silo, key, (reply, sent_on), (previous, claim), by_name),
            Some(Slot::Elsewhere { .. }) | None => {
                self.place(silo, key, (reply, sent_on), (None, None), by_name)
            }
        };
        if draining && matches!(plan, Plan::Start(..)) {
            self.woke();
        }
        plan
    }

    /// Tell the activator's own loop that an outcome starts an activation while
    /// the silo drains.
    pub(super) fn woke(&self) {
        if let Some(waking) = &self.waking {
            let _read_before_the_next_turn = ChannelsOf::<S>::try_send(waking, Ask::Woke);
        }
    }

    /// Whether the outcome of a call starts an activation on this silo, which
    /// drains, where the grain can live nowhere else: until a drain gave up
    /// waiting for the activations, or is about to end the lease.
    pub(super) fn wakes(&self) -> bool {
        self.lapse.is_none() && self.stage == Stage::Draining && !self.closed
    }

    /// On a silo that drains or did: answer `reply`, for a message that a peer
    /// sent to the stateless grain `key` and that can wait until `until`, with
    /// another silo that hosts the grain, as the directory says or said not
    /// long ago, or start an activation here when no other does.
    ///
    /// The directory has half of the time left to say so, as the message may
    /// still have to run here. When that is over before the time an earlier
    /// message gave it, it is asked again for all that wait. Those whose time
    /// for it passed get an activation here instead, as when it
    /// [did not answer](Self::keep).
    fn send_away(
        &mut self,
        silo: &SiloHandle<S>,
        key: I::Key,
        reply: Asking<I, S, Q>,
        until: Duration,
    ) -> Plan<I, S, Q> {
        let now = silo.binding().now();
        let by = now.saturating_add(until.saturating_sub(now) / 2);
        let ttl = self.locating.ttl;
        let (mut parked, mut late) = (Vec::new(), Vec::new());
        match self.slots.get_mut(&key) {
            Some(Slot::Elsewhere { at, since })
                if ttl.is_none_or(|ttl| now < since.saturating_add(ttl)) =>
            {
                if matches!(at, Whereabouts::One(peer) if is_me(silo, peer)) {
                    return self.prepare(silo, key, None, None, vec![reply]);
                }
                self.choices.send(silo, at, &reply);
                return Plan::Done;
            }
            Some(Slot::Pending {
                parked: waiting,
                sought,
                ..
            }) => {
                let in_time = sought.filter(|sought| now < *sought);
                if in_time.is_some_and(|sought| sought <= by) {
                    waiting.push(reply);
                    return Plan::Done;
                }
                let waited = mem::take(waiting);
                if in_time.is_some() {
                    parked = waited;
                } else {
                    late = waited;
                }
            }
            Some(Slot::Active(_) | Slot::Elsewhere { .. }) | None => {}
        }
        parked.push(reply);
        let question = Question::Lookup(self.number());
        self.ask(silo, &key, question, parked, (None, None));
        if let Some(Slot::Pending { sought, .. }) = self.slots.get_mut(&key) {
            *sought = Some(by);
        }
        Plan::Seek(key, question, by, late)
    }

    /// Act on the directory's answer about the stateless grain `key`, other
    /// than that another silo hosts it, once this silo began to drain: each
    /// message of those `parked` gets an activation here. That no silo takes
    /// the grain, be it that only silos that drain hosted it, is remembered
    /// like any location, while an answer that names this silo may precede
    /// the advertisement that tells of its drain.
    pub(super) fn keep(
        &mut self,
        silo: &SiloHandle<S>,
        key: I::Key,
        parked: Vec<Asking<I, S, Q>>,
        settlement: &Settlement<PeerOf<S>>,
    ) -> Plan<I, S, Q> {
        if matches!(settlement, Settlement::Nowhere | Settlement::Draining)
            && let Some(network) = silo.network()
        {
            let here = Whereabouts::One(network.me.clone());
            self.remember(key.clone(), here, silo.binding().now());
        }
        Plan::StartEach(key, parked)
    }

    /// While the silo drains: answer `reply` with a silo known to serve
    /// `key`, with the mailbox kept for the messages of an activation still
    /// retiring when its message `crosses` to another silo, or park it with
    /// that activation, or with a question to the directory; or else ask
    /// the directory where the grain lives, claiming nothing. The outcome of a
    /// call goes to an activation that another outcome started, as long as that
    /// takes messages: it may be asked to retire only once this one arrived.
    /// Unless [`Fresh`](Trust::Fresh), the silo remembered to hold the grain is
    /// trusted. A standalone silo has nowhere to send it. While the silo is
    /// fenced, only the senders to a grain whose activation still runs here
    /// wait for the claims to lapse: a draining silo claims nothing for the
    /// others, and may stay fenced for good.
    fn redirect(
        &mut self,
        silo: &SiloHandle<S>,
        key: I::Key,
        reply: Asking<I, S, Q>,
        (trust, crosses): (Trust, bool),
    ) -> Plan<I, S, Q> {
        if silo.network().is_none() {
            return Plan::Done;
        }
        let now = silo.binding().now();
        let patience = silo.config().response_timeout;
        let ttl = self.locating.ttl;
        let most = self.mailbox;
        let overdue = self.stage == Stage::Overdue;
        let drained_at = self.drained_at;
        match self.slots.get_mut(&key) {
            Some(
                Slot::Active(_)
                | Slot::Pending {
                    previous: Some(_), ..
                },
            ) if let Some(lapse) = self.lapse => {
                Self::refuse(silo, &reply, lapse);
                return Plan::Done;
            }
            Some(Slot::Active(_)) if overdue => {
                if reply.need != Need::Expendable {
                    self.turned_away.push(reply);
                }
                return Plan::Done;
            }
            Some(Slot::Active(active))
                if reply.need == Need::Outcome
                    && active.claim.is_some_and(|claim| claim.0 > drained_at)
                    && !active.fenced
                    && ChannelsOf::<S>::room(&active.mailbox).is_some() =>
            {
                reply.answer(active.resolved());
                return Plan::Done;
            }
            Some(Slot::Active(active)) if crosses => {
                Self::take_in(active, &reply, most, now);
                return Plan::Done;
            }
            Some(Slot::Active(active)) => {
                Self::park(&mut active.waiting, reply, most);
                return Plan::Done;
            }
            Some(Slot::Pending { parked, since, .. }) if now < since.saturating_add(patience) => {
                Self::park(parked, reply, most);
                return Plan::Done;
            }
            Some(Slot::Elsewhere { at, since })
                if trust != Trust::Fresh
                    && ttl.is_none_or(|ttl| now < since.saturating_add(ttl)) =>
            {
                self.choices.send(silo, at, &reply);
                return Plan::Done;
            }
            Some(_) | None => {}
        }
        let (mut parked, held) = match self.slots.remove(&key) {
            Some(Slot::Pending {
                parked,
                previous,
                claim,
                ..
            }) => (parked, (previous, claim)),
            Some(Slot::Active(_) | Slot::Elsewhere { .. }) | None => (Vec::new(), (None, None)),
        };
        Self::park(&mut parked, reply, most);
        let question = self.look_up(silo, &key, parked, held);
        Plan::Locate(key, question)
    }

    /// Answer `reply` with the mailbox kept for the messages of `active`,
    /// retiring while the silo drains, made with room for `most` of them:
    /// once it is full, a sender waits for room as it does for a full
    /// mailbox, until its deadline.
    fn take_in(
        active: &mut Active<I, S, Q>,
        reply: &Asking<I, S, Q>,
        most: Capacity,
        now: Duration,
    ) {
        let (parking, _) = active
            .parking
            .get_or_insert_with(|| ChannelsOf::<S>::channel(most));
        reply.answer(Resolved::OnSilo(parking.clone(), now));
    }

    /// Add `reply` to the senders `parked`, at most `most` of them still
    /// waiting; past that, tell it to ask again.
    fn park(parked: &mut Vec<Asking<I, S, Q>>, reply: Asking<I, S, Q>, most: Capacity) {
        if let Capacity::Bounded(most) = most
            && parked.len() >= most.get()
        {
            parked.retain(Asking::waits);
            if parked.len() >= most.get() {
                Self::ask_again(&reply);
                return;
            }
        }
        parked.push(reply);
    }

    /// Tell `reply` that no silo takes its message yet because of a drain,
    /// so that it asks again until its deadline.
    pub(super) fn ask_again(reply: &Asking<I, S, Q>) {
        reply.answer(Resolved::Draining);
    }

    /// [`ask_again`](Self::ask_again), the directory having answered that no
    /// silo may host the grain.
    pub(super) fn nowhere(reply: &Asking<I, S, Q>) {
        reply.answer(Resolved::Nowhere);
    }

    /// The number of the next question to the directory.
    pub(super) const fn number(&mut self) -> u64 {
        self.questions += 1;
        self.questions
    }

    /// Note that the directory is asked where `key` lives, as [`ask`](Self::ask)
    /// does. Returns the question.
    pub(super) fn look_up(
        &mut self,
        silo: &SiloHandle<S>,
        key: &I::Key,
        parked: Vec<Asking<I, S, Q>>,
        held: Retained<I, S, Q>,
    ) -> Question {
        let question = Question::Lookup(self.number());
        self.ask(silo, key, question, parked, held);
        question
    }

    /// Note that the directory is asked `question` about `key` for the senders
    /// `parked`, after the fenced activation `previous`, if one is still
    /// ending, and the claims up to `claim`.
    pub(super) fn ask(
        &mut self,
        silo: &SiloHandle<S>,
        key: &I::Key,
        question: Question,
        parked: Vec<Asking<I, S, Q>>,
        (previous, claim): Retained<I, S, Q>,
    ) {
        let pending = Slot::Pending {
            question,
            parked,
            since: silo.binding().now(),
            previous,
            fenced: false,
            claim,
            sought: None,
        };
        self.slots.insert(key.clone(), pending);
    }
}

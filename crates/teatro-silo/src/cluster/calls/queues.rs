//! The queues of the calls and one-way messages to grains on other silos that
//! had no room, and of those that came back and wait to leave again. Both are
//! called calls here: once a one-way message left, it differs in nothing from a
//! call that this silo sent on for another.

use alloc::collections::VecDeque;
use alloc::vec::Vec;
use core::hash::Hash;
use core::hash::Hasher;
use core::mem;
use core::num::NonZeroUsize;
use core::time::Duration;

use hashbrown::HashMap;
use teatro::CallError;
use teatro::Refusal;
use teatro::runtime::Fingerprint;
use teatro::system::Allow;
use teatro::system::CallId;
use teatro::system::IngressApi;

use super::Calls;
use super::Expect;
use super::GivenBack;
use super::Turns;
use crate::binding::Channels;
use crate::binding::Silo;
use crate::cluster::BufferOf;
use crate::cluster::PeerOf;
use crate::host::ChannelsOf;
use crate::host::Envelope;
use crate::host::Mailbox;

/// A grain as frames name it: the interface it is reached through, and its
/// encoded key.
#[derive(Debug, Clone)]
pub struct Callee<B> {
    /// Its interface.
    pub interface: Fingerprint,
    /// Its encoded key.
    pub key: B,
}

impl<B: AsRef<[u8]>> PartialEq for Callee<B> {
    fn eq(&self, other: &Self) -> bool {
        self.interface == other.interface && self.key.as_ref() == other.key.as_ref()
    }
}

impl<B: AsRef<[u8]>> Eq for Callee<B> {}

impl<B: AsRef<[u8]>> Hash for Callee<B> {
    fn hash<H: Hasher>(&self, state: &mut H) {
        self.interface.hash(state);
        self.key.as_ref().hash(state);
    }
}

/// What the calls grain answers a call that asked to leave, once it may. A
/// one-way message without a turn has a place among the requests on their way
/// to its peer, which it has to give back.
pub(crate) struct Departure<B> {
    /// Its [`id`](CallId::id); `None` when the silo awaits too many calls
    /// already, and this one must not leave.
    pub(crate) id: Option<u64>,
    /// The grain it is for, handed back.
    pub(crate) to: Callee<B>,
    /// Its place in the order of all calls, which it brings back if it asks to
    /// leave again.
    pub(crate) place: u64,
    /// When it stops waiting for room, if it holds a turn of its grain's
    /// queue, which it has to give back.
    pub(crate) turn: Option<Duration>,
    /// Whether it waited for that turn, so that its grain may live elsewhere
    /// by now.
    pub(crate) waited: bool,
    /// Whether it must not leave [by name](super::Toward::Name), as requests
    /// hold every place it could take. It has neither a turn nor a place.
    pub(crate) crowded: bool,
}

/// The first answer to a call or a one-way message that has to wait in the
/// queue of its grain for a turn, which had no room.
pub(crate) struct InLine;

/// The first answer to a one-way message that has to wait for a place among the
/// requests on their way to its peer. [`InLine`] may still follow.
pub(crate) struct Waits;

/// The one word that settles a turn: whose it is, and whether the call may
/// still wait at its grain, as nobody will know how it fared. Such a turn stays
/// out until its leave ended, unless that ended before.
pub(crate) type Freed<S> = (CallId<PeerOf<S>>, bool);

/// The queue of one grain.
struct Line<S: Silo> {
    /// The calls that wait, each with its place in the order of all calls, by
    /// which they are sorted.
    waiting: VecDeque<(u64, Waiting<S>)>,
    /// How many of its turns are out, not counting those of late calls.
    out: usize,
    /// Whether it stands in the rota.
    listed: bool,
}

impl<S: Silo> Line<S> {
    /// Whether a call waits in it that may have one of its `offers` turns.
    fn wants(&self, offers: usize) -> bool {
        !self.waiting.is_empty() && self.out < offers
    }

    /// Whether nothing waits in it and no turn of it is out.
    fn is_over(&self) -> bool {
        self.waiting.is_empty() && self.out == 0
    }
}

/// A call waiting for a turn.
enum Waiting<S: Silo> {
    /// One that did not leave yet, whose caller waits in its own task.
    Caller(Expect<S>),
    /// One that came back, which the ingress keeps.
    Kept(CallId<PeerOf<S>>),
}

/// A call that came back, which the ingress keeps.
struct Kept<S: Silo> {
    to: Callee<BufferOf<S>>,
    /// When it is given up.
    until: Duration,
    /// Its place in the order of all calls.
    order: u64,
    stage: Stage,
}

impl<S: Silo> Kept<S> {
    /// Why it is refused if it is given up now.
    const fn refusal(&self) -> Refusal {
        match self.stage {
            Stage::Rests(_) => Refusal::Other,
            Stage::InLine | Stage::Spent => Refusal::Full,
        }
    }
}

/// Where a call that came back stands.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Stage {
    /// It may leave again at this instant, or then waits in the queue of its
    /// grain, if there is one.
    Rests(Duration),
    /// It waits in the queue of its grain.
    InLine,
    /// It was offered until its leave ended, and waits for its end.
    Spent,
}

/// The turn of a call that was offered. It takes room until the word that
/// settles it was read, however long ago the call was given up, so that this
/// word finds room.
struct Turn<S: Silo> {
    to: Callee<BufferOf<S>>,
    /// The call's place in the order of all calls.
    order: u64,
    /// When its leave ends.
    ends: Duration,
    /// When the call is given up.
    until: Duration,
    fate: Fate,
}

impl<S: Silo> Turn<S> {
    /// When something becomes of it without any word of the call, if it
    /// `settles` even so.
    fn next(&self, settles: bool) -> Option<Duration> {
        match self.fate {
            Fate::Out | Fate::Abandoned | Fate::Lost => Some(self.ends),
            Fate::Late => settles.then_some(self.until),
            Fate::Over => None,
        }
    }
}

/// What is known of a call that was offered.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Fate {
    /// It may wait at its grain: its turn is out, and drains wait for it.
    Out,
    /// Its leave ended, so that the next call has its turn, but word of how it
    /// fared is still to come: drains wait for that until the call is given up,
    /// and for a one-way message of this silo until its link settles it,
    /// however late that is.
    Late,
    /// Its caller went away before its link answered: its turn stays out until
    /// its leave ended, unless its link settles it before, but no drain waits
    /// for it.
    Abandoned,
    /// Its leave ended, and it was given up or its caller went away, but its
    /// link did not settle it. Nothing waits for it, and only the room its turn
    /// takes is still to come back.
    Over,
    /// Its link settled it, but nobody will know how it fared: its turn stays
    /// out until its leave ended, and no drain waits for it.
    Lost,
}

/// Every queue, the calls that came back, and the turns that are out.
///
/// Calls have one order, in which the grain first heard of them: of one this
/// silo made, and of each one-way message it sends, as it asked to leave, and
/// of a call it sent on for another silo as that first came back. Each queue is
/// sorted by it, however often a call leaves and comes back, so that a call
/// passes none that was there before it, and calls that other silos keep
/// sending do not pass those made here. One that this silo made brings its
/// place back when it asks to leave again, as its link refused it, but younger
/// ones may leave while it rests. One that comes back although its caller went
/// away is let go.
///
/// The turn of a call goes to the next one of its grain as its leave ends, or
/// sooner if the call arrived or came back. There is room for a limited number
/// of turns, those that no link settled yet included: as many as each of the
/// two channels they pass through holds, which are `words`, on which the
/// ingress hears whose turn it is, and `freed`, on which turns come back. So
/// `freed` has room for the one word that settles each. While there is no more
/// room, the grains whose queues want a turn stand in `rota`, and get one each,
/// in rotation. What finds `words` full waits until the ingress read it, which
/// wakes the grain each time it does.
pub(crate) struct Queues<S: Silo> {
    /// This silo, to which its one-way messages belong.
    me: PeerOf<S>,
    lines: HashMap<Callee<BufferOf<S>>, Line<S>>,
    kept: HashMap<CallId<PeerOf<S>>, Kept<S>>,
    turns: HashMap<CallId<PeerOf<S>>, Turn<S>>,
    /// The places in the order of the calls of other silos that left again
    /// without being offered, in case they come back, and when each is given
    /// up. A call of this silo has its place among those awaited, and that of a
    /// one-way message is its id.
    away: HashMap<CallId<PeerOf<S>>, (u64, Duration)>,
    /// The grains whose queues want a turn and wait for room for one, the next
    /// one first.
    rota: VecDeque<Callee<BufferOf<S>>>,
    /// The place in the order of the next call heard of.
    order: u64,
    /// How many turns of one queue may be out.
    offers: usize,
    /// How long before a call is given up its leave ends, at most.
    margin: Duration,
    words: Mailbox<IngressApi<BufferOf<S>, PeerOf<S>>, S>,
    freed: Turns<S>,
    /// How many turns there may be, of all grains together.
    room: usize,
    /// Calls given up that the ingress still has to hear of, and why they are
    /// refused if their time ran out.
    ended: Vec<(CallId<PeerOf<S>>, Option<Refusal>)>,
    /// The earliest instant at which something here ends or may leave.
    next: Option<Duration>,
    /// The instant the ingress was asked to wake the grain at.
    asked: Option<Duration>,
    /// Whether something could not go on for want of room in `words`.
    stuck: bool,
}

impl<S: Silo> Queues<S> {
    /// No queue yet of the silo `me`, each to have at most `offers` turns out.
    /// A leave ends `margin` before its call is given up. The ingress reads
    /// `words`, and turns given back on `freeing` arrive at `freed`.
    pub(crate) fn new(
        me: PeerOf<S>,
        offers: NonZeroUsize,
        margin: Duration,
        words: Mailbox<IngressApi<BufferOf<S>, PeerOf<S>>, S>,
        freeing: &<ChannelsOf<S> as Channels>::Sender<Freed<S>>,
        freed: Turns<S>,
    ) -> Self {
        let rooms = [
            ChannelsOf::<S>::room(&words),
            ChannelsOf::<S>::room(freeing),
        ];
        Self {
            me,
            lines: HashMap::new(),
            kept: HashMap::new(),
            turns: HashMap::new(),
            away: HashMap::new(),
            rota: VecDeque::new(),
            order: 0,
            offers: offers.get(),
            margin,
            words,
            freed,
            room: rooms.into_iter().flatten().min().unwrap_or(0),
            ended: Vec::new(),
            next: None,
            asked: None,
            stuck: false,
        }
    }

    /// Whether a call to `to` has to wait for a turn.
    pub(super) fn has(&self, to: &Callee<BufferOf<S>>) -> bool {
        self.lines.contains_key(to)
    }

    /// The place in the order of a call heard of now for the first time.
    pub(super) const fn place(&mut self) -> u64 {
        let place = self.order;
        self.order = place.wrapping_add(1);
        place
    }

    /// How this silo knows the one-way message with this `place` in the order.
    pub(super) fn one_way(&self, place: u64) -> CallId<PeerOf<S>> {
        CallId {
            origin: Some(self.me.clone()),
            id: place,
        }
    }

    /// Whether `call` is a one-way message of this silo.
    fn is_one_way(&self, call: &CallId<PeerOf<S>>) -> bool {
        call.origin.as_ref() == Some(&self.me)
    }

    /// When something becomes of the `turn` of `call` without any word of it.
    /// Only its link tells how a one-way message fared.
    fn next_of(&self, call: &CallId<PeerOf<S>>, turn: &Turn<S>) -> Option<Duration> {
        turn.next(!self.is_one_way(call))
    }

    /// The calls that were offered whose fate is still to come.
    pub(super) fn offered(&self) -> impl Iterator<Item = &CallId<PeerOf<S>>> {
        let offered = |(call, turn): (_, &Turn<S>)| {
            matches!(turn.fate, Fate::Out | Fate::Late).then_some(call)
        };
        self.turns.iter().filter_map(offered)
    }

    /// Tell the ingress; whether its channel had room.
    fn tell(&self, word: Allow<PeerOf<S>>) -> bool {
        let word = Envelope::internal((), word.into());
        ChannelsOf::<S>::try_send(&self.words, word).is_ok()
    }

    /// The call `call`, which the ingress keeps, is given up: `expired` says
    /// why it is refused if its time ran out.
    fn end(&mut self, call: CallId<PeerOf<S>>, expired: Option<Refusal>) {
        let word = Allow::End {
            call: call.clone(),
            expired,
        };
        if !self.tell(word) {
            self.ended.push((call, expired));
            self.stuck = true;
        }
    }

    /// The time of call `id` of this silo ran out: have its caller `told` why
    /// it is refused, and then the ingress, if that keeps it.
    pub(super) fn expire(&mut self, id: u64, told: impl FnOnce(Refusal)) {
        let call = CallId { origin: None, id };
        let kept = self.kept.remove(&call);
        let refusal = kept.as_ref().map_or(Refusal::Other, Kept::refusal);
        told(refusal);
        if kept.is_some() {
            self.end(call, Some(refusal));
        }
    }

    /// Something ends, or may go on, at `at`.
    fn note(&mut self, at: Duration) {
        self.next = Some(self.next.map_or(at, |next| next.min(at)));
    }

    /// When the leave of a call offered `now` ends that is given up at
    /// `until`: early enough for its receipt to be back by then.
    fn leave(&self, now: Duration, until: Duration) -> Duration {
        let left = until.saturating_sub(now);
        until.saturating_sub(self.margin.min(left / 2))
    }

    /// Put a call into the queue of `to`, at its place in the `order`.
    fn line_up(&mut self, to: &Callee<BufferOf<S>>, order: u64, waiting: Waiting<S>) {
        if let Some(line) = self.lines.get_mut(to) {
            let at = line.waiting.partition_point(|(other, _)| *other < order);
            line.waiting.insert(at, (order, waiting));
            return;
        }
        let line = Line {
            waiting: VecDeque::from([(order, waiting)]),
            out: 0,
            listed: false,
        };
        self.lines.insert(to.clone(), line);
    }

    /// The queue of `to` stands in the rota if it wants a turn, behind those
    /// that do already.
    fn list(&mut self, to: Callee<BufferOf<S>>) {
        if let Some(line) = self.lines.get_mut(&to)
            && !line.listed
            && line.wants(self.offers)
        {
            line.listed = true;
            self.rota.push_back(to);
        }
    }

    /// The leave of a call to `to` whose turn was out is over.
    fn come_in(&mut self, to: &Callee<BufferOf<S>>) {
        if let Some(line) = self.lines.get_mut(to) {
            line.out = line.out.saturating_sub(1);
        }
    }

    /// The turn of `call` is over: whose queue it was of, if there was one.
    fn give_back(&mut self, call: &CallId<PeerOf<S>>) -> Option<Callee<BufferOf<S>>> {
        let Turn { to, fate, .. } = self.turns.remove(call)?;
        match fate {
            Fate::Out | Fate::Abandoned | Fate::Lost => self.come_in(&to),
            Fate::Late | Fate::Over => {}
        }
        Some(to)
    }

    /// The next call in the queue of `to`, while one of its turns is free.
    fn next_in(&mut self, to: &Callee<BufferOf<S>>) -> Option<(u64, Waiting<S>)> {
        let line = self.lines.get_mut(to)?;
        if !line.wants(self.offers) {
            return None;
        }
        line.waiting.pop_front()
    }

    /// `call` has a `turn` that is out.
    fn take_turn(&mut self, call: CallId<PeerOf<S>>, turn: Turn<S>) {
        if let Some(line) = self.lines.get_mut(&turn.to) {
            line.out += 1;
        }
        self.note(turn.ends);
        self.turns.insert(call, turn);
    }

    /// Drop the calls that wait no more at `now`, and then the queues that are
    /// over.
    fn prune(&mut self, now: Duration) {
        let kept = &self.kept;
        self.lines.retain(|_, line| {
            line.waiting.retain(|(_, waiting)| match waiting {
                Waiting::Caller(expect) => expect.until > now,
                Waiting::Kept(call) => kept.contains_key(call),
            });
            !line.is_over()
        });
        let lines = &self.lines;
        self.rota.retain(|to| lines.contains_key(to));
        self.away.retain(|_, (_, until)| *until > now);
    }
}

impl<S: Silo> Calls<S> {
    /// Go on with the queues before a turn of the grain: take in the turns
    /// given back, and what ended by `now`.
    pub(super) fn catch_up(&mut self, now: Duration) {
        while let Some((call, lost)) = ChannelsOf::<S>::try_recv(&mut self.queues.freed) {
            self.settle_turn(now, &call, lost);
        }
        if mem::take(&mut self.queues.stuck) {
            for (call, expired) in mem::take(&mut self.queues.ended) {
                self.queues.end(call, expired);
            }
            self.queues.next = Some(now);
        }
        if self.queues.next.is_some_and(|next| next <= now) {
            self.sweep(now);
        }
    }

    /// Have the ingress wake the grain for what comes next in the queues.
    pub(super) fn plan_ahead(&mut self) {
        let next = self.queues.next;
        if next.is_none() || next == self.queues.asked {
            return;
        }
        if next.is_some_and(|next| self.queues.tell(Allow::Wake(next))) {
            self.queues.asked = next;
        } else {
            self.queues.stuck = true;
        }
    }

    /// Give up what ended by `now`, let what may leave leave, and find out
    /// what comes next.
    fn sweep(&mut self, now: Duration) {
        let queues = &self.queues;
        let mut over = Vec::new();
        for (call, turn) in &queues.turns {
            if queues.next_of(call, turn).is_some_and(|next| next <= now) {
                over.push((turn.order, call.clone()));
            }
        }
        let mut expired = Vec::new();
        let mut rested = Vec::new();
        for (call, kept) in &queues.kept {
            if kept.until <= now {
                expired.push((kept.order, call.clone()));
            } else if matches!(kept.stage, Stage::Rests(until) if until <= now) {
                rested.push((kept.order, call.clone()));
            }
        }
        for calls in [&mut over, &mut expired, &mut rested] {
            calls.sort_unstable_by_key(|(order, _)| *order);
        }
        for (_, call) in over {
            self.end_leave(now, &call);
        }
        for (_, call) in expired {
            let Some(kept) = self.queues.kept.remove(&call) else {
                continue;
            };
            let refusal = kept.refusal();
            self.refuse(&call, refusal);
            self.queues.end(call, Some(refusal));
        }
        for (_, call) in rested {
            if !self.go_on(now, call) {
                break;
            }
        }
        self.queues.prune(now);
        self.share(now);
        self.look_ahead();
    }

    /// The leave of `call` ended by `now`, or, if it was late, its time: the
    /// next call may have its turn, if there is room. Drains wait for one that
    /// is late until its time ran out, and then hear nothing, so that they do
    /// not end clean. For a one-way message of this silo they wait until its
    /// link settles it.
    fn end_leave(&mut self, now: Duration, call: &CallId<PeerOf<S>>) {
        let one_way = self.queues.is_one_way(call);
        let Some(turn) = self.queues.turns.get_mut(call) else {
            return;
        };
        let to = turn.to.clone();
        let was = turn.fate;
        turn.fate = match was {
            Fate::Out if one_way || turn.until > now => Fate::Late,
            Fate::Out | Fate::Abandoned | Fate::Late | Fate::Over => Fate::Over,
            Fate::Lost => Fate::Lost,
        };
        let forsaken = turn.fate == Fate::Over && matches!(was, Fate::Out | Fate::Late);
        match was {
            Fate::Out | Fate::Abandoned => self.queues.come_in(&to),
            Fate::Late | Fate::Over => {}
            Fate::Lost => drop(self.queues.give_back(call)),
        }
        if forsaken {
            self.forsake(call);
        }
        self.queues.list(to);
    }

    /// Find the earliest instant at which something ends or may leave.
    fn look_ahead(&mut self) {
        let queues = &self.queues;
        let turns = queues.turns.iter();
        let turns = turns.filter_map(|(call, turn)| queues.next_of(call, turn));
        let kept = queues.kept.values().map(|kept| match kept.stage {
            Stage::Rests(until) => kept.until.min(until),
            Stage::InLine | Stage::Spent => kept.until,
        });
        let waiting = queues.lines.values().flat_map(|line| &line.waiting);
        let callers = waiting.filter_map(|(_, waiting)| match waiting {
            Waiting::Caller(expect) => Some(expect.until),
            Waiting::Kept(_) => None,
        });
        // One look once the last of them ended is enough to forget them all.
        let away = queues.away.values().map(|(_, until)| *until).max();
        self.queues.next = turns.chain(kept).chain(callers).chain(away).min();
    }

    /// Tell the caller of `call`, if this silo made it, that it was refused,
    /// and why.
    fn refuse(&mut self, call: &CallId<PeerOf<S>>, refusal: Refusal) {
        if call.origin.is_none()
            && let Some(pending) = self.pending.remove(&call.id)
        {
            let refused = Err(CallError::Refused(refusal));
            let _caller_gone = ChannelsOf::<S>::try_send(&pending.reply, refused);
        }
    }

    /// A call that did not leave yet, with its place in the `order`, waits for
    /// a turn of the queue of its grain, unless one is free that nobody waits
    /// for. It hears that it is in line, also if it `waited` already, for a
    /// place.
    pub(super) fn wait_in_line(
        &mut self,
        now: Duration,
        expect: Expect<S>,
        order: u64,
        waited: bool,
    ) {
        let queues = &self.queues;
        let line = queues.lines.get(&expect.to);
        if line.is_some_and(|line| line.waiting.is_empty() && line.out < queues.offers)
            && queues.turns.len() < queues.room
            && queues.rota.is_empty()
        {
            return self.let_leave(now, expect, order, waited);
        }
        if !Self::must_wait(&expect.grant, InLine) {
            return;
        }
        let to = expect.to.clone();
        self.queues.note(expect.until);
        self.queues.line_up(&to, order, Waiting::Caller(expect));
        self.serve(now, to);
    }

    /// The queue of `to` may want a turn, or there is room for one more: give
    /// out what is free.
    fn serve(&mut self, now: Duration, to: Callee<BufferOf<S>>) {
        if self.queues.lines.get(&to).is_some_and(Line::is_over) {
            self.queues.lines.remove(&to);
            self.queues.rota.retain(|other| *other != to);
        } else {
            self.queues.list(to);
        }
        self.share(now);
    }

    /// Give the queues in the rota one turn each, and so on, while there is
    /// room.
    fn share(&mut self, now: Duration) {
        while self.queues.turns.len() < self.queues.room
            && let Some(to) = self.queues.rota.pop_front()
        {
            let heard = self.offer_next(now, &to);
            let Some(line) = self.queues.lines.get_mut(&to) else {
                continue;
            };
            line.listed = !heard;
            if !heard {
                self.queues.rota.push_front(to);
                return;
            }
            if line.is_over() {
                self.queues.lines.remove(&to);
            } else {
                self.queues.list(to);
            }
        }
    }

    /// Give one turn of the queue of `to` to the first call in it that is
    /// still waited for; `false` when the ingress cannot hear of it now.
    fn offer_next(&mut self, now: Duration, to: &Callee<BufferOf<S>>) -> bool {
        let out = self.queues.turns.len();
        while self.queues.turns.len() == out
            && let Some((order, waiting)) = self.queues.next_in(to)
        {
            match waiting {
                Waiting::Caller(expect) => self.let_leave(now, expect, order, true),
                Waiting::Kept(call) => {
                    if !self.let_leave_again(now, call.clone(), true) {
                        self.queues.line_up(to, order, Waiting::Kept(call));
                        return false;
                    }
                }
            }
        }
        true
    }

    /// Give a turn to a call that did not leave yet, unless its caller stopped
    /// waiting.
    fn let_leave(&mut self, now: Duration, expect: Expect<S>, order: u64, waited: bool) {
        let (until, to) = (expect.until, expect.to.clone());
        if until <= now {
            return;
        }
        let ends = self.queues.leave(now, until);
        if let Some(call) = self.register(expect, order, Some(ends), waited) {
            let turn = Turn {
                to,
                order,
                ends,
                until,
                fate: Fate::Out,
            };
            self.queues.take_turn(call, turn);
        }
    }

    /// Have the ingress send the call `call` it keeps again, on a turn of the
    /// queue of its grain if it is `offered`, unless nobody waits for it any
    /// more; `false` when the ingress cannot hear of it now.
    fn let_leave_again(&mut self, now: Duration, call: CallId<PeerOf<S>>, offered: bool) -> bool {
        let Some(kept) = self.queues.kept.get(&call) else {
            return true;
        };
        let (to, order, until) = (kept.to.clone(), kept.order, kept.until);
        let ends = self.queues.leave(now, until);
        if call.origin.is_none() {
            let pending = self.pending.get(&call.id);
            if pending.is_none_or(|pending| ChannelsOf::<S>::room(&pending.reply).is_none()) {
                self.pending.remove(&call.id);
                self.queues.kept.remove(&call);
                self.queues.end(call, None);
                return true;
            }
        }
        let word = Allow::Leave {
            call: call.clone(),
            until: ends,
            offered,
        };
        if !self.queues.tell(word) {
            self.queues.stuck = true;
            return false;
        }
        if call.origin.is_none()
            && let Some(pending) = self.pending.get_mut(&call.id)
        {
            pending.waiting = false;
        }
        self.queues.kept.remove(&call);
        if offered {
            let turn = Turn {
                to,
                order,
                ends,
                until,
                fate: Fate::Out,
            };
            self.queues.take_turn(call, turn);
        } else if call.origin.is_some() && !self.queues.is_one_way(&call) {
            self.queues.away.insert(call, (order, until));
        }
        true
    }

    /// A call the ingress keeps rested as long as it had to: it leaves again,
    /// or waits in the queue of its grain, if there is one; `false` when the
    /// ingress cannot hear of it now.
    fn go_on(&mut self, now: Duration, call: CallId<PeerOf<S>>) -> bool {
        let Some(kept) = self.queues.kept.get_mut(&call) else {
            return true;
        };
        if !self.queues.lines.contains_key(&kept.to) {
            return self.let_leave_again(now, call, false);
        }
        kept.stage = Stage::InLine;
        let (to, order) = (kept.to.clone(), kept.order);
        self.queues.line_up(&to, order, Waiting::Kept(call));
        self.queues.list(to);
        true
    }

    /// The call `call` came back, and the ingress keeps it now.
    pub(super) fn take_back(&mut self, now: Duration, back: GivenBack<S>) {
        let GivenBack {
            call,
            to,
            mut until,
            rests,
            full,
            offered,
        } = back;
        self.returned = self.returned.wrapping_add(1);
        let refusal = if full { Refusal::Full } else { Refusal::Other };
        let one_way = self.queues.is_one_way(&call);
        let turn = self.queues.turns.get(&call);
        // Whoever made it went away, and may have told that it was lost.
        let lost = turn.is_some_and(|turn| match turn.fate {
            Fate::Out | Fate::Late => false,
            Fate::Abandoned | Fate::Lost => true,
            Fate::Over => one_way || turn.until > now,
        });
        // Without a turn of its own, it is a call of a later run of the silo
        // that made it, under an id its earlier run used.
        let another = !offered && turn.is_some();
        let known = turn.map(|turn| turn.order);
        // One whose silo is fenced may outlast its turn, until it expires.
        let ends = turn.filter(|_| one_way && full).map(|turn| turn.until);
        let away = self.queues.away.remove(&call).map(|(order, _)| order);
        let mut order = known.or(away);
        if offered {
            self.settle_turn(now, &call, false);
        }
        if lost || another {
            return self.queues.end(call, another.then_some(refusal));
        }
        if call.origin.is_none() {
            let Some(pending) = self.pending.get_mut(&call.id) else {
                return self.queues.end(call, None);
            };
            pending.waiting = true;
            until = until.min(pending.until);
            order = Some(pending.order);
        } else if one_way {
            order = Some(call.id);
            until = ends.map_or(until, |ends| until.min(ends));
        }
        if until <= now {
            self.refuse(&call, refusal);
            return self.queues.end(call, Some(refusal));
        }
        let order = order.unwrap_or_else(|| self.queues.place());
        let stage = match (full, offered) {
            (true, true) => Stage::Spent,
            (true, false) => Stage::InLine,
            (false, _) => Stage::Rests(rests),
        };
        let kept = Kept {
            to: to.clone(),
            until,
            order,
            stage,
        };
        self.queues.note(match stage {
            Stage::Rests(rests) => until.min(rests),
            Stage::InLine | Stage::Spent => until,
        });
        self.queues.kept.insert(call.clone(), kept);
        if stage == Stage::InLine {
            self.queues.line_up(&to, order, Waiting::Kept(call));
            self.serve(now, to);
        }
        self.catch_up(now);
    }

    /// The caller of `call`, which was offered, went away before its link
    /// answered: no drain waits for it, but its turn stays out until its leave
    /// ended, and takes room until its link settles it.
    pub(super) fn abandon(&mut self, call: &CallId<PeerOf<S>>) {
        let Some(turn) = self.queues.turns.get_mut(call) else {
            return;
        };
        turn.fate = match turn.fate {
            Fate::Out => Fate::Abandoned,
            Fate::Late => Fate::Over,
            settled @ (Fate::Abandoned | Fate::Over | Fate::Lost) => settled,
        };
        self.calm_turn(call);
    }

    /// The turn of `call` came back, or nobody will know how the call fared if
    /// it is `lost`: then its turn stays out until its leave ended, but no
    /// drain waits for it. Nothing else settles the turn after this.
    fn settle_turn(&mut self, now: Duration, call: &CallId<PeerOf<S>>, lost: bool) {
        let turn = self.queues.turns.get_mut(call);
        let out = |turn: &&mut Turn<S>| matches!(turn.fate, Fate::Out | Fate::Abandoned);
        if let Some(turn) = turn.filter(|turn| lost && out(turn)) {
            turn.fate = Fate::Lost;
        } else if let Some(to) = self.queues.give_back(call) {
            self.serve(now, to);
        }
        self.calm_turn(call);
    }

    /// The caller of call `id` waits for it no more: the ingress lets go of
    /// it, if it keeps it.
    pub(super) fn let_go(&mut self, id: u64) {
        let call = CallId { origin: None, id };
        if self.queues.kept.remove(&call).is_some() {
            self.queues.end(call, None);
        }
    }
}

#[cfg(test)]
mod carried;
#[cfg(test)]
mod model;
#[cfg(test)]
mod tests {
    use alloc::boxed::Box;
    use alloc::vec::Vec;
    use core::num::NonZeroUsize;
    use core::time::Duration;

    use teatro::CallError;
    use teatro::Refusal;
    use teatro::runtime::Fingerprint;
    use teatro::system::Allow;
    use teatro::system::CallId;
    use teatro::system::IngressApi;
    use teatro::system::IngressApiRequest;

    use super::Callee;
    use super::Departure;
    use super::Expect;
    use super::GivenBack;
    use super::Queues;
    use crate::binding::Capacity;
    use crate::binding::Channels as _;
    use crate::cluster::calls::Calls;
    use crate::cluster::calls::Landing;
    use crate::cluster::calls::Sort;
    use crate::cluster::calls::Toward;
    use crate::cluster::calls::tests::Probe;
    use crate::host::ChannelsOf;
    use crate::host::Inbox;
    use crate::host::ReplyReceiver;
    use crate::host::ReplySender;

    /// The silo of the calls grain.
    pub(super) const ME: u8 = 1;
    /// The silo where all grains live that one-way messages are for.
    pub(super) const PEER: u8 = 3;
    pub(super) const START: Duration = Duration::from_secs(1);
    pub(super) const LATER: Duration = Duration::from_secs(2);
    /// When some one-way messages are given up, before all others.
    pub(super) const SOON: Duration = Duration::from_secs(6);
    pub(super) const END: Duration = Duration::from_secs(10);

    /// A calls grain that offers one call to each full grain at a time, and
    /// what stands for the ingress.
    pub(super) struct Fixture {
        pub(super) calls: Calls<Probe>,
        pub(super) landing: Landing<Probe>,
        pub(super) words: Inbox<IngressApi<Vec<u8>, u8>, Probe>,
    }

    pub(super) fn grain(key: u8) -> Callee<Vec<u8>> {
        Callee {
            interface: Fingerprint::from(1),
            key: Vec::from([key]),
        }
    }

    /// A call that silo 2 made.
    pub(super) const fn sent_on(id: u64) -> CallId<u8> {
        CallId {
            origin: Some(2),
            id,
        }
    }

    /// A one-way message that this silo sent.
    pub(super) const fn sent(id: u64) -> CallId<u8> {
        CallId {
            origin: Some(ME),
            id,
        }
    }

    /// A call that this silo made.
    pub(super) const fn own(id: u64) -> CallId<u8> {
        CallId { origin: None, id }
    }

    impl Fixture {
        /// One whose channels have `room`.
        pub(super) fn new(room: Capacity) -> Self {
            let (landing, places, freed) = Landing::open(room);
            let (telling, words) = ChannelsOf::<Probe>::channel(room);
            let one = NonZeroUsize::MIN;
            let queues = Queues::new(ME, one, Duration::ZERO, telling, landing.turns(), freed);
            let calls = Calls::new(None, None, places, queues);
            Self {
                calls,
                landing,
                words,
            }
        }

        /// The grain `to` had no room for `call`, which was not offered.
        fn full(&mut self, call: CallId<u8>, to: u8) {
            self.back(call, to, true);
        }

        /// The silo of the grain `to` is fenced until [`LATER`], and gave
        /// `call` back, which was not offered.
        fn fenced(&mut self, call: CallId<u8>, to: u8) {
            self.back(call, to, false);
        }

        fn back(&mut self, call: CallId<u8>, to: u8, full: bool) {
            self.back_by(call, to, full, END);
        }

        /// One that is given up at `until`.
        fn back_by(&mut self, call: CallId<u8>, to: u8, full: bool, until: Duration) {
            self.calls.catch_up(START);
            let back = GivenBack {
                call,
                to: grain(to),
                until,
                rests: LATER,
                full,
                offered: false,
            };
            self.calls.take_back(START, back);
            self.calls.plan_ahead();
        }

        /// The call `call`, which was offered, arrived.
        fn arrived(&mut self, call: CallId<u8>, now: Duration) {
            assert!(self.landing.free(call, false));
            self.calls.catch_up(now);
            self.calls.plan_ahead();
        }

        /// The ids of the calls that leave as each that was offered arrives.
        fn all_leave(&mut self, now: Duration) -> Vec<u64> {
            let mut left = Vec::new();
            loop {
                let words = self.read_all(now);
                if words.is_empty() {
                    return left;
                }
                for word in words {
                    let Allow::Leave { call, offered, .. } = word else {
                        unreachable!("a call is given up: {word:?}");
                    };
                    left.push(call.id);
                    if offered {
                        self.arrived(call, now);
                    }
                }
            }
        }

        /// What the ingress reads next at `now`, which wakes the grain.
        pub(super) fn read(&mut self, now: Duration) -> Option<Allow<u8>> {
            let word = ChannelsOf::<Probe>::try_recv(&mut self.words);
            self.calls.catch_up(now);
            self.calls.plan_ahead();
            let IngressApiRequest::Allow(word) = word?.request else {
                return None;
            };
            Some(word)
        }

        /// Every word there is to read at `now` but those about its timer.
        fn read_all(&mut self, now: Duration) -> Vec<Allow<u8>> {
            let mut words = Vec::new();
            while let Some(word) = self.read(now) {
                if !matches!(word, Allow::Wake(_)) {
                    words.push(word);
                }
            }
            words
        }

        /// A one-way message of this silo to grain `to`, which lives on
        /// [`PEER`], asks at `now` to leave by `until`, with the `place` it got
        /// when it asked before, if it did, waiting for a turn if it `queues`:
        /// where that is granted.
        pub(super) fn send_at(
            &mut self,
            to: u8,
            queues: bool,
            place: Option<u64>,
            (now, until): (Duration, Duration),
        ) -> ReplyReceiver<Probe> {
            let (grant, granted) = ChannelsOf::<Probe>::channel(Capacity::from_const(3));
            let expect = Expect {
                to: grain(to),
                queues,
                place,
                sort: Sort::OneWay {
                    toward: Toward::Peer(PEER),
                },
                until,
                grant,
            };
            self.calls.expect(now, expect);
            granted
        }

        /// A one-way message to grain 1 that is given up at [`SOON`], and was
        /// offered.
        fn offered_one_way(&mut self) -> (CallId<u8>, ReplyReceiver<Probe>) {
            self.full(sent_on(1), 1);
            let mut granted = self.send_at(1, true, None, (START, SOON));
            self.arrived(sent_on(1), START);
            assert_eq!(self.read_all(START).len(), 1);
            let departure = departure(&mut granted).unwrap();
            assert_eq!(departure.turn, Some(SOON), "it has no turn");
            (sent(departure.id.unwrap()), granted)
        }

        /// A call to grain `to` of this silo that did not leave yet.
        fn ask(&mut self, to: u8) -> (ReplyReceiver<Probe>, ReplyReceiver<Probe>) {
            self.ask_at(to, None, (START, END))
        }

        /// One that is made at `now` and given up at `until`, with the `place`
        /// it got when it asked before, if it did: where its reply goes, and
        /// where its turn is granted.
        pub(super) fn ask_at(
            &mut self,
            to: u8,
            place: Option<u64>,
            (now, until): (Duration, Duration),
        ) -> (ReplyReceiver<Probe>, ReplyReceiver<Probe>) {
            let (reply, replies): (ReplySender<Probe>, _) =
                ChannelsOf::<Probe>::channel(Capacity::ONE);
            let (grant, granted) = ChannelsOf::<Probe>::channel(Capacity::from_const(3));
            let expect = Expect {
                to: grain(to),
                queues: true,
                place,
                sort: Sort::Call {
                    reply,
                    decode: |_, _| None,
                },
                until,
                grant,
            };
            self.calls.expect(now, expect);
            (replies, granted)
        }
    }

    /// Whether the call waiting on `granted` may leave, on a turn.
    fn leaves(granted: &mut ReplyReceiver<Probe>) -> bool {
        departure(granted).is_some_and(|departure| departure.turn.is_some())
    }

    /// How the call waiting on `granted` leaves, if it may.
    pub(super) fn departure(granted: &mut ReplyReceiver<Probe>) -> Option<Box<Departure<Vec<u8>>>> {
        core::iter::from_fn(|| ChannelsOf::<Probe>::try_recv(granted))
            .flatten()
            .find_map(|reply| reply.0.downcast().ok())
    }

    const fn leave(call: CallId<u8>) -> Allow<u8> {
        Allow::Leave {
            call,
            until: END,
            offered: true,
        }
    }

    /// Channels with room for one value leave one turn for all grains, which
    /// goes round between them.
    #[test]
    fn full_grains_that_share_one_turn_all_go_on() {
        let mut on = Fixture::new(Capacity::ONE);
        for id in 1..=3 {
            on.full(sent_on(id), u8::try_from(id).unwrap_or(0));
        }
        let mut left = Vec::new();
        for _ in 0..3 {
            let words = on.read_all(START);
            let [Allow::Leave { call, .. }] = words.as_slice() else {
                unreachable!("not one call has a turn: {words:?}");
            };
            assert!(on.landing.free(call.clone(), false));
            on.calls.catch_up(START);
            left.push(call.id);
        }
        left.sort_unstable();
        assert_eq!(left, [1, 2, 3]);
        assert_eq!(on.read_all(START), []);
        assert_eq!(
            (on.calls.queues.lines.len(), on.calls.queues.turns.len()),
            (0, 0)
        );
    }

    /// A grain whose queue never ends leaves the turn that all grains share to
    /// the others that wait for one.
    #[test]
    fn a_queue_that_refills_leaves_turns_to_other_grains() {
        let mut on = Fixture::new(Capacity::ONE);
        on.full(sent_on(1), 1);
        on.full(sent_on(2), 1);
        on.full(sent_on(100), 2);
        on.full(sent_on(200), 3);
        let mut left = Vec::new();
        for next in 3..8 {
            let words = on.read_all(START);
            let [Allow::Leave { call, .. }] = words.as_slice() else {
                unreachable!("not one call has a turn: {words:?}");
            };
            left.push(call.id);
            on.full(sent_on(next), 1);
            on.arrived(call.clone(), START);
        }
        assert_eq!(left, [1, 100, 200, 2, 3]);
    }

    /// Calls that come back wait behind those the grain heard of before them,
    /// and before all others, whichever came back first.
    #[test]
    fn calls_that_come_back_keep_their_first_order() {
        let mut on = Fixture::new(Capacity::Unbounded);
        let mut asked: Vec<_> = (0..4).map(|_| on.ask(1)).collect();
        on.full(own(3), 1);
        let (_replies, mut last) = on.ask(1);
        for id in [2, 0, 1] {
            on.full(own(id), 1);
        }
        assert_eq!(on.all_leave(START), [3, 0, 1, 2]);
        assert!(leaves(&mut last));
        asked.clear();
    }

    /// A call that its link refused, and that asks to leave again in its place,
    /// leaves before those that came after it.
    #[test]
    fn a_call_that_asks_again_keeps_its_place() {
        let mut on = Fixture::new(Capacity::Unbounded);
        on.full(sent_on(1), 1);
        let (_first, mut refused) = on.ask(1);
        let (_second, mut younger) = on.ask(1);
        let (_third, mut last) = on.ask(1);
        on.arrived(sent_on(1), START);
        let first = departure(&mut refused).unwrap();
        on.arrived(own(first.id.unwrap()), START);
        let second = departure(&mut younger).unwrap();
        let (_again, mut again) = on.ask_at(1, Some(first.place), (START, END));
        on.arrived(own(second.id.unwrap()), START);
        assert!(!leaves(&mut last), "it lost its place");
        assert!(leaves(&mut again));
    }

    /// Calls that a fence held back leave in their first order once it is
    /// over, and so do those that then find their grain full.
    #[test]
    fn calls_a_fence_held_back_leave_in_their_first_order() {
        let mut on = Fixture::new(Capacity::Unbounded);
        let asked: Vec<_> = (0..8).map(|_| on.ask(1)).collect();
        for id in 0..8 {
            on.fenced(own(id), 1);
        }
        for id in 20..28 {
            on.fenced(sent_on(id), 1);
        }
        assert_eq!(on.read_all(START), []);
        on.calls.catch_up(LATER);
        let order: Vec<_> = (0..8).chain(20..28).collect();
        assert_eq!(on.all_leave(LATER), order);
        for id in order.iter().rev() {
            on.full(if *id < 20 { own(*id) } else { sent_on(*id) }, 1);
        }
        let mut again = on.all_leave(LATER);
        assert_eq!(again.remove(0), 27, "the queue began with another call");
        assert_eq!(again, order.split_last().unwrap().1);
        drop(asked);
    }

    /// A drain waits for a call whose leave ended until its fate is known, but
    /// the next call has its turn from then on.
    #[test]
    fn drains_wait_for_offers_past_the_end_of_their_leave() {
        let mut on = Fixture::new(Capacity::Unbounded);
        on.calls.queues.margin = Duration::from_secs(2);
        let ends = END.saturating_sub(on.calls.queues.margin);
        on.full(sent_on(1), 1);
        let (_replies, mut next) = on.ask(1);
        on.calls.catch_up(ends);
        assert!(leaves(&mut next));
        let waits = |on: &Fixture, call| on.calls.queues.offered().any(|offered| *offered == call);
        assert!(waits(&on, sent_on(1)), "no drain waits for it");
        on.arrived(sent_on(1), ends);
        assert!(!waits(&on, sent_on(1)), "a drain waits for it still");
        assert_eq!(on.calls.queues.lines.get(&grain(1)).unwrap().out, 1);
    }

    /// A one-way message that came back full ends when it was to end, although
    /// the ingress names a later instant, and leaves no more.
    #[test]
    fn an_offered_one_way_message_that_comes_back_keeps_its_end() {
        let mut on = Fixture::new(Capacity::Unbounded);
        let (offer, _turn) = on.offered_one_way();
        let back = GivenBack {
            call: offer.clone(),
            to: grain(1),
            until: END,
            rests: START,
            full: true,
            offered: true,
        };
        on.calls.take_back(START, back);
        assert_eq!(on.read_all(START), []);
        on.calls.catch_up(SOON);
        let given_up = Allow::End {
            call: offer,
            expired: Some(Refusal::Full),
        };
        assert_eq!(on.read_all(SOON), [given_up]);
    }

    /// Drains know of a one-way message that was offered until its link settles
    /// it, however long after its end, but its grain and the ingress do not
    /// wait for that.
    #[test]
    fn a_silent_one_way_message_stays_known_to_drains() {
        let mut on = Fixture::new(Capacity::Unbounded);
        let (offer, _turn) = on.offered_one_way();
        for now in [SOON, END] {
            on.calls.catch_up(now);
            on.calls.plan_ahead();
            assert_eq!(on.calls.queues.offered().collect::<Vec<_>>(), [&offer]);
            assert_eq!(on.calls.queues.lines.len(), 0, "the grain has a queue");
            assert_eq!(on.calls.queues.next, None, "the ingress wakes the grain");
        }
        on.arrived(offer, END);
        assert_eq!(on.calls.queues.turns.len(), 0);
    }

    /// The ingress hears of every call given up, even while its channel has
    /// room for one word only.
    #[test]
    fn calls_given_up_at_once_are_all_told() {
        let mut on = Fixture::new(Capacity::ONE);
        for id in 1..=4 {
            on.full(sent_on(id), 1);
        }
        assert_eq!(on.read_all(START), [leave(sent_on(1))]);
        let ended = |word| {
            let Allow::End { call, expired } = word else {
                unreachable!("a call leaves although its time ran out: {word:?}");
            };
            (call.id, expired)
        };
        on.calls.catch_up(END);
        let mut told: Vec<_> = on.read_all(END).into_iter().map(ended).collect();
        told.sort_unstable_by_key(|(id, _)| *id);
        assert_eq!(told, [2, 3, 4].map(|id| (id, Some(Refusal::Full))));
    }

    /// The caller and the ingress hear the same reason, whether the grain
    /// looks at the calls awaited first or at those that came back.
    #[test]
    fn a_call_given_up_was_refused_for_what_kept_it_back_last() {
        type Keep = fn(&mut Fixture);
        fn offered_in_vain(on: &mut Fixture, full: bool) {
            on.full(own(0), 1);
            let back = GivenBack {
                call: own(0),
                to: grain(1),
                until: END,
                rests: LATER,
                full,
                offered: true,
            };
            on.calls.take_back(START, back);
        }
        let kept: [(&str, Keep, Refusal); 5] = [
            (
                "in line",
                |on| {
                    on.full(sent_on(1), 1);
                    on.full(own(0), 1);
                },
                Refusal::Full,
            ),
            (
                "offered in vain",
                |on| offered_in_vain(on, true),
                Refusal::Full,
            ),
            (
                "fenced, then in line",
                |on| {
                    on.full(sent_on(1), 1);
                    on.fenced(own(0), 1);
                    on.calls.catch_up(LATER);
                },
                Refusal::Full,
            ),
            ("fenced", |on| on.fenced(own(0), 1), Refusal::Other),
            (
                "full, then fenced",
                |on| offered_in_vain(on, false),
                Refusal::Other,
            ),
        ];
        let looks: [fn(&mut Calls<Probe>); 2] =
            [|calls| calls.expire(END), |calls| calls.catch_up(END)];
        for (what, keep, refusal) in kept {
            for look in looks {
                let mut on = Fixture::new(Capacity::Unbounded);
                let (mut replies, _granted) = on.ask(1);
                keep(&mut on);
                look(&mut on.calls);
                let heard = ChannelsOf::<Probe>::try_recv(&mut replies);
                let heard = heard.map(|reply| reply.map(drop));
                assert_eq!(heard, Some(Err(CallError::Refused(refusal))), "{what}");
                let mut told = on.read_all(END);
                told.retain(|word| matches!(word, Allow::End { .. }));
                let ended = Allow::End {
                    call: own(0),
                    expired: Some(refusal),
                };
                assert_eq!(told, [ended], "{what}");
            }
        }
    }

    /// A silo that started again counts its calls from 0 anew, so that one of
    /// them may have the id of a call that is still away.
    #[test]
    fn an_id_used_again_by_a_later_run_costs_only_the_later_call() {
        let mut on = Fixture::new(Capacity::Unbounded);
        on.full(sent_on(7), 1);
        assert_eq!(on.read_all(START), [leave(sent_on(7))]);
        on.full(sent_on(7), 1);
        let given_up = Allow::End {
            call: sent_on(7),
            expired: Some(Refusal::Full),
        };
        assert_eq!(on.read_all(START), [given_up]);
        assert_eq!(
            on.calls.queues.turns.len(),
            1,
            "the first one lost its turn"
        );
    }

    /// A caller that goes away before it hears of its turn leaves it to the
    /// next one.
    #[test]
    fn a_turn_nobody_hears_of_goes_to_the_next_call() {
        let mut on = Fixture::new(Capacity::Unbounded);
        on.full(sent_on(1), 1);
        let (_gone, granted) = on.ask(1);
        let (_replies, mut next) = on.ask(1);
        drop(granted);
        assert!(!leaves(&mut next));
        assert!(on.landing.free(sent_on(1), false));
        on.calls.catch_up(START);
        assert!(leaves(&mut next));
        assert_eq!(on.calls.pending.len(), 1);
        assert_eq!(on.calls.queues.turns.len(), 1);
    }

    /// The turn of a call nobody knows the fate of comes back once its leave
    /// ended, and no sooner.
    #[test]
    fn a_turn_of_unknown_fate_comes_back_at_the_end_of_its_leave() {
        let mut on = Fixture::new(Capacity::Unbounded);
        on.calls.queues.margin = Duration::from_secs(2);
        let ends = END.saturating_sub(on.calls.queues.margin);
        on.full(sent_on(1), 1);
        let (_replies, mut next) = on.ask(1);
        assert!(on.landing.free(sent_on(1), true));
        on.calls
            .catch_up(ends.saturating_sub(Duration::from_millis(1)));
        assert!(!leaves(&mut next));
        assert_eq!(on.calls.queues.offered().count(), 0, "a drain waits for it");
        on.calls.catch_up(ends);
        assert!(leaves(&mut next));
    }

    /// The channel of turns given back has room for a word of every turn,
    /// although nobody reads it and a call was given up whose link still has
    /// it: a word that found no room would cost that turn for good.
    #[test]
    fn the_word_of_every_turn_finds_room() {
        let mut on = Fixture::new(Capacity::from_const(2));
        on.back_by(sent_on(1), 1, true, SOON);
        on.full(sent_on(2), 2);
        assert_eq!(on.read_all(START).len(), 2);
        let mut waiting = [1, 2].map(|to| on.send_at(to, true, None, (START, END)));
        on.calls.catch_up(SOON);
        on.arrived(sent_on(2), SOON);
        let granted = waiting.iter_mut().filter_map(departure);
        let ids = granted.filter_map(|departure| departure.id);
        let mut away: Vec<_> = ids.map(sent).collect();
        let mut left = away.len();
        away.push(sent_on(1));
        while !away.is_empty() {
            for call in away.drain(..) {
                assert!(on.landing.free(call, false), "no room for a word");
            }
            on.calls.catch_up(SOON);
            let granted = waiting.iter_mut().filter_map(departure);
            away.extend(granted.filter_map(|departure| departure.id).map(sent));
            left += away.len();
        }
        assert_eq!((left, on.calls.queues.turns.len()), (2, 0));
    }
}

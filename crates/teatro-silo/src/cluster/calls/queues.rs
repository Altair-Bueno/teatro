//! The queues of the calls to grains on other silos that had no room, and the
//! calls that came back and wait to leave again.

use alloc::boxed::Box;
use alloc::collections::VecDeque;
use alloc::vec::Vec;
use core::hash::Hash;
use core::hash::Hasher;
use core::mem;
use core::num::NonZeroUsize;
use core::time::Duration;

use hashbrown::HashMap;
use teatro::CallError;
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
use crate::host::Reply;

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

/// What the calls grain answers a call that asked to leave, once it may.
pub(crate) struct Departure<B> {
    /// The call's correlation id; `None` when the silo awaits too many calls
    /// already, and this one must not leave.
    pub(crate) id: Option<u64>,
    /// The grain it is for, handed back.
    pub(crate) to: Callee<B>,
    /// When it stops waiting for room, if it holds a turn of its grain's
    /// queue, which it has to give back.
    pub(crate) turn: Option<Duration>,
    /// Whether it waited for that turn, so that its grain may live elsewhere
    /// by now.
    pub(crate) waited: bool,
}

/// The first answer to a call that has to wait for a turn.
pub(crate) struct Waits;

/// Turns given back: whose, and whether the call may still wait at its grain,
/// as nobody knows how it fared. Such a turn stays out until its leave ended.
pub(crate) type Freed<S> = (CallId<PeerOf<S>>, bool);

/// The queue of one grain.
struct Line<S: Silo> {
    waiting: VecDeque<Waiting<S>>,
    /// How many of its turns are out.
    out: usize,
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
    stage: Stage,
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

/// A turn that is out: a call that was offered, and did not come back.
struct Turn<S: Silo> {
    to: Callee<BufferOf<S>>,
    /// When its leave ends.
    ends: Duration,
    /// Whether nobody knows how the call fared.
    lost: bool,
}

/// Every queue, the calls that came back, and the turns that are out.
///
/// No more turns are out than each of the two channels they pass through has
/// room for: `words`, on which the ingress hears whose turn it is, and
/// `freed`, on which turns come back. What finds `words` full waits until the
/// ingress read it, which wakes the grain each time it does.
pub(crate) struct Queues<S: Silo> {
    lines: HashMap<Callee<BufferOf<S>>, Line<S>>,
    kept: HashMap<CallId<PeerOf<S>>, Kept<S>>,
    turns: HashMap<CallId<PeerOf<S>>, Turn<S>>,
    /// How many turns of one queue may be out.
    offers: usize,
    /// How long before a call is given up its leave ends, at most.
    margin: Duration,
    words: Mailbox<IngressApi<BufferOf<S>, PeerOf<S>>, S>,
    freed: Turns<S>,
    /// How many turns may be out, to all grains together.
    room: usize,
    /// Calls given up that the ingress still has to hear of, and whether
    /// their time ran out.
    ended: Vec<(CallId<PeerOf<S>>, bool)>,
    /// The earliest instant at which something here ends or may leave.
    next: Option<Duration>,
    /// The instant the ingress was asked to wake the grain at.
    asked: Option<Duration>,
    /// Whether something could not go on for want of room in a channel, or
    /// as every turn is out.
    stuck: bool,
}

impl<S: Silo> Queues<S> {
    /// No queue yet, each to have at most `offers` turns out. A leave ends
    /// `margin` before its call is given up. The ingress reads `words`, and
    /// turns given back on `freeing` arrive at `freed`.
    pub(crate) fn new(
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
            lines: HashMap::new(),
            kept: HashMap::new(),
            turns: HashMap::new(),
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

    /// The turns that are out of calls whose fate is still to come.
    pub(super) fn offered(&self) -> impl Iterator<Item = &CallId<PeerOf<S>>> {
        let offered = |(call, turn): (_, &Turn<S>)| (!turn.lost).then_some(call);
        self.turns.iter().filter_map(offered)
    }

    /// Tell the ingress; whether its channel had room.
    fn tell(&self, word: Allow<PeerOf<S>>) -> bool {
        let word = Envelope::internal((), word.into());
        ChannelsOf::<S>::try_send(&self.words, word).is_ok()
    }

    /// The call `call`, which the ingress keeps, is given up, as its time ran
    /// out if `expired`.
    fn end(&mut self, call: CallId<PeerOf<S>>, expired: bool) {
        let word = Allow::End {
            call: call.clone(),
            expired,
        };
        if !self.tell(word) {
            self.ended.push((call, expired));
            self.stuck = true;
        }
    }

    /// The time of call `id` of this silo ran out, which its caller heard.
    pub(super) fn expire(&mut self, id: u64) {
        let call = CallId { origin: None, id };
        if self.kept.remove(&call).is_some() {
            self.end(call, true);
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

    /// Put a call at the end of the queue of `to`.
    fn line_up(&mut self, to: &Callee<BufferOf<S>>, waiting: Waiting<S>) {
        if let Some(line) = self.lines.get_mut(to) {
            line.waiting.push_back(waiting);
            return;
        }
        let waiting = VecDeque::from([waiting]);
        self.lines.insert(to.clone(), Line { waiting, out: 0 });
    }

    /// The turn of `call` is over: whose queue it was of, if it was out.
    fn give_back(&mut self, call: &CallId<PeerOf<S>>) -> Option<Callee<BufferOf<S>>> {
        let to = self.turns.remove(call)?.to;
        if let Some(line) = self.lines.get_mut(&to) {
            line.out = line.out.saturating_sub(1);
        }
        Some(to)
    }

    /// The next call in the queue of `to`, while a turn is free for it.
    fn next_in(&mut self, to: &Callee<BufferOf<S>>) -> Option<Waiting<S>> {
        let line = self.lines.get_mut(to)?;
        if line.waiting.is_empty() || line.out >= self.offers {
            return None;
        }
        if self.turns.len() >= self.room {
            self.stuck = true;
            return None;
        }
        line.waiting.pop_front()
    }

    /// `call` has a turn of the queue of `to` until `ends`.
    fn take_turn(&mut self, call: CallId<PeerOf<S>>, to: Callee<BufferOf<S>>, ends: Duration) {
        if let Some(line) = self.lines.get_mut(&to) {
            line.out += 1;
        }
        let lost = false;
        self.turns.insert(call, Turn { to, ends, lost });
        self.note(ends);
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
        let queues = &mut self.queues;
        let over: Vec<_> = queues
            .turns
            .iter()
            .filter(|(_, turn)| turn.ends <= now)
            .map(|(call, _)| call.clone())
            .collect();
        let mut expired = Vec::new();
        let mut rested = Vec::new();
        for (call, kept) in &queues.kept {
            if kept.until <= now {
                expired.push(call.clone());
            } else if matches!(kept.stage, Stage::Rests(until) if until <= now) {
                rested.push(call.clone());
            }
        }
        for call in over {
            self.queues.give_back(&call);
            self.calm_turn(&call);
        }
        for call in expired {
            self.queues.kept.remove(&call);
            self.refuse(&call);
            self.queues.end(call, true);
        }
        for call in rested {
            self.go_on(now, call);
        }
        let queues = &mut self.queues;
        for line in queues.lines.values_mut() {
            line.waiting.retain(|waiting| match waiting {
                Waiting::Caller(expect) => expect.until > now,
                Waiting::Kept(call) => queues.kept.contains_key(call),
            });
        }
        let lines: Vec<_> = queues.lines.keys().cloned().collect();
        for to in lines {
            self.serve(now, &to);
        }
        self.look_ahead();
    }

    /// Find the earliest instant at which something ends or may leave.
    fn look_ahead(&mut self) {
        let queues = &self.queues;
        let turns = queues.turns.values().map(|turn| turn.ends);
        let kept = queues.kept.values().map(|kept| match kept.stage {
            Stage::Rests(until) => kept.until.min(until),
            Stage::InLine | Stage::Spent => kept.until,
        });
        let waiting = queues.lines.values().flat_map(|line| &line.waiting);
        let callers = waiting.filter_map(|waiting| match waiting {
            Waiting::Caller(expect) => Some(expect.until),
            Waiting::Kept(_) => None,
        });
        self.queues.next = turns.chain(kept).chain(callers).min();
    }

    /// Tell the caller of `call`, if this silo made it, that it was refused.
    fn refuse(&mut self, call: &CallId<PeerOf<S>>) {
        if call.origin.is_none()
            && let Some(pending) = self.pending.remove(&call.id)
        {
            let _caller_gone = ChannelsOf::<S>::try_send(&pending.reply, Err(CallError::Refused));
        }
    }

    /// A call that did not leave yet waits for a turn of the queue of its
    /// grain, unless one is free that nobody waits for.
    pub(super) fn wait_in_line(&mut self, now: Duration, expect: Expect<S>) {
        let line = self.queues.lines.get(&expect.to);
        if line.is_some_and(|line| line.waiting.is_empty() && line.out < self.queues.offers)
            && self.queues.turns.len() < self.queues.room
        {
            return self.let_leave(now, expect, false);
        }
        let _caller_gone = ChannelsOf::<S>::try_send(&expect.grant, Ok(Reply(Box::new(Waits))));
        let to = expect.to.clone();
        self.queues.note(expect.until);
        self.queues.line_up(&to, Waiting::Caller(expect));
        self.serve(now, &to);
    }

    /// Give the free turns of the queue of `to` to the calls first in line,
    /// and drop the queue once nothing waits in it and no turn is out.
    fn serve(&mut self, now: Duration, to: &Callee<BufferOf<S>>) {
        while let Some(waiting) = self.queues.next_in(to) {
            match waiting {
                Waiting::Caller(expect) => self.let_leave(now, expect, true),
                Waiting::Kept(call) => {
                    if !self.let_leave_again(now, call.clone(), true) {
                        if let Some(line) = self.queues.lines.get_mut(to) {
                            line.waiting.push_front(Waiting::Kept(call));
                        }
                        return;
                    }
                }
            }
        }
        let lines = &mut self.queues.lines;
        let done = |line: &Line<S>| line.waiting.is_empty() && line.out == 0;
        if lines.get(to).is_some_and(done) {
            lines.remove(to);
        }
    }

    /// Give a turn to a call that did not leave yet, unless its caller stopped
    /// waiting.
    fn let_leave(&mut self, now: Duration, expect: Expect<S>, waited: bool) {
        let (until, to) = (expect.until, expect.to.clone());
        if until <= now {
            return;
        }
        let ends = self.queues.leave(now, until);
        if let Some(id) = self.register(expect, Some(ends), waited) {
            self.queues.take_turn(CallId { origin: None, id }, to, ends);
        }
    }

    /// Have the ingress send the call `call` it keeps again, on a turn of the
    /// queue of its grain if it is `offered`, unless nobody waits for it any
    /// more; `false` when the ingress cannot hear of it now.
    fn let_leave_again(&mut self, now: Duration, call: CallId<PeerOf<S>>, offered: bool) -> bool {
        let Some(kept) = self.queues.kept.get(&call) else {
            return true;
        };
        let (to, until) = (kept.to.clone(), self.queues.leave(now, kept.until));
        let pending = call
            .origin
            .is_none()
            .then(|| self.pending.get_mut(&call.id));
        if let Some(pending) = pending {
            let waited_for =
                pending.filter(|pending| ChannelsOf::<S>::room(&pending.reply).is_some());
            let Some(pending) = waited_for else {
                self.pending.remove(&call.id);
                self.queues.kept.remove(&call);
                self.queues.end(call, false);
                return true;
            };
            pending.waiting = false;
        }
        let word = Allow::Leave {
            call: call.clone(),
            until,
            offered,
        };
        if !self.queues.tell(word) {
            if let Some(pending) = self
                .pending
                .get_mut(&call.id)
                .filter(|_| call.origin.is_none())
            {
                pending.waiting = true;
            }
            self.queues.stuck = true;
            return false;
        }
        self.queues.kept.remove(&call);
        if offered {
            self.queues.take_turn(call, to, until);
        }
        true
    }

    /// A call the ingress keeps rested as long as it had to: it leaves again,
    /// or waits in the queue of its grain, if there is one.
    fn go_on(&mut self, now: Duration, call: CallId<PeerOf<S>>) {
        let Some(kept) = self.queues.kept.get_mut(&call) else {
            return;
        };
        let to = kept.to.clone();
        if self.queues.lines.contains_key(&to) {
            kept.stage = Stage::InLine;
            self.queues.line_up(&to, Waiting::Kept(call));
        } else {
            let _tried_again_later = self.let_leave_again(now, call, false);
        }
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
        let turn = self.queues.turns.get(&call);
        let lost = turn.is_some_and(|turn| turn.lost);
        // Without a turn of its own, it is a call of a later run of the silo
        // that made it, under an id its earlier run used.
        let another = !offered && turn.is_some();
        if offered {
            self.settle_turn(now, &call, false);
        }
        if lost || another {
            return self.queues.end(call, another);
        }
        if call.origin.is_none() {
            let Some(pending) = self.pending.get_mut(&call.id) else {
                return self.queues.end(call, false);
            };
            pending.waiting = true;
            until = until.min(pending.until);
        }
        let stage = match (full, offered) {
            (true, true) => Stage::Spent,
            (true, false) => Stage::InLine,
            (false, _) => Stage::Rests(rests),
        };
        let kept = Kept {
            to: to.clone(),
            until,
            stage,
        };
        self.queues.note(match stage {
            Stage::Rests(rests) => until.min(rests),
            Stage::InLine | Stage::Spent => until,
        });
        self.queues.kept.insert(call.clone(), kept);
        if stage == Stage::InLine {
            self.queues.line_up(&to, Waiting::Kept(call));
            self.serve(now, &to);
        }
        self.catch_up(now);
    }

    /// The turn of `call` came back, or nobody knows how the call fared if it
    /// is `lost`: then its turn stays out until its leave ended, but no drain
    /// waits for it.
    fn settle_turn(&mut self, now: Duration, call: &CallId<PeerOf<S>>, lost: bool) {
        if lost {
            if let Some(turn) = self.queues.turns.get_mut(call) {
                turn.lost = true;
            }
        } else if let Some(to) = self.queues.give_back(call) {
            self.serve(now, &to);
        }
        self.calm_turn(call);
    }

    /// The caller of call `id` waits for it no more: the ingress lets go of
    /// it, if it keeps it.
    pub(super) fn let_go(&mut self, id: u64) {
        let call = CallId { origin: None, id };
        if self.queues.kept.remove(&call).is_some() {
            self.queues.end(call, false);
        }
    }
}

#[cfg(test)]
mod tests {
    use alloc::vec::Vec;
    use core::num::NonZeroUsize;
    use core::time::Duration;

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
    use crate::cluster::calls::tests::Probe;
    use crate::host::ChannelsOf;
    use crate::host::Inbox;
    use crate::host::ReplyReceiver;
    use crate::host::ReplySender;

    const START: Duration = Duration::from_secs(1);
    const END: Duration = Duration::from_secs(10);

    /// A calls grain that offers one call to each full grain at a time, and
    /// what stands for the ingress.
    struct Fixture {
        calls: Calls<Probe>,
        landing: Landing<Probe>,
        words: Inbox<IngressApi<Vec<u8>, u8>, Probe>,
    }

    fn grain(key: u8) -> Callee<Vec<u8>> {
        Callee {
            interface: Fingerprint::from(1),
            key: Vec::from([key]),
        }
    }

    /// A call that silo 2 made.
    const fn sent_on(id: u64) -> CallId<u8> {
        CallId {
            origin: Some(2),
            id,
        }
    }

    impl Fixture {
        /// One whose channels have `room`.
        fn new(room: Capacity) -> Self {
            let (landing, places, freed) = Landing::open(room);
            let (telling, words) = ChannelsOf::<Probe>::channel(room);
            let one = NonZeroUsize::MIN;
            let queues = Queues::new(one, Duration::ZERO, telling, landing.turns(), freed);
            let calls = Calls::new(None, None, places, queues);
            Self {
                calls,
                landing,
                words,
            }
        }

        /// The grain `to` had no room for `call`, which was not offered.
        fn full(&mut self, call: CallId<u8>, to: u8) {
            self.calls.catch_up(START);
            let back = GivenBack {
                call,
                to: grain(to),
                until: END,
                rests: START,
                full: true,
                offered: false,
            };
            self.calls.take_back(START, back);
            self.calls.plan_ahead();
        }

        /// What the ingress reads next at `now`, which wakes the grain.
        fn read(&mut self, now: Duration) -> Option<Allow<u8>> {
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

        /// A call to grain `to` of this silo that did not leave yet.
        fn ask(&mut self, to: u8) -> (ReplyReceiver<Probe>, ReplyReceiver<Probe>) {
            let (reply, replies): (ReplySender<Probe>, _) =
                ChannelsOf::<Probe>::channel(Capacity::ONE);
            let (grant, granted) = ChannelsOf::<Probe>::channel(Capacity::from_const(2));
            let expect = Expect {
                to: grain(to),
                queues: true,
                reply,
                decode: |_, _| None,
                until: END,
                grant,
            };
            self.calls.expect(START, expect);
            (replies, granted)
        }
    }

    /// Whether the call waiting on `granted` may leave, on a turn.
    fn leaves(granted: &mut ReplyReceiver<Probe>) -> bool {
        core::iter::from_fn(|| ChannelsOf::<Probe>::try_recv(granted))
            .flatten()
            .filter_map(|reply| reply.0.downcast::<Departure<Vec<u8>>>().ok())
            .any(|departure| departure.turn.is_some())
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
        told.sort_unstable();
        assert_eq!(told, [(2, true), (3, true), (4, true)]);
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
            expired: true,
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
}

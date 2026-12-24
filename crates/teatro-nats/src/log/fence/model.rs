//! Every order in which writes and answers may travel between two logs and
//! one stream, up to a bound, with a model of the stream that refuses what
//! nats-server refuses.
//!
//! Where the stream loses what it had, by a rollback or as it is created
//! anew, the writes on their way may arrive all the same: a server that was cut
//! off comes back with them and leads the stream. A log that opens the stream
//! afterwards cannot tell that it happened, and needs another identity from its
//! operator, so none is opened here then.

use alloc::collections::BTreeMap;
use alloc::collections::BTreeSet;
use std::collections::HashSet;

use rstest::rstest;
use teatro::ChannelId;
use teatro::system::Identity;

use super::Drawn;
use super::Fence;
use super::Found;
use super::Mark;
use super::Owner;
use super::Proposal;
use super::Refusal;
use super::Seen;

/// A message, told apart from every other one.
type Id = u8;

#[derive(Debug, Clone, Default, PartialEq, Eq, Hash)]
struct Stream {
    last: u64,
    mark: Option<(u64, Mark)>,
    entries: BTreeMap<u64, Id>,
}

impl Stream {
    const fn seen(&self) -> Seen {
        Seen {
            last: self.last,
            mark: self.mark,
        }
    }

    fn last_mark(&self) -> u64 {
        self.mark.map_or(0, |(at, _)| at)
    }

    /// Whether the append that `log` is in doubt about is where the log
    /// looks for it.
    fn has_append(&self, log: &Log, seen: Seen) -> bool {
        let at = log.fence.awaited(seen);
        let found = at.and_then(|at| self.entries.get(&at));
        found.is_some() && found == log.unknown.last()
    }

    /// Store what expects the stream as it is, or nothing.
    fn write(&mut self, what: &What) -> Option<u64> {
        match what {
            What::Append {
                expected,
                mark,
                ids,
            } => {
                if (*expected, *mark) != (self.last, self.last_mark()) {
                    return None;
                }
                for &id in ids {
                    self.last += 1;
                    self.entries.insert(self.last, id);
                }
            }
            What::Mark(proposal) => {
                if (proposal.last, proposal.last_mark()) != (self.last, self.last_mark()) {
                    return None;
                }
                self.last += 1;
                self.mark = Some((self.last, proposal.mark));
            }
        }
        Some(self.last)
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Hash)]
enum What {
    Append {
        expected: u64,
        mark: u64,
        ids: Vec<Id>,
    },
    Mark(Proposal),
}

/// A log and the channel that uses it.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
struct Log {
    fence: Fence,
    index: Option<BTreeMap<u64, Id>>,
    /// The write whose answer the turn waits for.
    waits: Option<What>,
    /// The identity and the newest position the channel was told last.
    identity: Option<(ChannelId, Option<u64>)>,
    /// The append the channel does not know the outcome of.
    unknown: Vec<Id>,
    /// Whether another log stored a mark after the last one of this log.
    outranked: bool,
}

#[derive(Debug, Clone, PartialEq, Eq, Hash)]
struct World {
    stream: Stream,
    /// How the stream was before, which a server that is behind may answer.
    before: Vec<Stream>,
    /// What was sent and may still arrive.
    sent: Vec<What>,
    logs: Vec<Log>,
    /// What a channel was told was not stored.
    refused: BTreeSet<Id>,
    /// What was deleted, and comes back if the stream loses that.
    forgotten: BTreeSet<Id>,
    /// The message each position was given to, under each identity, and by
    /// which owner.
    given: BTreeMap<([u8; 16], u64), (Id, u64)>,
    draws: u8,
    ids: Id,
    /// How many more of each step there may be.
    appends: u8,
    opens: u8,
    marks: u8,
    faults: u8,
    losses: u8,
    /// Whether the stream ever lost something.
    lost: bool,
}

impl World {
    fn new(appends: u8, opens: u8, marks: u8, faults: u8, losses: u8) -> Self {
        Self {
            stream: Stream::default(),
            before: Vec::new(),
            sent: Vec::new(),
            logs: Vec::new(),
            refused: BTreeSet::new(),
            forgotten: BTreeSet::new(),
            given: BTreeMap::new(),
            draws: 0,
            ids: 0,
            appends,
            opens,
            marks,
            faults,
            losses,
            lost: false,
        }
    }

    fn drawn(&mut self) -> Drawn {
        self.draws += 1;
        Drawn {
            channel: ChannelId::from_bytes([self.draws; 16]),
            owner: Owner(self.draws.into()),
        }
    }

    fn change(&mut self, what: &What) -> Option<u64> {
        let before = self.stream.clone();
        let stored = self.stream.write(what);
        if stored.is_some() {
            self.before.push(before);
            match what {
                What::Append { ids, .. } => {
                    let late = ids.iter().find(|id| self.refused.contains(id));
                    // Where the stream lost the mark that kept it out, nothing
                    // stops a late append.
                    assert!(self.lost || late.is_none(), "stored after all: {self:#?}");
                }
                What::Mark(proposal) => {
                    for log in self.logs.iter_mut().filter(|log| log.fence.mark > 0) {
                        log.outranked = log.fence.owner != proposal.mark.owner;
                    }
                }
            }
        }
        stored
    }

    /// The log `n` gave the position `at` to a message. Two logs that share a
    /// stream may give out one twice if it loses entries as well.
    fn give(&mut self, n: usize, channel: ChannelId, at: u64, id: Id) {
        let Owner(owner) = self.logs[n].fence.owner;
        let other = self.given.insert((channel.to_bytes(), at), (id, owner));
        let same = other.is_none_or(|(other, by)| other == id || self.lost && by != owner);
        assert!(same, "{at}: {self:#?}");
    }

    /// The answer to what the log `n` waits for.
    fn answer(&mut self, n: usize, at: Option<u64>) {
        let stream = self.stream.clone();
        let log = &mut self.logs[n];
        let waited = log.waits.take().unwrap();
        let Some(at) = at else { return };
        match waited {
            What::Append { ids, .. } => {
                let first = log.fence.appended(at).unwrap();
                log.unknown.clear();
                let index = log.index.as_mut().unwrap();
                index.extend((first..).zip(ids.iter().copied()));
                let (channel, newest) = log.identity.as_mut().unwrap();
                *newest = Some(at);
                let channel = *channel;
                for (at, id) in (first..).zip(ids) {
                    self.give(n, channel, at, id);
                }
                // The log goes on as before, so nothing may have changed. The
                // mark may be another log's only if that one got the sequence
                // of the own one after a loss.
                let owner = self.stream.mark.map(|(_, mark)| mark.owner);
                if owner.is_none_or(|owner| owner == self.logs[n].fence.owner) {
                    self.check_index(n);
                }
            }
            What::Mark(proposal) => match log.fence.settled(&proposal, at).unwrap() {
                Found::Known => {}
                Found::Appended(first) => {
                    let unknown = log.unknown.iter().copied();
                    if let Some(index) = &mut log.index {
                        index.extend((first..).zip(unknown));
                    }
                }
                Found::Other => log.index = Some(stream.entries),
            },
        }
        self.tell(n);
    }

    /// What the channel makes of the identity, and of the entries it reads.
    fn tell(&mut self, n: usize) {
        let log = &mut self.logs[n];
        if log.fence.in_doubt() {
            return;
        }
        let Identity { channel, newest } = log.fence.tell();
        let before = log.identity.replace((channel, newest));
        let unknown = core::mem::take(&mut log.unknown);
        let index = log.index.clone().unwrap();
        // Under another identity, the senders hear that it may be lost.
        if let Some((told, before)) = before
            && told == channel
        {
            if newest > before {
                let count = u64::try_from(unknown.len()).unwrap();
                let first = newest.unwrap() + 1 - count;
                for (at, id) in (first..).zip(unknown) {
                    self.give(n, channel, at, id);
                }
            } else {
                self.refused.extend(unknown);
            }
        }
        for (at, id) in index {
            self.give(n, channel, at, id);
        }
    }

    /// Whether what the log `n` holds is what the stream holds, where it says
    /// so.
    fn check(&self, n: usize) {
        let log = &self.logs[n];
        let owner = self.stream.mark.map(|(_, mark)| mark.owner);
        let writes = owner == Some(log.fence.owner) && !log.fence.in_doubt();
        // A loss shows with the next write.
        let ends = (self.stream.last, self.stream.last_mark());
        if writes && (!self.lost || ends == (log.fence.last, log.fence.mark)) {
            self.check_index(n);
        }
    }

    /// The log `n` holds what the stream holds, but for what was forgotten: a
    /// loss brings that back, and another log may forget an entry as well.
    fn check_index(&self, n: usize) {
        let known = |entries: &BTreeMap<u64, Id>| -> Vec<_> {
            let exact = !self.lost && self.logs.len() == 1;
            let left = entries.iter().map(|(&at, &id)| (at, id));
            left.filter(|(_, id)| exact || !self.forgotten.contains(id))
                .collect()
        };
        let index = self.logs[n].index.as_ref().map(known);
        assert_eq!(index, Some(known(&self.stream.entries)), "{self:#?}");
    }

    /// Settling ends every doubt once nothing goes wrong, unless another log
    /// was opened since.
    fn check_settles(&self, n: usize) {
        if self.logs[n].fence.taken_over {
            assert!(self.logs[n].outranked, "nobody took over: {self:#?}");
            return;
        }
        let mut world = self.clone();
        world.sent.clear();
        world.logs[n].waits = None;
        let owner = world.logs[n].fence.owner;
        let opening = world.logs[n].fence.mark == 0;
        let marked = world.stream.mark.map(|(_, mark)| mark.owner);
        world.logs[n].fence.doubt();
        let drawn = world.drawn();
        let seen = world.stream.seen();
        let appended = world.stream.has_append(&world.logs[n], seen);
        match world.logs[n].fence.propose(seen, appended, drawn) {
            Ok(proposal) => {
                let what = What::Mark(proposal);
                world.logs[n].waits = Some(what.clone());
                let at = world.change(&what);
                assert!(at.is_some(), "{self:#?}");
                world.answer(n, at);
                world.check(n);
            }
            Err(refusal) => {
                assert!(!opening && marked != Some(owner), "{refusal:?} {self:#?}");
                assert!(self.logs[n].outranked, "{refusal:?} {self:#?}");
            }
        }
    }

    /// Every world one step from here.
    fn next(&self) -> Vec<Self> {
        let mut worlds = Vec::new();
        let mut step = |change: &dyn Fn(&mut Self)| {
            let mut world = self.clone();
            change(&mut world);
            worlds.push(world);
        };
        if self.opens > 0 && !self.lost {
            step(&|world| {
                world.opens -= 1;
                let drawn = world.drawn();
                world.logs.push(Log {
                    fence: Fence::new(drawn),
                    index: None,
                    waits: None,
                    identity: None,
                    unknown: Vec::new(),
                    outranked: false,
                });
            });
        }
        for (n, log) in self.logs.iter().enumerate() {
            if log.waits.is_some() {
                if self.faults > 0 {
                    // The answer is lost, or the turn dropped.
                    step(&|world| {
                        world.faults -= 1;
                        world.logs[n].waits = None;
                    });
                }
                continue;
            }
            if !log.fence.in_doubt() {
                for count in (1..=2).filter(|_| self.appends > 0) {
                    step(&|world| world.append(n, count));
                }
                if let Some((&at, _)) = log.index.iter().flatten().next_back()
                    && self.appends > 0
                {
                    step(&|world| world.forget(n, at));
                }
            }
            if self.marks > 0 && (log.fence.in_doubt() || self.losses > 0 || self.lost) {
                step(&|world| world.settle(n, world.stream.seen()));
                if self.faults > 0 {
                    for before in &self.before {
                        // Two requests, to servers that may differ.
                        for seen in [
                            before.seen(),
                            Seen {
                                last: before.last,
                                ..self.stream.seen()
                            },
                            Seen {
                                mark: before.mark,
                                ..self.stream.seen()
                            },
                        ] {
                            step(&|world| {
                                world.faults -= 1;
                                world.settle(n, seen);
                            });
                        }
                    }
                }
            }
        }
        for at in 0..self.sent.len() {
            step(&|world| {
                let what = world.sent.remove(at);
                let stored = world.change(&what);
                let waits = |log: &Log| log.waits.as_ref() == Some(&what);
                if let Some(n) = world.logs.iter().position(waits) {
                    world.answer(n, stored);
                }
            });
            if self.faults > 0 {
                // It arrives, but its answer does not.
                step(&|world| {
                    world.faults -= 1;
                    let what = world.sent.remove(at);
                    world.change(&what);
                    for log in &mut world.logs {
                        log.waits.take_if(|waited| *waited == what);
                    }
                });
            }
        }
        if self.losses > 0 {
            for (at, before) in self.before.iter().enumerate() {
                step(&|world| {
                    world.lose(before.clone());
                    world.before.truncate(at);
                });
            }
            step(&|world| world.lose(Stream::default()));
            step(&|world| {
                // A purge, which stops no write on its way.
                world.losses -= 1;
                world.lost = true;
                world.stream.entries.clear();
                world.stream.mark = None;
            });
        }
        worlds
    }

    fn append(&mut self, n: usize, count: u8) {
        self.appends -= 1;
        let ids: Vec<_> = (self.ids..).take(count.into()).collect();
        self.ids += count;
        let log = &mut self.logs[n];
        let (expected, mark) = (log.fence.last(), log.fence.mark());
        log.fence.append(count.into());
        log.unknown.clone_from(&ids);
        let what = What::Append {
            expected,
            mark,
            ids,
        };
        log.waits = Some(what.clone());
        self.sent.push(what);
    }

    /// Forget the entry at `at`, which another log may have done before.
    fn forget(&mut self, n: usize, at: u64) {
        self.appends -= 1;
        self.before.push(self.stream.clone());
        self.forgotten.extend(self.stream.entries.remove(&at));
        self.logs[n].index.as_mut().unwrap().remove(&at);
    }

    fn settle(&mut self, n: usize, seen: Seen) {
        self.marks -= 1;
        let drawn = self.drawn();
        let log = &mut self.logs[n];
        log.fence.doubt();
        let appended = self.stream.has_append(log, seen);
        if let Ok(proposal) = log.fence.propose(seen, appended, drawn) {
            let what = What::Mark(proposal);
            log.waits = Some(what.clone());
            self.sent.push(what);
        }
    }

    fn lose(&mut self, stream: Stream) {
        self.losses -= 1;
        self.lost = true;
        self.stream = stream;
        self.logs.retain(|log| log.fence.mark > 0);
        for log in &mut self.logs {
            log.waits = None;
        }
    }
}

/// Walk every world that can be reached from `first`, and count them.
fn explored(first: World) -> usize {
    let mut found = HashSet::from([first.clone()]);
    let mut left = vec![first];
    while let Some(world) = left.pop() {
        for n in 0..world.logs.len() {
            world.check(n);
            world.check_settles(n);
        }
        for next in world.next() {
            if found.insert(next.clone()) {
                left.push(next);
            }
        }
    }
    found.len()
}

#[test]
fn one_log_settles_every_doubt() {
    let worlds = explored(World::new(2, 1, 4, 3, 0));
    assert!(worlds > 1_000, "{worlds}");
}

#[test]
fn one_log_notices_that_its_stream_lost_something() {
    let worlds = explored(World::new(2, 1, 3, 1, 1));
    assert!(worlds > 1_000, "{worlds}");
}

#[test]
fn of_two_logs_the_one_opened_last_writes() {
    let worlds = explored(World::new(2, 2, 3, 2, 0));
    assert!(worlds > 1_000, "{worlds}");
}

#[test]
fn two_logs_and_a_loss_do_not_mix_up_messages() {
    let worlds = explored(World::new(2, 2, 3, 1, 1));
    assert!(worlds > 1_000, "{worlds}");
}

fn drawn(n: u8) -> Drawn {
    Drawn {
        channel: ChannelId::from_bytes([n; 16]),
        owner: Owner(n.into()),
    }
}

/// A late append of the same size, sent before the stream lost entries, may
/// get the positions that the append in doubt was to have.
#[test]
fn an_append_in_doubt_is_not_taken_for_another_one() {
    let mut fence = Fence::new(drawn(1));
    let first = fence.propose(Stream::default().seen(), false, drawn(2));
    let first = first.unwrap();
    fence.settled(&first, 1).unwrap();
    let told = fence.tell();
    fence.append(2);
    let seen = Seen {
        last: 3,
        mark: Some((1, first.mark)),
    };
    assert_eq!(fence.awaited(seen), Some(3));
    let second = fence.propose(seen, false, drawn(3)).unwrap();
    assert_eq!(fence.settled(&second, 4), Some(Found::Other));
    assert_ne!(fence.tell().channel, told.channel);
}

/// A log that was opened on `stream`, with its mark stored last there.
fn opened(stream: &mut Stream, n: u8) -> Fence {
    let mut fence = Fence::new(drawn(n));
    let first = fence.propose(stream.seen(), false, drawn(n)).unwrap();
    let at = stream.write(&What::Mark(first)).unwrap();
    fence.settled(&first, at).unwrap();
    fence.tell();
    fence
}

/// Two servers lose the mark at 4 and the entry at 5, and one that was cut off
/// before comes back with an append that had been refused, at 4 and 5.
#[rstest]
#[case::its_own_older_one(true)]
#[case::none(false)]
fn a_log_whose_mark_is_gone_gets_another_identity(#[case] older: bool) {
    let mut stream = Stream::default();
    let mut fence = opened(&mut stream, 1);
    let old = stream.mark.filter(|_| older);
    stream.last = 3;
    fence.doubt();
    let second = fence.propose(stream.seen(), false, drawn(2)).unwrap();
    assert_eq!(fence.settled(&second, 4), Some(Found::Other));
    let told = fence.tell();
    fence.append(1);
    assert_eq!(fence.appended(5), Some(5));

    fence.doubt();
    let seen = Seen { last: 5, mark: old };
    let third = fence.propose(seen, false, drawn(3)).unwrap();
    assert_eq!(fence.settled(&third, 6), Some(Found::Other));
    assert_ne!(fence.tell().channel, told.channel);
}

/// The mark that a log replaced is no sign of a takeover. If a server is only
/// behind, the stream refuses what is proposed over it.
#[test]
fn the_mark_a_log_replaced_does_not_oust_it() {
    let mut stream = Stream::default();
    opened(&mut stream, 1);
    let before = stream.seen();
    let mut fence = opened(&mut stream, 2);
    fence.doubt();
    let behind = fence.propose(before, false, drawn(3)).unwrap();
    assert_eq!(stream.write(&What::Mark(behind)), None);
    let next = fence.propose(stream.seen(), false, drawn(4)).unwrap();
    let at = stream.write(&What::Mark(next)).unwrap();
    assert_eq!(fence.settled(&next, at), Some(Found::Known));
}

/// The stream lost the mark of a log before another one was opened on it and
/// wrote more than there had been. Or a server is so far behind.
#[test]
fn an_older_mark_of_a_third_log_ousts_one_that_gives_up() {
    let mut stream = Stream::default();
    opened(&mut stream, 1);
    let before = stream.seen();
    opened(&mut stream, 2);
    let mut fence = opened(&mut stream, 3);
    fence.doubt();
    let seen = Seen { last: 9, ..before };
    let refused = fence.propose(seen, false, drawn(4));
    assert_eq!(refused, Err(Refusal::Stale));
    let mut patient = fence.clone();
    assert!(patient.propose(stream.seen(), false, drawn(5)).is_ok());
    fence.give_up();
    let refused = fence.propose(stream.seen(), false, drawn(5));
    assert_eq!(refused, Err(Refusal::TakenOver));
}

/// The channel would take positions of a new identity for those of the old
/// one.
#[test]
fn a_new_identity_has_to_be_told() {
    let mut fence = Fence::new(drawn(1));
    let empty = Stream::default().seen();
    let first = fence.propose(empty, false, drawn(2)).unwrap();
    assert_eq!(fence.settled(&first, 1), Some(Found::Other));
    assert!(fence.is_told());
    fence.doubt();
    let second = fence.propose(empty, false, drawn(3)).unwrap();
    assert_eq!(fence.settled(&second, 1), Some(Found::Other));
    assert!(!fence.is_told());
    assert_eq!(fence.tell().channel, drawn(3).channel);
    assert!(fence.is_told());
}

#[test]
fn a_log_that_was_taken_over_never_writes_again() {
    let mut world = World::new(0, 0, 0, 0, 0);
    let drawn = world.drawn();
    let mut fence = Fence::new(drawn);
    let first = fence.propose(world.stream.seen(), false, drawn).unwrap();
    let at = world.change(&What::Mark(first)).unwrap();
    fence.settled(&first, at).unwrap();
    let other = world.drawn();
    let mut second = Fence::new(other);
    let taking = second.propose(world.stream.seen(), false, other).unwrap();
    let at = world.change(&What::Mark(taking)).unwrap();
    second.settled(&taking, at).unwrap();
    assert_eq!(second.tell().channel, drawn.channel);

    fence.doubt();
    let refused = Err(Refusal::TakenOver);
    assert_eq!(fence.propose(world.stream.seen(), false, drawn), refused);
    assert_eq!(
        fence.propose(Stream::default().seen(), false, drawn),
        refused
    );
}

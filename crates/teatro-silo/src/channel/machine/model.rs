//! The channel's machine against a log, grains and a network simulated here,
//! in every order of a few events and in random orders of many. What must hold
//! is checked after each event, and that everything gets done once nothing
//! fails any more.

extern crate std;

use alloc::collections::BTreeMap;
use alloc::collections::BTreeSet;
use alloc::vec;
use alloc::vec::Vec;
use core::mem;
use core::num::NonZeroUsize;
use core::ops::RangeInclusive;
use core::time::Duration;
use std::panic::AssertUnwindSafe;
use std::panic::catch_unwind;

use hashbrown::HashMap;
use rstest::rstest;
use teatro::ChannelId;
use teatro::runtime::Fingerprint;
use teatro::system::Attempt;
use teatro::system::Held;
use teatro::system::Identity;
use teatro::system::Line;
use teatro::system::LinePage;
use teatro::system::Lines;
use teatro::system::Logged;
use teatro::system::Loss;
use teatro::system::Progress;
use teatro::system::Read;
use teatro::system::Unrunnable;
use teatro::system::Unsettled;
use teatro::system::Waiting;

use super::Deletion;
use super::Machine;
use super::Step;
use super::Ticket;
use crate::binding::Capacity;
use crate::config::ReplayConfig;
use crate::seed::Domain;
use crate::seed::Draws;
use crate::seed::Seed;

/// How many messages wait for one grain, and for all.
const LINE: usize = 3;
const ROOM: usize = 4;
/// The time since the Unix epoch as the clock of the silo starts.
const EPOCH: Duration = Duration::from_secs(1_000_000);
const SECOND: Duration = Duration::from_secs(1);

/// Whether a message deleted before it ran may do so after a crash although its
/// loss was told as `Refused`: the crash can come before the log forgot it.
/// This breaks a promise, so it is to be `false` once that is decided.
const DELETED_MAY_RUN: bool = true;

fn line(grain: usize) -> Line {
    Line {
        interface: Fingerprint::from(8_u64),
        key: vec![u8::try_from(grain).unwrap()],
    }
}

/// Where the choices of a run come from.
#[derive(Debug)]
enum Choices {
    Random(Draws),
    /// Those of an earlier run up to where this one is to differ, and then the
    /// first of each, with how many there were.
    Script {
        taken: Vec<(usize, usize)>,
        at: usize,
    },
}

impl Choices {
    fn pick(&mut self, of: usize) -> usize {
        match self {
            Self::Random(draws) => {
                let drawn = draws.draw() % u64::try_from(of).unwrap();
                usize::try_from(drawn).unwrap()
            }
            Self::Script { taken, at } => {
                if *at == taken.len() {
                    taken.push((0, of));
                }
                *at += 1;
                taken[*at - 1].0
            }
        }
    }
}

/// How often each thing may still happen.
#[derive(Debug, Clone, Copy, Default)]
struct Budget {
    sends: usize,
    /// Messages whose sender waits for a second only, that have a time to live
    /// of one, or that their grain cannot decode.
    hasty: usize,
    timed: usize,
    stuck: usize,
    /// Answers that do not come in time.
    losses: usize,
    /// Answers that come after that, or twice.
    late: usize,
    /// What the log or the store of a grain refuses.
    failures: usize,
    deletes: usize,
    crashes: usize,
    /// Logs replaced by an empty one, while they are asked to store something:
    /// the channel asks which log it has at no other time.
    replaced: usize,
    watches: usize,
    /// How often time goes by.
    times: usize,
}

/// A message, as whoever checks the channel knows it.
#[derive(Debug, Default)]
struct Sent {
    /// Which life of the silo it was sent in, and until when its sender waits.
    life: usize,
    until: Duration,
    /// Its grain cannot decode it.
    stuck: bool,
    answer: Option<Result<(), Loss>>,
    /// The loss that the silo heard of.
    lost: Option<Loss>,
    /// The life in which it last did: a crash may come before the log forgets.
    told: usize,
    /// The last life in which the silo heard that it is held.
    held: Option<usize>,
    /// Whether a turn ran it, and whether that was saved.
    ran: bool,
    saved: bool,
    /// Its log was replaced.
    gone: bool,
}

impl Sent {
    const fn is_over(&self) -> bool {
        self.saved || self.lost.is_some() || self.gone
    }
}

#[derive(Debug)]
struct Log {
    channel: ChannelId,
    entries: BTreeMap<u64, Unsettled>,
    next: u64,
}

impl Log {
    const fn new(number: u8) -> Self {
        Self {
            channel: ChannelId::from_bytes([number; 16]),
            entries: BTreeMap::new(),
            next: 0,
        }
    }

    fn of(&self, line: &Line, from: u64) -> impl Iterator<Item = (u64, &Unsettled)> {
        let entries = self.entries.range(from..);
        let entries = entries.filter(move |(_, entry)| entry.line == *line);
        entries.map(|(&position, entry)| (position, entry))
    }

    /// The first line after `after`.
    fn page(&self, after: Option<&Line>) -> LinePage {
        let mut lines: Vec<_> = self.entries.values().map(|entry| &entry.line).collect();
        lines.retain(|line| after.is_none_or(|after| line.key > after.key));
        lines.sort_by(|a, b| a.key.cmp(&b.key));
        lines.dedup();
        let first = lines.first().map(|&line| Waiting {
            line: line.clone(),
            entries: self.of(line, 0).count(),
            first: self.of(line, 0).next().unwrap().0,
        });
        LinePage {
            next: first.as_ref().map(|waiting| waiting.line.clone()),
            lines: first.into_iter().collect(),
        }
    }
}

/// What the channel asked for.
#[derive(Debug)]
enum Request {
    Identify(u64),
    List(u64, Lines),
    Append(u64, Vec<Unsettled>),
    Read(Ticket, Read),
    Forget(Ticket, RangeInclusive<u64>),
    Attempt(Ticket, Attempt<Vec<u8>>),
    Find(Option<Deletion<(u8, u64)>>),
}

#[derive(Debug, Clone)]
enum Reply {
    Identity(Identity),
    Page(LinePage),
    First(Option<u64>),
    Logged(Vec<Logged>),
    Forgotten,
    Progress(Progress),
}

/// A request that may still have an effect, or whose answer is still to come.
#[derive(Debug)]
struct Pending {
    request: Request,
    /// Whether it can still have an effect.
    open: bool,
    reply: Option<Reply>,
    /// Whether the channel heard of it, if only that there was no answer.
    told: bool,
}

#[derive(Debug, Clone, Copy)]
enum Event {
    /// A message for this grain.
    Send(usize),
    /// The log or the grain does what it was asked for.
    Do(usize),
    /// The answer arrives.
    Tell(usize),
    /// No answer came in time, though what was asked for may be done later.
    Lose(usize),
    /// The request got lost on its way: nothing ever comes of it.
    Vanish(usize),
    /// Time goes by until something is due.
    Time,
    Delete,
    Crash,
    Replace,
    Watch,
}

struct World {
    /// What to print when a check fails.
    happened: Vec<Event>,
    choices: Choices,
    left: Budget,
    now: Duration,
    life: usize,
    logs: u8,
    log: Log,
    machine: Machine<usize, (u8, u64)>,
    sent: Vec<Sent>,
    /// The last position that each grain settled, for each log.
    settled: [HashMap<ChannelId, u64>; 2],
    pending: Vec<Pending>,
    /// The messages each watch waits for, and how often it heard of one.
    watches: BTreeMap<u64, (Vec<usize>, usize)>,
    watched: u64,
    /// What the log was asked to store last.
    storing: Vec<usize>,
    /// The positions that somebody wants deleted, with their log.
    deleting: BTreeSet<(u8, u64)>,
    /// The grains can decode everything now.
    mended: bool,
}

fn config() -> ReplayConfig {
    ReplayConfig::builder()
        .entries(NonZeroUsize::new(2).unwrap())
        .line(Capacity::from_const(LINE))
        .room(Capacity::from_const(ROOM))
        .page(NonZeroUsize::MIN)
        .retry_every(SECOND)
        .retry_max(4 * SECOND)
        .retry_jitter(false)
        .build()
}

fn machine<S, D>(life: usize) -> Machine<S, D> {
    let life = u64::try_from(life).unwrap();
    Machine::new(config(), Seed::from_bytes([3; 16]).child(life))
}

fn number(entry: &Unsettled) -> usize {
    usize::from(entry.payload[0])
}

fn fingerprint(number: usize) -> Fingerprint {
    Fingerprint::from(u64::try_from(number).unwrap() + 100)
}

impl Drop for World {
    fn drop(&mut self) {
        if std::thread::panicking() {
            std::println!("{:?}", self.happened);
        }
    }
}

impl World {
    fn new(choices: Choices, left: Budget) -> Self {
        let mut world = Self {
            happened: Vec::new(),
            choices,
            left,
            now: Duration::ZERO,
            life: 0,
            logs: 1,
            log: Log::new(1),
            machine: machine(0),
            sent: Vec::new(),
            settled: [HashMap::new(), HashMap::new()],
            pending: Vec::new(),
            watches: BTreeMap::new(),
            watched: 0,
            storing: Vec::new(),
            deleting: BTreeSet::new(),
            mended: false,
        };
        world.settle();
        world
    }

    /// Whether to spend one of what is left of something.
    fn maybe(&mut self, left: fn(&mut Budget) -> &mut usize) -> bool {
        let spent = *left(&mut self.left) > 0 && self.choices.pick(2) == 1;
        *left(&mut self.left) -= usize::from(spent);
        spent
    }

    fn wall(&self) -> Duration {
        EPOCH + self.now
    }

    /// Take every step that the machine has now, and check what must hold.
    fn settle(&mut self) {
        while let Some(step) = self.machine.next(self.now) {
            self.step(step);
        }
        self.check();
    }

    fn step(&mut self, step: Step<usize, (u8, u64)>) {
        let request = match step {
            Step::Identify(number) => Request::Identify(number),
            Step::List(number, lines) => Request::List(number, lines),
            Step::Append(number, messages) => {
                let mut asked = self.pending.iter();
                let twice = asked.any(|p| !p.told && matches!(p.request, Request::Append(..)));
                assert!(!twice, "one append at a time");
                self.storing = messages.iter().map(self::number).collect();
                Request::Append(number, messages)
            }
            Step::Read(ticket, read) => Request::Read(ticket, read),
            Step::Forget(ticket, positions) => Request::Forget(ticket, positions),
            Step::Attempt(ticket, attempt) => {
                assert!(!attempt.entries.is_empty(), "an attempt runs something");
                Request::Attempt(ticket, attempt)
            }
            Step::Find(deletion) => Request::Find(Some(deletion)),
            Step::Answer(number, answer) => {
                let sent = &mut self.sent[number];
                assert_eq!((sent.answer, sent.life), (None, self.life));
                sent.answer = Some(answer);
                return;
            }
            Step::Deleted((log, position), deleted) => {
                if deleted == Some(true) && log == self.logs {
                    let sent = &self.sent[number(&self.log.entries[&position])];
                    assert!(sent.lost.is_some(), "a deleted entry is told: {sent:?}");
                }
                return;
            }
            Step::Lost {
                line: _,
                message,
                loss,
            } => return self.lose(message, loss),
            Step::Settled(id) => {
                let (of, heard) = self.watches.get_mut(&id).expect("it is watched");
                *heard += 1;
                let saved = of.iter().filter(|&&number| self.sent[number].saved);
                assert!(*heard <= saved.count(), "only what settles is told");
                return;
            }
            Step::Over(id) => {
                let (of, _) = self.watches.remove(&id).expect("it is watched");
                for entry in self.log.entries.values() {
                    let number = number(entry);
                    let left = of.contains(&number) && !self.sent[number].is_over();
                    assert!(!left, "{number} is left");
                }
                return;
            }
        };
        self.pending.push(Pending {
            request,
            open: true,
            reply: None,
            told: false,
        });
    }

    /// The silo hears of the loss of a message.
    fn lose(&mut self, message: Fingerprint, loss: Loss) {
        let mut numbers = 0..self.sent.len();
        let number = numbers.find(|&number| fingerprint(number) == message);
        let number = number.expect("it was sent");
        let mut entries = self.log.entries.iter();
        let entry = entries.find(|(_, entry)| self::number(entry) == number);
        let (&position, entry) = entry.expect("it is stored");
        let expired = entry.expires;
        let expired = expired.is_some_and(|expires| expires <= self.wall());
        let sent = &mut self.sent[number];
        let told = sent.lost.is_some() && sent.told == self.life;
        assert!(!told, "{number} is told twice");
        match loss {
            Loss::Held { .. } => {
                assert!(sent.stuck, "{number} can run");
                assert_ne!(sent.held.replace(self.life), Some(self.life), "told twice");
            }
            _ => {
                let refused = loss == Loss::Refused;
                assert!(!refused || !sent.ran, "{number} ran: {sent:?}");
                sent.lost = Some(loss);
                sent.told = self.life;
            }
        }
        let deleting = self.deleting.contains(&(self.logs, position));
        assert!(
            expired || deleting || matches!(loss, Loss::Held { .. }),
            "{number} is fine"
        );
    }

    fn check(&self) {
        let stored: BTreeSet<_> = self.log.entries.values().map(number).collect();
        for (number, sent) in self.sent.iter().enumerate() {
            match sent.answer {
                Some(Ok(())) => {
                    let kept = sent.is_over() || stored.contains(&number);
                    assert!(kept, "{number} is lost unseen: {sent:?}");
                }
                Some(Err(Loss::Refused)) => {
                    let runs = sent.ran || stored.contains(&number);
                    assert!(!runs, "{number} was refused, and runs: {sent:?}");
                }
                Some(Err(_)) => {}
                None => {
                    let waits = sent.life < self.life || self.now < sent.until;
                    assert!(waits, "{number} has no answer in time");
                }
            }
        }
        if self.machine.is_open() {
            let left = stored
                .iter()
                .filter(|&&number| !self.sent[number].is_over());
            assert!(self.machine.kept() >= left.count(), "too few are kept");
            let waiting = self.machine.waiting.len();
            let room = self.machine.kept() + waiting <= ROOM;
            assert!(waiting == 0 || room, "more wait than there is room for");
        }
        let wake_at = self.machine.wake_at();
        assert!(wake_at.is_none_or(|at| at > self.now), "it does not rest");
    }

    fn send(&mut self, grain: usize) {
        let number = self.sent.len();
        let hasty = self.maybe(|left| &mut left.hasty);
        let timed = self.maybe(|left| &mut left.timed);
        let stuck = self.maybe(|left| &mut left.stuck);
        let until = self.now + if hasty { SECOND } else { 100 * SECOND };
        self.sent.push(Sent {
            life: self.life,
            until,
            stuck,
            ..Sent::default()
        });
        let message = Unsettled {
            line: line(grain),
            message: fingerprint(number),
            payload: vec![u8::try_from(number).unwrap()],
            expires: timed.then(|| self.wall() + SECOND),
        };
        self.machine.send(message, until, number);
    }

    /// Everything that can happen now.
    fn events(&self) -> Vec<Event> {
        let mut events = Vec::new();
        for (at, pending) in self.pending.iter().enumerate() {
            if pending.open {
                events.push(Event::Do(at));
            }
            if pending.reply.is_some() && (!pending.told || self.left.late > 0) {
                events.push(Event::Tell(at));
            }
            if !pending.told && self.left.losses > 0 {
                events.push(Event::Lose(at));
                if pending.open {
                    events.push(Event::Vanish(at));
                }
            }
        }
        let left = &self.left;
        if left.sends > 0 {
            events.extend([Event::Send(0), Event::Send(1)]);
        }
        let mut pending = self.pending.iter();
        let storing = pending.any(|p| !p.told && matches!(p.request, Request::Append(..)));
        let others = [
            (left.times > 0, Event::Time),
            (left.deletes > 0, Event::Delete),
            (left.crashes > 0, Event::Crash),
            (left.replaced > 0 && storing, Event::Replace),
            (left.watches > 0, Event::Watch),
        ];
        events.extend(
            others
                .iter()
                .filter(|(can, _)| *can)
                .map(|&(_, event)| event),
        );
        events
    }

    fn event(&mut self, event: Event) {
        match event {
            Event::Send(grain) => {
                self.left.sends -= 1;
                self.send(grain);
            }
            Event::Do(at) => self.perform(at),
            Event::Tell(at) => {
                self.left.late -= usize::from(self.pending[at].told);
                self.tell(at);
            }
            Event::Lose(at) => {
                self.left.losses -= 1;
                let reply = self.pending[at].reply.take();
                self.tell(at);
                self.pending[at].reply = reply;
            }
            Event::Vanish(at) => {
                self.left.losses -= 1;
                self.pending[at].open = false;
                self.tell(at);
            }
            Event::Time => {
                self.left.times -= 1;
                self.pass_time();
            }
            Event::Delete => {
                self.left.deletes -= 1;
                let positions = usize::try_from(self.log.next).unwrap() + 1;
                let position = u64::try_from(self.choices.pick(positions)).unwrap();
                let entry = self.log.entries.get(&position);
                let line = entry.map_or_else(|| line(0), |entry| entry.line.clone());
                let position = (self.logs, position);
                self.deleting.insert(position);
                self.machine.delete(line, position.1, position);
            }
            Event::Crash => {
                self.left.crashes -= 1;
                self.life += 1;
                self.machine = machine(self.life);
                self.watches.clear();
                // A grain on another silo may have an attempt still.
                let elsewhere = |p: &Pending| matches!(p.request, Request::Attempt(..));
                self.pending.retain(|p| p.open && elsewhere(p));
                for pending in &mut self.pending {
                    pending.told = true;
                }
                self.left.late = 0;
            }
            Event::Replace => {
                self.left.replaced -= 1;
                for entry in self.log.entries.values() {
                    self.sent[number(entry)].gone = true;
                }
                self.logs += 1;
                self.log = Log::new(self.logs);
                for pending in &mut self.pending {
                    if !matches!(pending.request, Request::Attempt(..)) {
                        pending.open = false;
                        pending.reply = None;
                    }
                }
            }
            Event::Watch => {
                self.left.watches -= 1;
                self.watch();
            }
        }
    }

    fn watch(&mut self) {
        let entries = self.log.entries.values().map(number);
        // Whether the grain saved one already, the channel may not know.
        let told = |sent: &Sent| sent.lost.is_some() && sent.told == self.life;
        let mut of: Vec<_> = entries
            .filter(|&number| !told(&self.sent[number]))
            .collect();
        if self.machine.batch.is_some() {
            of.extend(&self.storing);
        }
        self.watched += 1;
        self.watches.insert(self.watched, (of, 0));
        self.machine.watch(self.watched);
    }

    fn pass_time(&mut self) {
        let entries = self.log.entries.values().filter_map(|entry| entry.expires);
        let expires = entries
            .map(|expires| expires - EPOCH)
            .filter(|&at| at > self.now);
        let next = expires.chain(self.machine.wake_at()).min();
        self.now = next.unwrap_or(self.now + SECOND);
    }

    /// The log or a grain does what it was asked for.
    fn perform(&mut self, at: usize) {
        self.pending[at].open = false;
        let log = &mut self.log;
        let reply = match &self.pending[at].request {
            Request::Identify(_) => {
                let reply = Reply::Identity(Identity {
                    channel: log.channel,
                    newest: log.next.checked_sub(1),
                });
                // What it has not stored by now, it never will.
                for pending in &mut self.pending {
                    pending.open &= !matches!(pending.request, Request::Append(..));
                }
                reply
            }
            Request::List(_, lines) => {
                assert_eq!(lines.limit, NonZeroUsize::MIN);
                Reply::Page(log.page(lines.after.as_ref()))
            }
            Request::Append(_, messages) => {
                let messages = messages.clone();
                let first = (!self.maybe(|left| &mut left.failures)).then_some(self.log.next);
                for message in messages.into_iter().filter(|_| first.is_some()) {
                    self.log.entries.insert(self.log.next, message);
                    self.log.next += 1;
                }
                Reply::First(first)
            }
            Request::Read(_, read) => {
                let entries = log.of(&read.line, read.from).take(read.entries.get());
                Reply::Logged(entries.map(logged).collect())
            }
            Request::Forget(ticket, positions) => {
                let line = &ticket.line;
                log.entries.retain(|position, entry| {
                    let kept = entry.line != *line || !positions.contains(position);
                    let sent = &self.sent[number(entry)];
                    assert!(kept || sent.is_over(), "forgotten too early: {sent:?}");
                    kept
                });
                Reply::Forgotten
            }
            Request::Find(deletion) => {
                let deletion = deletion.as_ref().expect("it was not told yet");
                let entries = log.of(&deletion.line, deletion.position).take(1);
                Reply::Logged(entries.map(logged).collect())
            }
            Request::Attempt(ticket, attempt) => {
                let grain = usize::from(ticket.line.key[0]);
                let attempt = attempt.clone();
                Reply::Progress(self.run(grain, &attempt))
            }
        };
        self.pending[at].reply = Some(reply);
    }

    /// The grain runs an attempt as an activation does.
    fn run(&mut self, grain: usize, attempt: &Attempt<Vec<u8>>) -> Progress {
        let mut progress = Progress {
            settled: self.settled[grain].get(&attempt.channel).copied(),
            ..Progress::default()
        };
        let mut last = progress.settled;
        let mut ran = Vec::new();
        for entry in &attempt.entries {
            if last.is_some_and(|last| entry.position <= last) {
                continue;
            }
            let number = usize::from(entry.payload[0]);
            assert_eq!(entry.message, fingerprint(number));
            let stored = self.log.entries.get(&entry.position);
            let expires = stored.and_then(|entry| entry.expires);
            // A slow link may hide how old the entry is.
            let expired = expires.is_some_and(|expires| expires <= self.wall());
            if expired && !self.maybe(|left| &mut left.late) {
                break;
            }
            if self.sent[number].stuck && !self.mended {
                let why = Unrunnable::Undecodable;
                let position = entry.position;
                progress.held = Some(Held { position, why });
                break;
            }
            // Whatever of its log is before it must be over, or lost its turn.
            if attempt.channel == self.log.channel {
                for (position, passed) in self.log.of(&line(grain), 0) {
                    let done = last.is_some_and(|last| position <= last);
                    let over = self.sent[self::number(passed)].is_over();
                    let passes = position < entry.position && !done && !over;
                    assert!(!passes, "{position} is passed over for {}", entry.position);
                }
            }
            let sent = &mut self.sent[number];
            assert!(!sent.saved, "{number} takes effect twice");
            assert_ne!(sent.answer, Some(Err(Loss::Refused)), "{number} runs");
            let deleted = self.deleting.contains(&(self.logs, entry.position));
            let again = DELETED_MAY_RUN && deleted && self.life > 0;
            let refused = sent.lost == Some(Loss::Refused);
            assert!(!refused || again, "{number} runs after all");
            sent.ran = true;
            last = Some(entry.position);
            ran.push((entry.position, number));
        }
        // The store may refuse a save, after it took one of a part.
        if !ran.is_empty() && self.maybe(|left| &mut left.failures) {
            progress.unsaved = last;
            ran.truncate(self.choices.pick(ran.len()));
        }
        for &(position, number) in &ran {
            self.sent[number].saved = true;
            self.settled[grain].insert(attempt.channel, position);
            progress.settled = Some(position);
        }
        progress
    }

    /// The channel hears the answer to a request, or that there is none.
    fn tell(&mut self, at: usize) {
        let now = self.now;
        let wall = Some(EPOCH + now);
        let pending = &mut self.pending[at];
        pending.told = true;
        let reply = pending.reply.clone();
        let machine = &mut self.machine;
        match &mut pending.request {
            Request::Identify(number) => {
                let identity = reply.map(|reply| match reply {
                    Reply::Identity(identity) => identity,
                    other => panic!("{other:?}"),
                });
                machine.identified(*number, identity, now);
            }
            Request::List(number, _) => {
                let page = reply.map(|reply| match reply {
                    Reply::Page(page) => page,
                    other => panic!("{other:?}"),
                });
                machine.listed(*number, page, now);
            }
            Request::Append(number, _) => {
                let first = reply.map(|reply| match reply {
                    Reply::First(first) => first,
                    other => panic!("{other:?}"),
                });
                machine.appended(*number, first, now);
            }
            Request::Read(ticket, _) => {
                let ticket = ticket.clone();
                machine.read(ticket, reply.map(read), wall, now);
            }
            Request::Forget(ticket, _) => machine.forgotten(ticket, reply.is_some(), now),
            Request::Attempt(ticket, attempt) => {
                let entries = attempt.entries.iter();
                let messages: Vec<_> = entries.map(|e| (e.position, e.message)).collect();
                let progress = reply.map(|reply| match reply {
                    Reply::Progress(progress) => progress,
                    other => panic!("{other:?}"),
                });
                machine.attempted(ticket, &messages, progress.as_ref(), now);
            }
            Request::Find(deletion) => {
                if let Some(deletion) = deletion.take() {
                    machine.found(deletion, reply.map(read).as_deref(), now);
                }
                pending.open = false;
            }
        }
    }

    /// Forget the requests that nothing can come of any more.
    fn tidy(&mut self) {
        let late = self.left.late > 0;
        self.pending.retain(|p| {
            let repeats = late && p.reply.is_some() && !matches!(p.request, Request::Find(_));
            p.open || !p.told || repeats
        });
    }

    fn next_event(&mut self) -> bool {
        let events = self.events();
        if events.is_empty() {
            return false;
        }
        let mut event = events[self.choices.pick(events.len())];
        // Not all that is rare is to happen before there is much to break.
        while matches!(self.choices, Choices::Random(_))
            && matches!(
                event,
                Event::Delete | Event::Crash | Event::Replace | Event::Watch
            )
            && self.choices.pick(8) > 0
        {
            event = events[self.choices.pick(events.len())];
        }
        self.happened.push(event);
        self.event(event);
        self.settle();
        self.tidy();
        true
    }

    /// From now on nothing fails: all that can run must, and once the grains
    /// can decode the rest, that as well.
    fn finish(&mut self) {
        self.left = Budget::default();
        if self.sent.iter().any(|sent| sent.stuck) {
            self.go_on(200);
            let mut lines = BTreeSet::new();
            for (position, entry) in &self.log.entries {
                // The first of a line keeps the others back.
                if lines.insert(&entry.line.key) {
                    let sent = &self.sent[number(entry)];
                    assert!(sent.stuck, "{position} does not run");
                    assert_eq!(sent.held, Some(self.life), "nobody knows of {position}");
                }
            }
        }
        self.mended = true;
        self.go_on(1_000);
        self.check_done();
    }

    fn go_on(&mut self, rounds: usize) {
        for _ in 0..rounds {
            self.tidy();
            if let Some(at) = self.pending.iter().position(|p| p.open) {
                self.perform(at);
            } else if let Some(at) = self.pending.iter().position(|p| !p.told) {
                self.tell(at);
            } else if self.machine.wake_at().is_some() {
                self.pass_time();
            } else {
                break;
            }
            self.settle();
        }
    }

    fn check_done(&mut self) {
        assert_eq!(self.log.entries.len(), 0, "the log is not empty");
        assert_eq!(self.machine.kept(), 0);
        assert!(self.machine.schedule.is_empty());
        assert_eq!(self.watches.len(), 0, "a watch does not end");
        // All the room is back.
        let before = self.sent.len();
        for at in 0..ROOM {
            self.send(at % 2);
        }
        self.settle();
        let refused = self.sent[before..].iter().any(|sent| sent.answer.is_some());
        assert!(!refused, "room is missing");
    }
}

fn logged((position, entry): (u64, &Unsettled)) -> Logged {
    Logged {
        position,
        message: entry.message,
        payload: entry.payload.clone(),
        expires: entry.expires,
    }
}

fn read(reply: Reply) -> Vec<Logged> {
    match reply {
        Reply::Logged(logged) => logged,
        other => panic!("{other:?}"),
    }
}

/// Every run of up to `events` events, and then without any failure.
#[rstest]
#[case::nothing_fails(13, Budget { sends: 2, ..Budget::default() })]
#[case::answers_lost(14, Budget { sends: 1, losses: 2, ..Budget::default() })]
#[case::answers_late(14, Budget { sends: 1, losses: 1, late: 1, ..Budget::default() })]
#[case::saves_and_appends_refused(13, Budget { sends: 2, failures: 1, ..Budget::default() })]
#[case::crashes(14, Budget { sends: 1, crashes: 1, losses: 1, ..Budget::default() })]
#[case::senders_in_a_hurry(14, Budget { sends: 1, hasty: 1, times: 1, losses: 1, ..Budget::default() })]
#[case::expiry(14, Budget { sends: 1, timed: 1, times: 1, losses: 1, ..Budget::default() })]
#[case::deletes(14, Budget { sends: 1, deletes: 1, losses: 1, ..Budget::default() })]
#[case::held(14, Budget { sends: 1, stuck: 1, deletes: 1, crashes: 1, ..Budget::default() })]
#[case::expiry_and_a_crash(14, Budget { sends: 1, timed: 1, times: 1, crashes: 1, ..Budget::default() })]
#[case::a_delete_and_a_crash(14, Budget { sends: 1, deletes: 1, crashes: 1, ..Budget::default() })]
#[case::two_of_a_grain_and_a_crash(14, Budget { sends: 2, crashes: 1, ..Budget::default() })]
#[case::log_replaced(14, Budget { sends: 1, replaced: 1, losses: 1, ..Budget::default() })]
#[case::drains(14, Budget { sends: 1, watches: 1, losses: 1, ..Budget::default() })]
fn every_order_of_a_few_events_keeps_what_was_promised(
    #[case] events: usize,
    #[case] budget: Budget,
) {
    let mut taken = Vec::new();
    loop {
        let script = taken.clone();
        let run = catch_unwind(AssertUnwindSafe(|| {
            let mut world = World::new(Choices::Script { taken, at: 0 }, budget);
            for _ in 0..events {
                if !world.next_event() {
                    break;
                }
            }
            world.finish();
            let none = Choices::Script {
                taken: Vec::new(),
                at: 0,
            };
            mem::replace(&mut world.choices, none)
        }));
        let Ok(Choices::Script { taken: made, .. }) = run else {
            panic!("failed with the choices {script:?}, then the first of each");
        };
        // The next run differs at the last choice that has another left.
        taken = made;
        while let Some((choice, of)) = taken.pop() {
            if choice + 1 < of {
                taken.push((choice + 1, of));
                break;
            }
        }
        if taken.is_empty() {
            break;
        }
    }
}

#[test]
fn random_orders_of_many_events_keep_what_was_promised() {
    let budget = Budget {
        sends: 12,
        hasty: 3,
        timed: 3,
        stuck: 2,
        losses: 8,
        late: 6,
        failures: 5,
        deletes: 4,
        crashes: 2,
        replaced: 1,
        watches: 3,
        times: 12,
    };
    for seed in 0..3_000_u128 {
        let run = catch_unwind(|| {
            let draws = Seed::from_bytes(seed.to_le_bytes()).draws(Domain::Pace);
            let mut world = World::new(Choices::Random(draws), budget);
            for _ in 0..200 {
                if !world.next_event() {
                    break;
                }
            }
            world.finish();
        });
        assert!(run.is_ok(), "failed with seed {seed}");
    }
}

/// Everything the channel wants done now.
fn steps(machine: &mut Machine<usize, ()>) -> Vec<Step<usize, ()>> {
    core::iter::from_fn(|| machine.next(Duration::ZERO)).collect()
}

/// The channel opens the log `number`, which is empty.
fn open(machine: &mut Machine<usize, ()>, number: u8) {
    let now = Duration::ZERO;
    let asked = steps(machine);
    let Some(Step::Identify(question)) = asked.last() else {
        panic!("{asked:?}");
    };
    let channel = ChannelId::from_bytes([number; 16]);
    let newest = None;
    machine.identified(*question, Some(Identity { channel, newest }), now);
    let asked = steps(machine);
    let Some(Step::List(question, _)) = asked.last() else {
        panic!("{asked:?}");
    };
    let (lines, next) = (Vec::new(), None);
    machine.listed(*question, Some(LinePage { lines, next }), now);
}

/// Sends a message, up to the request to store it.
fn send(machine: &mut Machine<usize, ()>, number: usize) -> (u64, Vec<Unsettled>) {
    let message = Unsettled {
        line: line(0),
        message: fingerprint(number),
        payload: Vec::new(),
        expires: None,
    };
    machine.send(message, SECOND, number);
    match steps(machine).pop() {
        Some(Step::Append(batch, messages)) => (batch, messages),
        other => panic!("{other:?}"),
    }
}

/// Positions and the numbers of steps start again with another log, so that
/// what was asked about the one before could be taken for an answer on it.
#[test]
fn an_answer_about_the_log_before_is_dropped() {
    let now = Duration::ZERO;
    let mut machine = Machine::new(ReplayConfig::default(), Seed::from_bytes([0; 16]));
    open(&mut machine, 1);
    let (batch, _) = send(&mut machine, 0);
    machine.appended(batch, Some(Some(0)), now);
    machine.delete(line(0), 0, ());
    let mut asked = steps(&mut machine);
    let find = asked.iter().position(|step| matches!(step, Step::Find(_)));
    let Step::Find(deletion) = asked.remove(find.unwrap()) else {
        unreachable!()
    };
    // The log is replaced while it is asked to store the next one.
    let (batch, _) = send(&mut machine, 1);
    machine.appended(batch, None, now);
    open(&mut machine, 2);
    let (batch, messages) = send(&mut machine, 2);
    machine.appended(batch, Some(Some(0)), now);

    let entry = [logged((0, &messages[0]))];
    let before = |ticket: &Ticket| Ticket {
        log: ticket.log - 1,
        ..ticket.clone()
    };
    let asked = steps(&mut machine);
    let Some(Step::Read(ticket, _)) = asked.last() else {
        panic!("{asked:?}");
    };
    machine.found(deletion, Some(&entry), now);
    assert_eq!(steps(&mut machine), [Step::Deleted((), None)]);
    machine.read(before(ticket), Some(entry.to_vec()), None, now);
    assert_eq!(steps(&mut machine), []);
    machine.read(ticket.clone(), Some(entry.to_vec()), None, now);
    let asked = steps(&mut machine);
    let [Step::Attempt(ticket, _)] = &asked[..] else {
        panic!("{asked:?}");
    };
    let progress = Progress {
        settled: Some(0),
        unsaved: None,
        held: None,
    };
    let ran = [(0, fingerprint(2))];
    machine.attempted(&before(ticket), &ran, Some(&progress), now);
    assert_eq!(steps(&mut machine), []);
    machine.attempted(ticket, &ran, Some(&progress), now);
    let asked = steps(&mut machine);
    let [Step::Forget(ticket, _)] = &asked[..] else {
        panic!("{asked:?}");
    };
    machine.forgotten(&before(ticket), true, now);
    assert!(!machine.schedule.is_empty());
    machine.forgotten(ticket, true, now);
    assert!(machine.schedule.is_empty());
}

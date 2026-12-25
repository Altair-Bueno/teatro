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
use core::panic::AssertUnwindSafe;
use core::time::Duration;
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
use super::Order;
use super::State;
use super::Step;
use super::Stored;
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
                let nth = draws.draw() % u64::try_from(of).unwrap();
                usize::try_from(nth).unwrap()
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
    /// Logs replaced by an empty one or by a copy.
    replaced: usize,
    watches: usize,
    /// Those who wait for entries to settle and go away.
    unwatched: usize,
    /// Entries read while nobody can tell the time.
    clockless: usize,
    /// How often time goes by.
    times: usize,
    /// Whether the log was opened before the first event.
    opened: bool,
    /// Whether the log is asked to store two messages at once if they wait,
    /// and not one after the other.
    pairs: bool,
}

/// How far any attempt with a message got.
#[derive(Debug, Default, Clone, Copy, PartialEq, Eq)]
enum Tried {
    #[default]
    Never,
    Sent,
    Ran,
}

/// A message, as whoever checks the channel knows it.
#[derive(Debug, Default)]
struct Sent {
    grain: usize,
    /// Which life of the silo it was sent in, and until when its sender waits.
    life: usize,
    until: Duration,
    /// Its grain cannot decode it.
    stuck: bool,
    /// The end of its time to live.
    expires: Option<Duration>,
    answer: Option<Result<(), Loss>>,
    /// The loss that the silo heard of.
    lost: Option<Loss>,
    /// When it last did: a crash may come before the log forgets.
    told: Option<Era>,
    /// When the silo last heard that it is held.
    held: Option<Era>,
    /// It was refused because its time was over.
    expired: bool,
    /// The log that was asked to store it.
    asked: Option<ChannelId>,
    tried: Tried,
    /// For which logs a turn that ran it was saved.
    saved: Vec<ChannelId>,
    /// When the channel heard that it settled.
    known: Option<Era>,
    /// Its log was replaced by one without it.
    gone: bool,
    /// Where it is stored: the log, and the position.
    at: Option<(ChannelId, u64)>,
    /// How many requests there were when somebody heard that it is deleted.
    deleted: Option<usize>,
}

impl Sent {
    /// Whether nothing needs to become of it any more.
    const fn is_over(&self) -> bool {
        !self.saved.is_empty() || self.lost.is_some() || self.gone
    }
}

/// A life of the silo, and the log that the channel knew in it. It tells of
/// each thing once in each.
type Era = (usize, Option<ChannelId>);

/// Somebody wants an entry deleted.
#[derive(Debug)]
struct Delete {
    era: Era,
    position: u64,
    /// The message there, if any.
    number: Option<usize>,
    until: Duration,
    /// Nothing can be done about it, as the channel did not see the entry.
    unseen: bool,
    answer: Option<Result<bool, Loss>>,
}

/// Somebody waits for entries to settle.
#[derive(Debug)]
struct Watching {
    of: Vec<usize>,
    /// How often it heard of one, and how often it has to at least.
    heard: usize,
    due: usize,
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
    Find(Option<Deletion>),
}

#[derive(Debug, Clone)]
enum Reply {
    Identity(Identity),
    Page(LinePage),
    First(Option<u64>),
    Logged(Vec<Logged>),
    Forgotten,
    Progress(Progress),
    /// It did nothing, as it is another log than the channel takes it for.
    Failed,
}

/// A request that may still have an effect, or whose answer is still to come.
#[derive(Debug)]
struct Pending {
    /// How many there were with it.
    number: usize,
    /// Which life of the silo asked: no other hears the answer.
    life: usize,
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
    Unwatch(u64),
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
    /// The log took the place of another, and nobody asked it since which it
    /// is: until then it fails everything else.
    renamed: bool,
    config: ReplayConfig,
    machine: Machine<usize, usize>,
    sent: Vec<Sent>,
    /// The last position that each grain settled, for each log.
    settled: [HashMap<ChannelId, u64>; 2],
    pending: Vec<Pending>,
    watches: BTreeMap<u64, Watching>,
    /// The log that the operator knows the channel has.
    known: Option<ChannelId>,
    watched: u64,
    /// What the log was asked to store last.
    storing: Vec<usize>,
    deletes: Vec<Delete>,
    /// How many requests there were.
    asked: usize,
    /// The grains can decode everything now.
    mended: bool,
}

/// The settings of a channel that has its log store so many messages at once.
fn config(together: usize) -> ReplayConfig {
    ReplayConfig::builder()
        .append_entries(Capacity::from_const(together))
        .entries(NonZeroUsize::new(2).unwrap())
        .line(Capacity::from_const(LINE))
        .room(Capacity::from_const(ROOM))
        .page(NonZeroUsize::MIN)
        .retry_every(SECOND)
        .retry_max(4 * SECOND)
        .retry_jitter(false)
        .build()
}

fn machine<S, D>(config: ReplayConfig, life: usize) -> Machine<S, D> {
    let life = u64::try_from(life).unwrap();
    Machine::new(config, Seed::from_bytes([3; 16]).child(life))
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
        let config = config(if left.pairs { 2 } else { 1 });
        let mut world = Self {
            happened: Vec::new(),
            choices,
            left,
            now: Duration::ZERO,
            life: 0,
            logs: 1,
            log: Log::new(1),
            renamed: false,
            config,
            machine: machine(config, 0),
            sent: Vec::new(),
            settled: [HashMap::new(), HashMap::new()],
            pending: Vec::new(),
            watches: BTreeMap::new(),
            known: None,
            watched: 0,
            storing: Vec::new(),
            deletes: Vec::new(),
            asked: 0,
            mended: false,
        };
        world.settle();
        if left.opened {
            world.left = Budget::default();
            while !world.machine.is_open() {
                world.go_on(1);
            }
            world.left = left;
        }
        world
    }

    const fn era(&self) -> Era {
        (self.life, self.machine.channel)
    }

    /// Whether the silo heard of the loss of this message, as far as the
    /// channel remembers.
    fn is_told(&self, sent: &Sent) -> bool {
        sent.told == Some(self.era())
    }

    /// Whether this message, which is stored, may still run as far as the
    /// channel can know. While it does not know the log, nobody can say.
    fn is_left(&self, sent: &Sent) -> bool {
        if self.machine.channel == Some(self.log.channel) {
            // An earlier life may have deleted it, and those behind it settled.
            let settled = self.settled[sent.grain].get(&self.log.channel);
            let passed = sent.at.map(|(_, at)| at) <= settled.copied();
            let refused = sent.expired && self.is_told(sent);
            !passed && !refused
        } else {
            !sent.is_over()
        }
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
        if self.known.is_some() {
            assert_eq!(self.known, self.machine.channel, "nobody knows of the log");
        }
        self.known = self.machine.channel;
        self.check();
    }

    fn step(&mut self, step: Step<usize, usize>) {
        let request = match step {
            Step::Do(Order::Identify(number)) => Request::Identify(number),
            Step::Do(Order::List(number, lines)) => Request::List(number, lines),
            Step::Do(Order::Append(number, messages)) => {
                let mut asked = self.pending.iter();
                let twice = asked.any(|p| p.open && matches!(p.request, Request::Append(..)));
                assert!(!twice, "one append at a time");
                self.storing = messages.iter().map(self::number).collect();
                self.check_batch();
                for &number in &self.storing {
                    self.sent[number].asked = self.machine.channel;
                }
                Request::Append(number, messages)
            }
            Step::Do(Order::Read(ticket, read)) => Request::Read(ticket, read),
            Step::Do(Order::Forget(ticket, positions)) => Request::Forget(ticket, positions),
            Step::Do(Order::Attempt(ticket, attempt)) => {
                assert!(!attempt.entries.is_empty(), "an attempt runs something");
                for entry in &attempt.entries {
                    let sent = &mut self.sent[usize::from(entry.payload[0])];
                    assert_eq!(
                        entry.ttl.is_some(),
                        sent.expires.is_some(),
                        "its grain is to know"
                    );
                    if sent.tried == Tried::Never {
                        sent.tried = Tried::Sent;
                    }
                }
                Request::Attempt(ticket, attempt)
            }
            Step::Do(Order::Find(deletion)) => Request::Find(Some(deletion)),
            Step::Answer(number, answer) => {
                let sent = &mut self.sent[number];
                assert_eq!((sent.answer, sent.life), (None, self.life));
                sent.answer = Some(answer);
                let (asked, late) = (sent.asked.is_some(), self.now >= sent.until);
                match answer {
                    Err(Loss::Lost) => {
                        let replaced = sent.asked != self.machine.channel;
                        let perhaps = asked && (late || replaced);
                        assert!(perhaps, "{number} was certainly refused");
                    }
                    Err(Loss::Full) => assert!(!asked, "{number} had room"),
                    Err(Loss::Refused) => assert!(asked || late, "{number} had no room"),
                    _ => {}
                }
                return;
            }
            Step::Deleted(at, deleted) => return self.deleted(at, deleted),
            Step::Replaced(channel) => {
                assert_eq!(self.machine.channel, Some(channel));
                assert!(self.known.is_some_and(|known| known != channel));
                self.known = Some(channel);
                for watch in self.watches.values_mut() {
                    watch.of.extend(self.log.entries.values().map(number));
                    watch.of.sort_unstable();
                    watch.of.dedup();
                }
                return;
            }
            Step::Lost {
                position,
                message,
                loss,
                ..
            } => return self.lose(position, message, loss),
            Step::Settled(id) => {
                let watch = self.watches.get_mut(&id).expect("it is watched");
                watch.heard += 1;
                let saved = watch.of.iter().map(|&number| self.sent[number].saved.len());
                assert!(watch.heard <= saved.sum(), "only what settles is told");
                return;
            }
            Step::Over(id) => {
                let watch = self.watches.remove(&id).expect("it is watched");
                assert!(watch.heard >= watch.due, "it did not hear of all");
                for entry in self.log.entries.values() {
                    let number = number(entry);
                    let left = watch.of.contains(&number) && self.is_left(&self.sent[number]);
                    assert!(!left, "{number} is left");
                }
                return;
            }
        };
        self.asked += 1;
        self.pending.push(Pending {
            number: self.asked,
            life: self.life,
            request,
            open: true,
            reply: None,
            told: false,
        });
    }

    /// What the log is about to be asked to store came first of all that waits,
    /// and is as much as may go at once.
    fn check_batch(&self) {
        let waiting = self.sent.iter().enumerate();
        let waiting = waiting.filter(|(_, sent)| {
            sent.life == self.life && sent.asked.is_none() && sent.answer.is_none()
        });
        let first = waiting.map(|(number, _)| number);
        let most = self.config.append_entries.limit();
        let first = first.take(most.unwrap_or(usize::MAX));
        assert_eq!(self.storing, first.collect::<Vec<_>>());
    }

    /// Whoever asked hears whether an entry was deleted.
    fn deleted(&mut self, at: usize, deleted: Result<bool, Loss>) {
        let era = self.era();
        let delete = &mut self.deletes[at];
        assert_eq!(delete.era.0, self.life);
        assert_eq!(delete.answer.replace(deleted), None, "it is told twice");
        let Delete {
            number,
            until,
            unseen,
            ..
        } = *delete;
        let replaced = delete.era != era;
        let mut stored = self.log.entries.values().map(self::number);
        let stored = stored.any(|stored| Some(stored) == number);
        match deleted {
            Ok(true) => {
                assert!(!stored, "{number:?} is left");
                let sent = &mut self.sent[number.expect("there was an entry")];
                assert_eq!((sent.lost, sent.told), (Some(Loss::Lost), Some(era)));
                sent.deleted.get_or_insert(self.asked);
            }
            Ok(false) => {
                let left = number.is_some_and(|number| self.is_left(&self.sent[number]));
                assert!(!stored || !left, "{number:?} is there");
            }
            Err(Loss::Refused) => {
                assert!(unseen, "it could be done");
                let told = number.map(|number| &self.sent[number]);
                let told = told.is_some_and(|sent| self.is_told(sent) && !sent.expired);
                assert!(!stored || !told, "something was done");
            }
            Err(loss) => {
                assert_eq!(loss, Loss::Lost);
                assert!(replaced || self.now >= until, "it can still be known");
            }
        }
    }

    /// The silo hears of the loss of a message.
    fn lose(&mut self, position: u64, message: Fingerprint, loss: Loss) {
        let mut numbers = 0..self.sent.len();
        let number = numbers.find(|&number| fingerprint(number) == message);
        let number = number.expect("it was sent");
        let mut entries = self.log.entries.iter();
        let entry = entries.find(|(_, entry)| self::number(entry) == number);
        let Some((&at, entry)) = entry else {
            // The log it was read from is replaced, and nobody heard.
            assert!(self.sent[number].gone, "it is stored");
            return;
        };
        // Until the channel hears of another log, it means the one before.
        let known = self.machine.channel == Some(self.log.channel);
        assert!(!known || position == at, "{number} is elsewhere");
        let expired = entry.expires;
        let expired = expired.is_some_and(|expires| expires <= self.wall());
        let era = self.era();
        let sent = &mut self.sent[number];
        assert_ne!(sent.told, Some(era), "{number} is told twice");
        if loss == Loss::Held {
            assert!(sent.stuck, "{number} can run");
            assert_ne!(sent.held.replace(era), Some(era), "told twice");
        } else {
            let refused = loss == Loss::Refused;
            assert!(
                !refused || sent.tried != Tried::Ran,
                "{number} ran: {sent:?}"
            );
            sent.lost = Some(loss);
            sent.told = Some(era);
            sent.expired = expired;
        }
        let mut deletes = self.deletes.iter();
        let deleting = deletes.any(|it| it.era == era && it.number == Some(number));
        // Of what it stored and never attempted, the channel knows all.
        let certain = sent.life == self.life && sent.asked == era.1 && sent.tried == Tried::Never;
        assert!(
            deleting || !certain || loss != Loss::Lost,
            "{number} never ran"
        );
        assert!(
            expired || !deleting || loss != Loss::Refused,
            "{number} may still run"
        );
        assert!(
            expired || deleting || loss == Loss::Held,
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
                Some(Err(Loss::Refused | Loss::Full)) => {
                    let runs = sent.tried == Tried::Ran || stored.contains(&number);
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
            let left = stored.iter().map(|&number| &self.sent[number]);
            let left = left.filter(|sent| self.is_left(sent)).count();
            assert!(self.machine.kept() >= left, "too few are kept");
            let waiting = self.machine.waiting.len();
            let batch = self.machine.batch.as_ref();
            let batch = batch.map_or(0, |batch| batch.lines.len());
            let room = self.machine.schedule.entries() + batch + waiting <= ROOM;
            assert!(waiting == 0 || room, "more wait than there is room for");
        }
        for delete in &self.deletes {
            let waits = delete.era.0 < self.life || self.now < delete.until;
            assert!(delete.answer.is_some() || waits, "a delete has no answer");
        }
        for watch in self.watches.values() {
            assert!(watch.heard >= watch.due, "a watch did not hear of all");
        }
        let wake_at = self.machine.wake_at();
        assert!(wake_at.is_none_or(|at| at > self.now), "it does not rest");
        let senders = self.sent.iter().filter(|it| it.answer.is_none());
        let senders = senders.filter(|it| it.life == self.life);
        let deletes = self.deletes.iter().filter(|it| it.answer.is_none());
        let deletes = deletes.filter(|it| it.era.0 == self.life);
        let ends = senders.map(|it| it.until).chain(deletes.map(|it| it.until));
        if let Some(end) = ends.min() {
            assert!(wake_at.is_some_and(|at| at <= end), "it sleeps too long");
        }
    }

    fn send(&mut self, grain: usize) {
        let number = self.sent.len();
        let hasty = self.maybe(|left| &mut left.hasty);
        let timed = self.maybe(|left| &mut left.timed);
        let stuck = self.maybe(|left| &mut left.stuck);
        let until = self.now + if hasty { SECOND } else { 100 * SECOND };
        let expires = timed.then(|| self.wall() + SECOND);
        self.sent.push(Sent {
            grain,
            life: self.life,
            until,
            stuck,
            expires,
            ..Sent::default()
        });
        let message = Unsettled {
            line: line(grain),
            message: fingerprint(number),
            payload: vec![u8::try_from(number).unwrap()],
            expires,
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
            let hears = pending.life == self.life && pending.reply.is_some();
            if hears && (!pending.told || self.left.late > 0) {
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
        if left.unwatched > 0 {
            events.extend(self.watches.keys().map(|&id| Event::Unwatch(id)));
        }
        if left.sends > 0 {
            events.extend([Event::Send(0), Event::Send(1)]);
        }
        let others = [
            (left.times > 0, Event::Time),
            (left.deletes > 0, Event::Delete),
            (left.crashes > 0, Event::Crash),
            (left.replaced > 0, Event::Replace),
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
                let at = Some((self.log.channel, position));
                let number = self.sent.iter().position(|sent| sent.at == at);
                let line = line(number.map_or(0, |number| self.sent[number].grain));
                let hasty = self.maybe(|left| &mut left.hasty);
                let until = self.now + if hasty { SECOND } else { 100 * SECOND };
                let mut deleting = self.machine.deleting.iter();
                let joins = deleting.any(|it| it.is(&line, position));
                let serving = matches!(self.machine.state, State::Serving);
                let known = joins || (serving && self.machine.newest >= Some(position));
                let era = self.era();
                // Another log may have another message there by now. One that
                // was refused is not under way.
                let refused = Some(Err(Loss::Refused));
                let mut deletes = self.deletes.iter().filter(|it| it.answer != refused);
                let first = deletes.find(|it| joins && it.era == era && it.position == position);
                let number = first.map_or(number, |first| first.number);
                self.deletes.push(Delete {
                    era,
                    position,
                    number,
                    until,
                    unseen: !known,
                    answer: None,
                });
                let asker = self.deletes.len() - 1;
                self.machine.delete(line, position, until, asker);
            }
            Event::Crash => {
                self.left.crashes -= 1;
                self.life += 1;
                self.machine = machine(self.config, self.life);
                self.watches.clear();
                self.known = None;
                // A grain on another silo may have an attempt still.
                let elsewhere = |p: &Pending| matches!(p.request, Request::Attempt(..));
                self.pending.retain(|p| p.open && elsewhere(p));
                for pending in &mut self.pending {
                    pending.told = true;
                }
            }
            Event::Replace => {
                self.left.replaced -= 1;
                self.replace();
                self.renamed = true;
            }
            Event::Watch => {
                self.left.watches -= 1;
                self.watch();
            }
            Event::Unwatch(id) => {
                self.left.unwatched -= 1;
                self.watches.remove(&id);
                self.machine.unwatch(id);
            }
        }
    }

    /// The log is another now: an empty one, or a copy, with or without what it
    /// was asked to store last, or one with the same messages the other way
    /// round, so that they are at positions that others had.
    fn replace(&mut self) {
        self.logs += 1;
        let before = mem::replace(&mut self.log, Log::new(self.logs));
        let copied = self.choices.pick(4);
        if copied == 1 || copied == 2 {
            self.log.next = before.next;
        }
        let mut entries: Vec<_> = before.entries.into_iter().collect();
        if copied == 3 {
            entries.reverse();
        }
        for (position, entry) in entries {
            let number = number(&entry);
            let sent = &mut self.sent[number];
            if copied == 0 || (copied == 1 && self.storing.contains(&number)) {
                sent.gone = true;
                continue;
            }
            let position = if copied == 3 {
                self.log.next += 1;
                self.log.next - 1
            } else {
                position
            };
            sent.at = Some((self.log.channel, position));
            sent.deleted = None;
            self.log.entries.insert(position, entry);
        }
    }

    fn watch(&mut self) {
        let entries = self.log.entries.values().map(number);
        let mut of: Vec<_> = entries.collect();
        if self.machine.channel != Some(self.log.channel) {
            // It still counts on what the log before had.
            let gone = self.sent.iter().enumerate();
            of.extend(gone.filter(|(_, sent)| sent.gone).map(|(number, _)| number));
        }
        if self.machine.batch.is_some() {
            of.extend(&self.storing);
        }
        self.watched += 1;
        let watch = Watching {
            of,
            heard: 0,
            due: 0,
        };
        self.watches.insert(self.watched, watch);
        self.machine.watch(self.watched);
    }

    fn pass_time(&mut self) {
        let entries = self.log.entries.values().filter_map(|entry| entry.expires);
        let expires = entries
            .map(|expires| expires.saturating_sub(EPOCH))
            .filter(|&at| at > self.now);
        let next = expires.chain(self.machine.wake_at()).min();
        self.now = next.unwrap_or(self.now + SECOND);
    }

    /// The log or a grain does what it was asked for.
    fn perform(&mut self, at: usize) {
        self.pending[at].open = false;
        let log = &mut self.log;
        let reply = match &self.pending[at].request {
            Request::List(..)
            | Request::Append(..)
            | Request::Read(..)
            | Request::Forget(..)
            | Request::Find(_)
                if self.renamed =>
            {
                Reply::Failed
            }
            Request::Identify(_) => {
                let renamed = mem::take(&mut self.renamed);
                // It hears the requests in the order they were sent in. Those
                // before this one came to nothing if it was another log by
                // then, and what it has not stored by now, it never will.
                for before in &mut self.pending[..at] {
                    let over = match before.request {
                        Request::Attempt(..) => false,
                        Request::Identify(_) | Request::Append(..) => true,
                        Request::List(..)
                        | Request::Read(..)
                        | Request::Forget(..)
                        | Request::Find(_) => renamed,
                    };
                    if before.open && over {
                        before.open = false;
                        before.reply = (!before.told).then_some(Reply::Failed);
                    }
                }
                Reply::Identity(Identity {
                    channel: log.channel,
                    newest: log.next.checked_sub(1),
                })
            }
            Request::List(_, lines) => {
                assert_eq!(lines.limit, NonZeroUsize::MIN);
                Reply::Page(log.page(lines.after.as_ref()))
            }
            Request::Append(_, messages) => {
                let messages = messages.clone();
                let first = (!self.maybe(|left| &mut left.failures)).then_some(self.log.next);
                for message in messages.into_iter().filter(|_| first.is_some()) {
                    self.sent[number(&message)].at = Some((self.log.channel, self.log.next));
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
                Reply::Progress(self.run(self.pending[at].number, grain, &attempt))
            }
        };
        self.pending[at].reply = Some(reply);
    }

    /// The grain runs an attempt as an activation does.
    fn run(&mut self, asked: usize, grain: usize, attempt: &Attempt<Vec<u8>>) -> Progress {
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
            let over = expires.is_some_and(|expires| expires <= self.wall());
            if over && !self.maybe(|left| &mut left.late) {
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
            let twice = sent.saved.contains(&attempt.channel);
            assert!(!twice, "{number} takes effect twice");
            let refused = matches!(sent.answer, Some(Err(Loss::Refused | Loss::Full)));
            assert!(!refused, "{number} runs");
            assert_ne!(sent.lost, Some(Loss::Refused), "{number} runs after all");
            // An attempt from before may still be on its way.
            let gone = sent.deleted.is_some_and(|before| asked > before);
            assert!(!gone, "{number} runs once its delete was answered");
            sent.tried = Tried::Ran;
            last = Some(entry.position);
            ran.push((entry.position, number));
        }
        // The store may refuse a save, after it took one of a part.
        let failed = !ran.is_empty() && self.maybe(|left| &mut left.failures);
        // It may also have taken all of it and said so too late.
        let unheard = failed && self.maybe(|left| &mut left.losses);
        if failed {
            progress.unsaved = last;
        }
        if failed && !unheard {
            ran.truncate(self.choices.pick(ran.len()));
        }
        for &(position, number) in &ran {
            self.sent[number].saved.push(attempt.channel);
            self.settled[grain].insert(attempt.channel, position);
            if !unheard {
                progress.settled = Some(position);
            }
        }
        progress
    }

    /// The channel hears the answer to a request, or that there is none.
    fn tell(&mut self, at: usize) {
        let now = self.now;
        let read_now = matches!(self.pending[at].request, Request::Read(..));
        let clockless = read_now && self.maybe(|left| &mut left.clockless);
        let wall = (!clockless).then_some(EPOCH + now);
        self.hear(at);
        let pending = &mut self.pending[at];
        pending.told = true;
        let reply = pending.reply.clone();
        let reply = reply.filter(|reply| !matches!(reply, Reply::Failed));
        let machine = &mut self.machine;
        match &mut pending.request {
            Request::Identify(number) => {
                let identity = reply.map(|reply| {
                    let Reply::Identity(identity) = reply else {
                        panic!("{reply:?}")
                    };
                    identity
                });
                machine.identified(*number, identity, now);
            }
            Request::List(number, _) => {
                let page = reply.map(|reply| {
                    let Reply::Page(page) = reply else {
                        panic!("{reply:?}")
                    };
                    page
                });
                machine.listed(*number, page, now);
            }
            Request::Append(number, _) => {
                let stored = reply.map_or(Stored::Unknown, |reply| {
                    let Reply::First(first) = reply else {
                        panic!("{reply:?}")
                    };
                    first.map_or(Stored::Nothing, Stored::From)
                });
                machine.appended(*number, stored, now);
            }
            Request::Read(ticket, _) => {
                let ticket = ticket.clone();
                machine.read(ticket, reply.map(read), wall, now);
            }
            Request::Forget(ticket, _) => machine.forgotten(ticket, reply.is_some(), now),
            Request::Attempt(ticket, attempt) => {
                let entries = attempt.entries.iter();
                let messages: Vec<_> = entries.map(|e| (e.position, e.message)).collect();
                let progress = reply.map(|reply| {
                    let Reply::Progress(progress) = reply else {
                        panic!("{reply:?}")
                    };
                    progress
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

    /// Note what the channel learns from the answer that it is about to hear.
    fn hear(&mut self, at: usize) {
        let era = self.era();
        let pending = &self.pending[at];
        if let Request::Find(Some(deletion)) = &pending.request
            && matches!(pending.reply, None | Some(Reply::Failed))
        {
            let deletes = self.deletes.iter_mut();
            for delete in deletes.filter(|it| it.era == era && it.position == deletion.position) {
                delete.unseen = true;
            }
        }
        let Request::Attempt(ticket, attempt) = &pending.request else {
            return;
        };
        let Some(Reply::Progress(Progress {
            settled: Some(settled),
            ..
        })) = pending.reply
        else {
            return;
        };
        if Some(attempt.channel) != self.machine.channel {
            return;
        }
        let mut news = Vec::new();
        for (number, sent) in self.sent.iter_mut().enumerate() {
            let at = sent.at.filter(|&(log, _)| log == attempt.channel);
            let of = sent.grain == usize::from(ticket.line.key[0]);
            let Some((_, position)) = at.filter(|&(_, at)| of && at <= settled) else {
                continue;
            };
            let new = sent.known.replace(era) != Some(era) && sent.told != Some(era);
            // Of what it did not attempt, it cannot tell that it was there.
            if new && attempt.entries.iter().any(|it| it.position == position) {
                news.push(number);
            }
        }
        for watch in self.watches.values_mut() {
            watch.due += usize::from(watch.of.iter().any(|of| news.contains(of)));
        }
    }

    /// Forget the requests that nothing can come of any more.
    fn tidy(&mut self) {
        let late = self.left.late > 0;
        self.pending.retain(|p| {
            let repeats = late
                && p.life == self.life
                && p.reply.is_some()
                && !matches!(p.request, Request::Find(_));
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
                Event::Delete | Event::Crash | Event::Replace | Event::Watch | Event::Unwatch(_)
            )
            && self.choices.pick(8) > 0
        {
            event = events[self.choices.pick(events.len())];
        }
        self.play(event);
        true
    }

    fn play(&mut self, event: Event) {
        self.happened.push(event);
        self.event(event);
        self.settle();
        self.tidy();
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
                    assert_eq!(sent.held, Some(self.era()), "nobody knows of {position}");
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
        let mut deletes = self.deletes.iter();
        let told = deletes.all(|it| it.answer.is_some() || it.era.0 < self.life);
        assert!(told, "a delete has no answer");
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
    {
        let Reply::Logged(logged) = reply else {
            panic!("{reply:?}")
        };
        logged
    }
}

/// Every run of up to `events` events, and then without any failure.
#[rstest]
#[case::nothing_fails(13, Budget { sends: 2, ..Budget::default() })]
#[case::two_stored_at_once(13, Budget { sends: 2, pairs: true, ..Budget::default() })]
#[case::two_stored_at_once_or_refused(13, Budget { sends: 2, failures: 1, pairs: true, ..Budget::default() })]
#[case::one_waits_for_the_next_append(12, Budget { sends: 3, failures: 1, pairs: true, opened: true, ..Budget::default() })]
#[case::a_sender_gives_up_before_its_append(12, Budget { sends: 2, hasty: 1, times: 1, losses: 1, opened: true, ..Budget::default() })]
#[case::answers_lost(14, Budget { sends: 1, losses: 2, ..Budget::default() })]
#[case::answers_late(14, Budget { sends: 1, losses: 1, late: 1, ..Budget::default() })]
#[case::saves_and_appends_refused(13, Budget { sends: 2, failures: 1, ..Budget::default() })]
#[case::crashes(14, Budget { sends: 1, crashes: 1, losses: 1, ..Budget::default() })]
#[case::senders_in_a_hurry(14, Budget { sends: 1, hasty: 1, times: 1, losses: 1, ..Budget::default() })]
#[case::expiry(14, Budget { sends: 1, timed: 1, times: 1, losses: 1, ..Budget::default() })]
#[case::deletes(14, Budget { sends: 1, deletes: 1, losses: 1, ..Budget::default() })]
#[case::deletes_of_one(12, Budget { sends: 1, deletes: 2, opened: true, ..Budget::default() })]
#[case::a_delete_and_answers_lost(14, Budget { sends: 1, deletes: 1, losses: 2, opened: true, ..Budget::default() })]
#[case::a_delete_in_a_hurry(14, Budget { sends: 1, hasty: 1, deletes: 1, times: 1, opened: true, ..Budget::default() })]
#[case::a_drain_and_a_delete(12, Budget { sends: 1, deletes: 1, watches: 1, opened: true, ..Budget::default() })]
#[case::late_answers_after_a_crash(16, Budget { sends: 1, crashes: 1, losses: 1, late: 1, ..Budget::default() })]
#[case::saved_unheard(14, Budget { sends: 1, failures: 1, losses: 1, opened: true, ..Budget::default() })]
#[case::no_clock(14, Budget { sends: 1, timed: 1, clockless: 1, times: 1, opened: true, ..Budget::default() })]
#[case::held(14, Budget { sends: 1, stuck: 1, deletes: 1, crashes: 1, ..Budget::default() })]
#[case::expiry_and_a_crash(14, Budget { sends: 1, timed: 1, times: 1, crashes: 1, ..Budget::default() })]
#[case::a_delete_and_a_crash(14, Budget { sends: 1, deletes: 1, crashes: 1, ..Budget::default() })]
#[case::two_of_a_grain_and_a_crash(14, Budget { sends: 2, crashes: 1, ..Budget::default() })]
#[case::log_replaced(14, Budget { sends: 2, replaced: 1, losses: 1, opened: true, ..Budget::default() })]
#[case::log_replaced_between_messages(14, Budget { sends: 1, replaced: 1, times: 1, opened: true, ..Budget::default() })]
#[case::log_replaced_as_its_lines_are_read(14, Budget { sends: 1, crashes: 1, replaced: 1, ..Budget::default() })]
#[case::log_replaced_twice(12, Budget { sends: 1, replaced: 2, opened: true, ..Budget::default() })]
#[case::a_read_fails_as_it_stores(14, Budget { sends: 2, losses: 2, opened: true, ..Budget::default() })]
#[case::log_replaced_as_it_stores_two(14, Budget { sends: 2, replaced: 1, losses: 1, pairs: true, opened: true, ..Budget::default() })]
#[case::log_replaced_and_a_delete(12, Budget { sends: 1, deletes: 1, replaced: 1, losses: 1, opened: true, ..Budget::default() })]
#[case::drains(12, Budget { sends: 2, watches: 1, opened: true, ..Budget::default() })]
#[case::drains_dropped(12, Budget { sends: 1, watches: 2, unwatched: 1, opened: true, ..Budget::default() })]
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
        replaced: 2,
        watches: 3,
        unwatched: 1,
        clockless: 2,
        times: 12,
        opened: false,
        pairs: true,
    };
    for seed in 0..10_000_u128 {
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

/// The log forgot the first of two messages for a grain, and before the channel
/// hears so, another takes its place that has the second one at that position.
/// Whoever wants the position deleted then means the first one still.
#[test]
fn a_deletion_is_joined_after_its_position_went_to_another_message() {
    let choices = |taken| Choices::Script { taken, at: 0 };
    let budget = Budget {
        sends: 2,
        deletes: 2,
        losses: 1,
        replaced: 1,
        opened: true,
        ..Budget::default()
    };
    let mut world = World::new(choices(Vec::new()), budget);
    let stored_and_read = [Event::Do(0), Event::Tell(0), Event::Do(0), Event::Tell(0)];
    let next_stored = [Event::Send(0), Event::Do(1), Event::Tell(1)];
    let deleted = [Event::Delete, Event::Do(1), Event::Tell(1)];
    // The line has nothing else to do once its attempt is lost.
    let forgotten = [Event::Vanish(0), Event::Do(0)];
    world.play(Event::Send(0));
    let events = stored_and_read.into_iter().chain(next_stored);
    for event in events.chain(deleted).chain(forgotten) {
        world.play(event);
    }
    assert!(!world.log.entries.contains_key(&0), "it is not forgotten");
    // The other way round.
    world.choices = choices(vec![(3, 4)]);
    world.play(Event::Replace);
    assert_eq!(world.log.entries.get(&0).map(number), Some(1));
    world.choices = choices(Vec::new());
    world.play(Event::Delete);
    world.play(Event::Tell(0));
    let answers = world.deletes.iter().map(|delete| delete.answer);
    assert!(answers.eq([Some(Ok(true)); 2]));
    world.finish();
}

/// The first request came before there was anything at the position.
#[test]
fn a_deletion_is_joined_after_one_of_its_position_was_refused() {
    let choices = Choices::Script {
        taken: Vec::new(),
        at: 0,
    };
    let budget = Budget {
        sends: 1,
        deletes: 3,
        opened: true,
        ..Budget::default()
    };
    let mut world = World::new(choices, budget);
    let stored = [Event::Send(0), Event::Do(0), Event::Tell(0)];
    // The read of the message is pending as well.
    let found = [Event::Do(1), Event::Tell(1)];
    world.play(Event::Delete);
    for event in stored.into_iter().chain([Event::Delete; 2]).chain(found) {
        world.play(event);
    }
    world.finish();
    let answers = world.deletes.iter().map(|delete| delete.answer);
    let deleted = Some(Ok(true));
    assert!(answers.eq([Some(Err(Loss::Refused)), deleted, deleted]));
}

/// Everything the channel wants done at the start.
fn steps(machine: &mut Machine<usize, ()>) -> Vec<Step<usize, ()>> {
    steps_at(machine, Duration::ZERO)
}

fn steps_at(machine: &mut Machine<usize, ()>, now: Duration) -> Vec<Step<usize, ()>> {
    core::iter::from_fn(|| machine.next(now)).collect()
}

/// The channel opens the log `number`, which is empty.
fn open(machine: &mut Machine<usize, ()>, number: u8) -> Vec<Step<usize, ()>> {
    let now = Duration::ZERO;
    let asked = steps(machine);
    let Some(Step::Do(Order::Identify(question))) = asked.last() else {
        panic!("{asked:?}");
    };
    let channel = ChannelId::from_bytes([number; 16]);
    let newest = None;
    machine.identified(*question, Some(Identity { channel, newest }), now);
    let listing = steps(machine);
    let Some(Step::Do(Order::List(question, _))) = listing.last() else {
        panic!("{listing:?}");
    };
    let (lines, next) = (Vec::new(), None);
    machine.listed(*question, Some(LinePage { lines, next }), now);
    listing
}

/// A message of so many bytes comes in, whose sender waits until `until`.
fn arrive(machine: &mut Machine<usize, ()>, number: usize, size: usize, until: Duration) {
    let message = Unsettled {
        line: line(0),
        message: fingerprint(number),
        payload: vec![0; size],
        expires: None,
    };
    machine.send(message, until, number);
}

/// The messages that the log is to store in one of these steps, and the number
/// of that request.
fn append(steps: &[Step<usize, ()>]) -> Option<(u64, Vec<Fingerprint>)> {
    steps.iter().find_map(|step| {
        let Step::Do(Order::Append(batch, messages)) = step else {
            return None;
        };
        Some((*batch, messages.iter().map(|it| it.message).collect()))
    })
}

/// Sends a message, up to the request to store it.
fn send(machine: &mut Machine<usize, ()>, number: usize) -> (u64, Vec<Unsettled>) {
    arrive(machine, number, 0, SECOND);
    match steps(machine).pop() {
        Some(Step::Do(Order::Append(batch, messages))) => (batch, messages),
        other => panic!("{other:?}"),
    }
}

/// The messages wait as the channel opens its log, and then go to it in the
/// order they came in, as many at once as the settings allow: `parts` says how
/// many that is each time.
#[rstest]
#[case::by_number(Capacity::from_const(2), Capacity::from_const(100), &[1, 1, 1, 1, 1], &[2, 2, 1])]
#[case::by_number_at_any_size(Capacity::from_const(2), Capacity::Unbounded, &[9, 1, 1, 1, 1], &[2, 2, 1])]
#[case::by_size(Capacity::from_const(100), Capacity::from_const(4), &[1, 3, 1, 4], &[2, 1, 1])]
#[case::by_size_in_any_number(Capacity::Unbounded, Capacity::from_const(4), &[1, 3, 1, 4], &[2, 1, 1])]
#[case::all_at_once(Capacity::Unbounded, Capacity::Unbounded, &[9, 1, 0, 100, 1], &[5])]
#[case::a_large_one_first(Capacity::from_const(100), Capacity::from_const(4), &[9, 1, 1], &[1, 2])]
#[case::a_large_one_between(Capacity::from_const(100), Capacity::from_const(4), &[1, 9, 1], &[1, 1, 1])]
fn what_waits_is_stored_in_order_and_in_parts(
    #[case] append_entries: Capacity,
    #[case] append_bytes: Capacity,
    #[case] sizes: &[usize],
    #[case] parts: &[usize],
) {
    let now = Duration::ZERO;
    let config = ReplayConfig {
        append_entries,
        append_bytes,
        ..ReplayConfig::default()
    };
    let mut machine = Machine::new(config, Seed::from_bytes([0; 16]));
    for (number, &size) in sizes.iter().enumerate() {
        arrive(&mut machine, number, size, SECOND);
    }
    open(&mut machine, 1);
    let mut asked = steps(&mut machine);
    let mut stored = 0;
    for part in parts {
        let numbers = stored..stored + part;
        stored += part;
        let (batch, messages) = append(&asked).expect("something waits");
        let expected: Vec<_> = numbers.clone().map(fingerprint).collect();
        assert_eq!(messages, expected);
        let first = u64::try_from(numbers.start).unwrap();
        machine.appended(batch, Stored::From(first), now);
        asked = steps(&mut machine);
        for number in numbers {
            assert!(asked.contains(&Step::Answer(number, Ok(()))), "{asked:?}");
        }
    }
    assert_eq!((stored, append(&asked)), (sizes.len(), None));
}

/// Two messages wait, which the log is asked to store one after the other.
fn one_by_one(first: Duration, second: Duration) -> (Machine<usize, ()>, u64) {
    let mut machine = machine(config(1), 0);
    arrive(&mut machine, 0, 0, first);
    arrive(&mut machine, 1, 0, second);
    open(&mut machine, 1);
    let asked = append(&steps(&mut machine));
    let (batch, messages) = asked.expect("two wait");
    assert_eq!(messages, [fingerprint(0)]);
    (machine, batch)
}

#[test]
fn only_a_message_without_room_is_refused_as_full() {
    let mut machine = machine(config(1), 0);
    for number in 0..=LINE {
        arrive(&mut machine, number, 0, SECOND);
    }
    let answers = |asked: Vec<Step<usize, ()>>| -> Vec<_> {
        let mut answers = Vec::new();
        for step in asked {
            if let Step::Answer(number, answer) = step {
                answers.push((number, answer));
            }
        }
        answers
    };
    assert_eq!(answers(steps(&mut machine)), [(LINE, Err(Loss::Full))]);
    let late = answers(steps_at(&mut machine, SECOND));
    assert_eq!(late, [0, 1, 2].map(|number| (number, Err(Loss::Refused))));
}

#[test]
fn an_append_that_failed_refuses_no_message_that_still_waits() {
    let now = Duration::ZERO;
    let (mut machine, batch) = one_by_one(SECOND, SECOND);
    machine.appended(batch, Stored::Nothing, now);
    let asked = steps(&mut machine);
    let (batch, messages) = append(&asked).expect("one waits");
    assert_eq!(messages, [fingerprint(1)]);
    assert_eq!(asked[0], Step::Answer(0, Err(Loss::Refused)));
    assert_eq!(asked.len(), 2);
    machine.appended(batch, Stored::From(0), now);
    let asked = steps(&mut machine);
    assert!(asked.contains(&Step::Answer(1, Ok(()))), "{asked:?}");
}

#[test]
fn a_message_that_waits_for_a_later_append_is_refused_once_its_time_is_over() {
    let (mut machine, batch) = one_by_one(2 * SECOND, SECOND);
    assert_eq!(machine.wake_at(), Some(SECOND));
    let asked = steps_at(&mut machine, SECOND);
    assert_eq!(asked, [Step::Answer(1, Err(Loss::Refused))]);
    machine.appended(batch, Stored::From(0), SECOND);
    let asked = steps_at(&mut machine, SECOND);
    assert!(asked.contains(&Step::Answer(0, Ok(()))), "{asked:?}");
    assert_eq!(append(&asked), None);
}

/// Positions and the numbers of steps start again with another log, so that
/// what was asked about the one before could be taken for an answer on it.
#[test]
fn an_answer_about_the_log_before_is_dropped() {
    let now = Duration::ZERO;
    let mut machine = Machine::new(ReplayConfig::default(), Seed::from_bytes([0; 16]));
    open(&mut machine, 1);
    let (batch, _) = send(&mut machine, 0);
    machine.appended(batch, Stored::From(0), now);
    machine.delete(line(0), 0, SECOND, ());
    let mut asked = steps(&mut machine);
    let find = asked
        .iter()
        .position(|step| matches!(step, Step::Do(Order::Find(_))));
    let Step::Do(Order::Find(deletion)) = asked.remove(find.unwrap()) else {
        unreachable!()
    };
    // The log is replaced while it is asked to store the next one.
    let (batch, _) = send(&mut machine, 1);
    machine.appended(batch, Stored::Unknown, now);
    let asked = open(&mut machine, 2);
    assert!(
        asked.contains(&Step::Deleted((), Err(Loss::Lost))),
        "{asked:?}"
    );
    assert!(
        asked.contains(&Step::Answer(1, Err(Loss::Lost))),
        "{asked:?}"
    );
    let (batch, messages) = send(&mut machine, 2);
    machine.appended(batch, Stored::From(0), now);

    let entry = [logged((0, &messages[0]))];
    let before = |ticket: &Ticket| Ticket {
        log: ticket.log - 1,
        ..ticket.clone()
    };
    let asked = steps(&mut machine);
    let Some(Step::Do(Order::Read(ticket, _))) = asked.last() else {
        panic!("{asked:?}");
    };
    machine.found(deletion, Some(&entry), now);
    assert_eq!(steps(&mut machine), []);
    machine.read(before(ticket), Some(entry.to_vec()), None, now);
    assert_eq!(steps(&mut machine), []);
    machine.read(ticket.clone(), Some(entry.to_vec()), None, now);
    let asked = steps(&mut machine);
    let [Step::Do(Order::Attempt(ticket, _))] = &asked[..] else {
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
    let [Step::Do(Order::Forget(ticket, _))] = &asked[..] else {
        panic!("{asked:?}");
    };
    machine.forgotten(&before(ticket), true, now);
    assert!(!machine.schedule.is_empty());
    machine.forgotten(ticket, true, now);
    assert!(machine.schedule.is_empty());
}

/// Has the first message stored, up to the request to read it.
fn store_one(machine: &mut Machine<usize, ()>) -> (Ticket, Logged) {
    let (batch, messages) = send(machine, 0);
    machine.appended(batch, Stored::From(0), Duration::ZERO);
    let Some(Step::Do(Order::Read(ticket, _))) = steps(machine).pop() else {
        panic!("it is not read");
    };
    (ticket, logged((0, &messages[0])))
}

/// The questions to the log which it is, in these steps.
fn questions(steps: &[Step<usize, ()>]) -> Vec<u64> {
    let questions = steps.iter().filter_map(|step| {
        let Step::Do(Order::Identify(number)) = step else {
            return None;
        };
        Some(*number)
    });
    questions.collect()
}

/// The answer of the log that [`open`] calls `number`.
fn identity(number: u8, newest: Option<u64>) -> Identity {
    let channel = ChannelId::from_bytes([number; 16]);
    Identity { channel, newest }
}

#[derive(Debug, Clone, Copy)]
enum Failing {
    Read,
    Clock,
    Forget,
    Find,
}

#[rstest]
#[case::a_read(Failing::Read, 1)]
#[case::the_clock_and_not_the_log(Failing::Clock, 0)]
#[case::to_forget(Failing::Forget, 1)]
#[case::to_find_what_is_deleted(Failing::Find, 1)]
fn a_log_that_fails_a_request_is_asked_once_which_it_is(
    #[case] failing: Failing,
    #[case] times: usize,
) {
    let now = Duration::ZERO;
    let mut machine = machine(config(1), 0);
    open(&mut machine, 1);
    let (ticket, mut entry) = store_one(&mut machine);
    match failing {
        Failing::Read => machine.read(ticket, None, Some(EPOCH), now),
        Failing::Clock => {
            entry.expires = Some(EPOCH);
            machine.read(ticket, Some(vec![entry]), None, now);
        }
        Failing::Forget => {
            machine.read(ticket, Some(vec![entry]), Some(EPOCH), now);
            let Some(Step::Do(Order::Attempt(ticket, _))) = steps(&mut machine).pop() else {
                panic!("it is not attempted");
            };
            let progress = Progress {
                settled: Some(0),
                ..Progress::default()
            };
            machine.attempted(&ticket, &[(0, fingerprint(0))], Some(&progress), now);
            let Some(Step::Do(Order::Forget(ticket, _))) = steps(&mut machine).pop() else {
                panic!("it is not forgotten");
            };
            machine.forgotten(&ticket, false, now);
        }
        Failing::Find => {
            machine.delete(line(0), 0, SECOND, ());
            let Some(Step::Do(Order::Find(deletion))) = steps(&mut machine).pop() else {
                panic!("it is not looked for");
            };
            machine.found(deletion, None, now);
        }
    }
    assert_eq!(questions(&steps(&mut machine)).len(), times);
}

/// Two grains have a message stored. The first one's is attempted, and the
/// read of the other's fails, so that the log is asked which it is.
fn doubted() -> (Machine<usize, ()>, Ticket, u64) {
    let now = Duration::ZERO;
    let mut machine = machine(config(1), 0);
    open(&mut machine, 1);
    let (first, entry) = store_one(&mut machine);
    machine.read(first, Some(vec![entry]), Some(EPOCH), now);
    let Some(Step::Do(Order::Attempt(attempt, _))) = steps(&mut machine).pop() else {
        panic!("it is not attempted");
    };
    let message = Unsettled {
        line: line(1),
        message: fingerprint(1),
        payload: Vec::new(),
        expires: None,
    };
    machine.send(message, SECOND, 1);
    let (batch, _) = append(&steps(&mut machine)).expect("one waits");
    machine.appended(batch, Stored::From(1), now);
    let Some(Step::Do(Order::Read(second, _))) = steps(&mut machine).pop() else {
        panic!("it is not read");
    };
    machine.read(second, None, Some(EPOCH), now);
    let asked = steps(&mut machine);
    let [Step::Do(Order::Identify(question))] = asked[..] else {
        panic!("{asked:?}");
    };
    (machine, attempt, question)
}

/// Another log would serve again from the moment it was asked, and may have
/// other messages at the same positions.
#[test]
fn a_log_is_sent_nothing_until_it_said_which_it_is() {
    let (mut machine, attempt, question) = doubted();
    let progress = Progress {
        settled: Some(0),
        ..Progress::default()
    };
    let ran = [(0, fingerprint(0))];
    machine.attempted(&attempt, &ran, Some(&progress), Duration::ZERO);
    // By then the other line is due to be read again.
    let now = 2 * SECOND;
    assert_eq!(steps_at(&mut machine, now), []);
    assert_eq!(machine.wake_at(), None);

    machine.identified(question, Some(identity(1, Some(1))), now);
    let asked = steps_at(&mut machine, now);
    let forgets =
        |step: &Step<_, _>| matches!(step, Step::Do(Order::Forget(it, _)) if it.line == line(0));
    let reads =
        |step: &Step<_, _>| matches!(step, Step::Do(Order::Read(it, _)) if it.line == line(1));
    assert!(asked.iter().any(forgets), "{asked:?}");
    assert!(asked.iter().any(reads), "{asked:?}");
}

#[test]
fn nothing_is_deleted_until_the_log_said_which_it_is() {
    let now = Duration::ZERO;
    let (mut machine, _, question) = doubted();
    machine.delete(line(0), 0, SECOND, ());
    let refused = Step::Deleted((), Err(Loss::Refused));
    assert_eq!(steps(&mut machine), [refused]);
    machine.identified(question, Some(identity(1, Some(1))), now);
    machine.delete(line(0), 0, SECOND, ());
    let asked = steps(&mut machine);
    let found = |step: &Step<_, _>| matches!(step, Step::Do(Order::Find(_)));
    assert!(asked.iter().any(found), "{asked:?}");
}

/// Whoever asks for a deletion that is under way hears what comes of it.
#[test]
fn a_deletion_under_way_is_joined_while_the_log_is_in_doubt() {
    let now = Duration::ZERO;
    let mut machine = machine(config(1), 0);
    open(&mut machine, 1);
    let (ticket, entry) = store_one(&mut machine);
    machine.delete(line(0), 0, SECOND, ());
    let Some(Step::Do(Order::Find(deletion))) = steps(&mut machine).pop() else {
        panic!("it is not looked for");
    };
    machine.found(deletion, Some(&[entry]), now);
    machine.read(ticket, None, Some(EPOCH), now);
    assert_eq!(questions(&steps(&mut machine)).len(), 1);
    machine.delete(line(0), 0, 2 * SECOND, ());
    assert_eq!(steps(&mut machine), []);
    let lost = Step::Deleted((), Err(Loss::Lost));
    assert_eq!(steps_at(&mut machine, SECOND), [lost]);
    assert_eq!(machine.wake_at(), Some(2 * SECOND));
}

/// The log fails every read and says each time that it is the same.
#[test]
fn lines_that_cannot_be_read_hold_up_no_append_and_ask_with_pauses() {
    let config = ReplayConfig {
        retry_every: SECOND,
        ..ReplayConfig::default()
    };
    let mut machine = machine(config, 0);
    open(&mut machine, 1);
    let mut asked = Vec::new();
    for number in 0..40_u32 {
        let now = number * SECOND / 4;
        let grain = usize::try_from(number).unwrap();
        let message = Unsettled {
            line: line(grain),
            message: fingerprint(grain),
            payload: Vec::new(),
            expires: None,
        };
        machine.send(message, now + SECOND, grain);
        let mut stored = false;
        while let Some(step) = machine.next(now) {
            let order = match step {
                Step::Do(order) => order,
                Step::Answer(of, answer) => {
                    assert_eq!((of, answer), (grain, Ok(())));
                    continue;
                }
                Step::Deleted(..)
                | Step::Replaced(_)
                | Step::Lost { .. }
                | Step::Settled(_)
                | Step::Over(_) => panic!("{step:?}"),
            };
            match order {
                Order::Identify(question) => {
                    asked.push(now);
                    let newest = u64::from(number).checked_sub(1);
                    let newest = if stored { Some(number.into()) } else { newest };
                    machine.identified(question, Some(identity(1, newest)), now);
                }
                Order::Append(batch, _) => {
                    machine.appended(batch, Stored::From(number.into()), now);
                    stored = true;
                }
                Order::Read(ticket, _) => machine.read(ticket, None, Some(EPOCH), now),
                Order::List(..) | Order::Forget(..) | Order::Attempt(..) | Order::Find(_) => {
                    panic!("{order:?}")
                }
            }
        }
        assert!(stored, "{number} waits");
    }
    assert!(asked.len() > 2, "{asked:?}");
    let pauses = asked.windows(2).map(|pair| pair[1].saturating_sub(pair[0]));
    assert!(pauses.min() >= Some(SECOND), "{asked:?}");
}

/// A read fails while the log stores a message, whose fate then comes twice.
#[rstest]
#[case::the_append_is_answered_first(true)]
#[case::the_question_is_answered_first(false)]
fn a_batch_that_is_out_as_a_read_fails_is_decided_once(#[case] append_first: bool) {
    let now = Duration::ZERO;
    let mut machine = machine(config(1), 0);
    open(&mut machine, 1);
    let (ticket, _) = store_one(&mut machine);
    let (batch, _) = send(&mut machine, 1);
    machine.read(ticket, None, Some(EPOCH), now);
    let question = questions(&steps(&mut machine))[0];
    // It is not known yet which log would store this one.
    arrive(&mut machine, 2, 0, SECOND);
    assert_eq!(append(&steps(&mut machine)), None);

    let same = Some(identity(1, Some(1)));
    let (first, second) = if append_first {
        machine.appended(batch, Stored::From(1), now);
        let first = steps(&mut machine);
        machine.identified(question, same, now);
        (first, steps(&mut machine))
    } else {
        machine.identified(question, same, now);
        let first = steps(&mut machine);
        machine.appended(batch, Stored::Nothing, now);
        (first, steps(&mut machine))
    };
    assert!(first.contains(&Step::Answer(1, Ok(()))), "{first:?}");
    let mut answers = second.iter();
    let twice = answers.any(|step| matches!(step, Step::Answer(..)));
    assert!(!twice, "{second:?}");
    let next = append(&first).or_else(|| append(&second));
    let (_, messages) = next.expect("one waits");
    assert_eq!(messages, [fingerprint(2)]);
}

/// Where the log is asked to go on listing its lines.
fn listing(steps: &[Step<usize, ()>]) -> (u64, Option<Line>) {
    match steps.last() {
        Some(Step::Do(Order::List(question, lines))) => (*question, lines.after.clone()),
        _ => panic!("{steps:?}"),
    }
}

#[test]
fn a_page_that_failed_is_asked_for_again_unless_the_log_is_another() {
    let mut machine = machine(config(1), 0);
    let question = questions(&steps(&mut machine))[0];
    machine.identified(question, Some(identity(1, Some(5))), Duration::ZERO);
    let (question, _) = listing(&steps(&mut machine));
    let page = LinePage {
        lines: Vec::new(),
        next: Some(line(0)),
    };
    machine.listed(question, Some(page), Duration::ZERO);

    let mut now = Duration::ZERO;
    for pause in [SECOND, 2 * SECOND] {
        let (question, after) = listing(&steps_at(&mut machine, now));
        assert_eq!(after, Some(line(0)));
        machine.listed(question, None, now);
        assert_eq!(steps_at(&mut machine, now), []);
        now += pause;
        assert_eq!(machine.wake_at(), Some(now));
        let question = questions(&steps_at(&mut machine, now))[0];
        machine.identified(question, Some(identity(1, Some(5))), now);
    }

    let (question, _) = listing(&steps_at(&mut machine, now));
    machine.listed(question, None, now);
    now += 4 * SECOND;
    let question = questions(&steps_at(&mut machine, now))[0];
    machine.identified(question, Some(identity(2, None)), now);
    let asked = steps_at(&mut machine, now);
    let channel = ChannelId::from_bytes([2; 16]);
    assert_eq!(asked[0], Step::Replaced(channel));
    assert_eq!(listing(&asked).1, None);
}

/// A drain also waits until the log forgot what was deleted, and meanwhile
/// newer messages for the same grain settle, which are not its own.
#[test]
fn a_drain_hears_of_nothing_that_came_after_it() {
    let now = Duration::ZERO;
    let mut machine = Machine::new(ReplayConfig::default(), Seed::from_bytes([0; 16]));
    open(&mut machine, 1);
    let mut entries = Vec::new();
    let mut read = None;
    for (number, position) in [(0, 0), (1, 1)] {
        let (batch, messages) = send(&mut machine, number);
        entries.push(logged((position, &messages[0])));
        machine.appended(batch, Stored::From(position), now);
        if number == 0 {
            machine.watch(7);
            read = steps(&mut machine).pop();
        }
    }
    let Some(Step::Do(Order::Read(ticket, _))) = read else {
        panic!("{read:?}");
    };
    machine.read(ticket, Some(entries.clone()), None, now);
    let attempt = steps(&mut machine).pop();
    let Some(Step::Do(Order::Attempt(ticket, attempt))) = attempt else {
        panic!("{attempt:?}");
    };
    assert_eq!(attempt.entries.len(), 2);
    machine.delete(line(0), 0, SECOND, ());
    let find = steps(&mut machine).pop();
    let Some(Step::Do(Order::Find(deletion))) = find else {
        panic!("{find:?}");
    };
    machine.found(deletion, Some(&entries), now);
    let progress = Progress {
        settled: Some(1),
        ..Progress::default()
    };
    let ran = [(0, fingerprint(0)), (1, fingerprint(1))];
    machine.attempted(&ticket, &ran, Some(&progress), now);
    let mut asked = steps(&mut machine);
    assert!(!asked.contains(&Step::Settled(7)), "{asked:?}");
    assert!(!asked.contains(&Step::Over(7)), "{asked:?}");
    assert_eq!(machine.kept(), 1);
    let Some(Step::Do(Order::Forget(ticket, _))) = asked.pop() else {
        panic!("{asked:?}");
    };
    machine.forgotten(&ticket, true, now);
    let asked = steps(&mut machine);
    assert_eq!(asked, [Step::Deleted((), Ok(true)), Step::Over(7)]);
}

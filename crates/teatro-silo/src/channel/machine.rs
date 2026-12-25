//! What a persistent channel does next, without doing any of it.
//!
//! See [`Machine`].

use alloc::boxed::Box;
use alloc::collections::BTreeMap;
use alloc::collections::BTreeSet;
use alloc::collections::VecDeque;
use alloc::vec;
use alloc::vec::Vec;
use core::mem;
use core::num::NonZeroUsize;
use core::ops::RangeInclusive;
use core::time::Duration;

use hashbrown::HashSet;
use teatro::ChannelId;
use teatro::runtime::Fingerprint;
use teatro::system::Attempt;
use teatro::system::Entry;
use teatro::system::Identity;
use teatro::system::Line;
use teatro::system::LinePage;
use teatro::system::Lines;
use teatro::system::Logged;
use teatro::system::Loss;
use teatro::system::Progress;
use teatro::system::Read;
use teatro::system::Unsettled;

use crate::config::ReplayConfig;
use crate::pace::Pace;
use crate::schedule;
use crate::schedule::Ran;
use crate::schedule::Schedule;
use crate::schedule::Work;
use crate::seed::Domain;
use crate::seed::Seed;

/// What the log or a grain is to do, and which method hears how that went.
#[derive(Debug, PartialEq, Eq)]
pub(crate) enum Order {
    /// Ask the log which it is, then tell [`Machine::identified`].
    Identify(u64),
    /// Ask the log for a page of its lines, then tell [`Machine::listed`].
    List(u64, Lines),
    /// Have the log store messages, then tell [`Machine::appended`].
    Append(u64, Vec<Unsettled>),
    /// Read entries of a line, then tell [`Machine::read`].
    Read(Ticket, Read),
    /// Drop these entries of the line, then tell [`Machine::forgotten`].
    Forget(Ticket, RangeInclusive<u64>),
    /// Have the grain of the line run these entries, then tell
    /// [`Machine::attempted`].
    Attempt(Ticket, Attempt<Vec<u8>>),
    /// Read the entry at this position, then tell [`Machine::found`].
    Find(Deletion),
}

/// What the log did with a batch.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Stored {
    /// It stored the messages one after the other, from this position on.
    From(u64),
    Nothing,
    /// It did not answer in time.
    Unknown,
}

/// What the channel is to do. `S` is where the sender of a message waits for
/// its answer, and `D` where whoever deletes an entry does.
#[derive(Debug, PartialEq, Eq)]
pub(crate) enum Step<S, D> {
    /// Have the log or a grain do this.
    Do(Order),
    /// Tell a sender what became of its message: [`Loss::Full`] when there was
    /// no room for it, and [`Loss::Refused`] when it was not stored for any
    /// other reason.
    Answer(S, Result<(), Loss>),
    /// Tell whoever asked whether the entry was deleted: the log forgot it, or
    /// had none to delete. With [`Loss::Refused`] nothing was done, and with
    /// [`Loss::Lost`] nobody knows yet, or ever.
    Deleted(D, Result<bool, Loss>),
    /// Tell the operator that the channel has another log now, this one: what
    /// the one before still had may be gone, and only the log knew of it.
    Replaced(ChannelId),
    /// Tell the silo of a message that was stored, and is lost or held.
    Lost {
        line: Line,
        /// Where the log keeps it, or did.
        position: u64,
        message: Fingerprint,
        loss: Loss,
    },
    /// An answer settled at least one entry that this [watch](Machine::watch)
    /// waits for. It is told once for each such answer, not for each entry.
    Settled(u64),
    /// No entry that this watch waits for is left.
    Over(u64),
}

/// Which step for a line an answer belongs to.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct Ticket {
    pub(crate) line: Line,
    /// Tells the step from every other for this log.
    number: u64,
    /// Which log it was for: the channel may have found another since.
    log: u64,
}

/// An entry to delete.
#[derive(Debug, PartialEq, Eq)]
pub(crate) struct Deletion {
    pub(crate) line: Line,
    pub(crate) position: u64,
    log: u64,
}

impl Deletion {
    /// What finds the entry in the log.
    pub(crate) fn read(&self) -> Read {
        Read {
            line: self.line.clone(),
            from: self.position,
            entries: NonZeroUsize::MIN,
            bytes: 0,
        }
    }
}

/// An entry on its way out, and who waits for that.
#[derive(Debug)]
struct Deleting<D> {
    line: Line,
    position: u64,
    /// Whether it was found, and is only to be forgotten.
    found: bool,
    /// The last step that has the log forget it.
    forget: Option<u64>,
    /// Who still waits, and until when.
    askers: Vec<(Duration, D)>,
}

impl<D> Deleting<D> {
    fn is(&self, line: &Line, position: u64) -> bool {
        self.position == position && self.line == *line
    }
}

/// How far the channel is with its log. It waits for a [`Question`] in any but
/// `Serving`, where one may be due later.
#[derive(Debug)]
enum State {
    /// It asks which log it is.
    Opening,
    /// It reads which lines the log has, page by page.
    Listing {
        /// Where the last page ended.
        after: Option<Line>,
        found: Box<Schedule<Line>>,
        /// It gave no answer: it asks which log it is before it goes on.
        unsure: bool,
    },
    Serving,
    /// The log failed at something: it asks again which log it is, as it may
    /// be another. If it was to store a batch, the newest position tells
    /// whether it did. Nothing else is sent to it meanwhile.
    InDoubt,
}

/// The question to the log on which everything waits.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Question {
    None,
    /// To be asked then.
    Due(Duration),
    Asked(u64),
}

/// A message that the log was not asked to store yet.
#[derive(Debug)]
struct Waiting<S> {
    message: Unsettled,
    until: Duration,
    sender: S,
}

/// The messages that the log was asked to store.
#[derive(Debug)]
struct Batch<S> {
    number: u64,
    /// The line of each, in the order of their positions, and the number under
    /// which its sender waits.
    lines: Vec<(u64, Line)>,
    /// Who still waits, and until when.
    senders: BTreeMap<u64, (Duration, S)>,
}

/// Somebody waits for the entries stored when it asked.
#[derive(Debug, Default)]
struct Watch {
    /// The lines that still have one of them.
    lines: HashSet<Line>,
    /// The highest position of them.
    through: u64,
    /// Whether the batch, whose fate is not known, counts too.
    batch: bool,
}

/// A persistent channel without its grain: it is told what happened and at what
/// time, and [`next`](Self::next) says what to do. When an attempt is due, a
/// [`Schedule`] decides; this adds what the schedule leaves to the channel: the
/// messages themselves, storing them, their senders, and the log's identity.
///
/// It takes no message to the log before it read every line of it, since the
/// new entry could otherwise overtake older ones of its grain. **It asks the
/// log to store one batch at a time**, and messages that come meanwhile share
/// the next ones, so that the newest position tells whether an unanswered batch
/// was stored.
///
/// Each step that names a method is followed by one call of it, with `None`
/// when there was no answer in time. Answers may come in any order, also late
/// or twice: what no longer matters is ignored.
#[derive(Debug)]
pub(crate) struct Machine<S, D> {
    config: ReplayConfig,
    seed: Seed,
    state: State,
    question: Question,
    /// How long to wait before the log is asked again.
    pace: Pace,
    /// Until then a failed read or the like is not worth a question, as the
    /// log just said that it is the same.
    calm_until: Duration,
    /// The log, once it told.
    channel: Option<ChannelId>,
    /// The highest position the log is known to have given out.
    newest: Option<u64>,
    /// How many logs the channel had.
    log: u64,
    /// Before the lines were read, it only counts those who wait.
    schedule: Schedule<Line>,
    /// In the order they came in.
    waiting: BTreeMap<u64, Waiting<S>>,
    batch: Option<Batch<S>>,
    /// When the time of each sender that waits is over.
    ends: BTreeSet<(Duration, u64)>,
    /// The entries somebody wants deleted, until the log forgot them.
    deleting: Vec<Deleting<D>>,
    watches: BTreeMap<u64, Watch>,
    steps: VecDeque<Step<S, D>>,
    /// The number of the next question, message or batch.
    next: u64,
}

impl<S, D> Machine<S, D> {
    /// A channel that did not ask its log for anything yet.
    pub(crate) fn new(config: ReplayConfig, seed: Seed) -> Self {
        let ReplayConfig {
            retry_every: every,
            retry_max: max,
            retry_jitter: jitter,
            ..
        } = config;
        Self {
            config,
            seed,
            state: State::Opening,
            question: Question::Due(Duration::ZERO),
            pace: Pace::new(every, max, jitter, seed.draws(Domain::Pace).draw()),
            calm_until: Duration::ZERO,
            channel: None,
            newest: None,
            log: 0,
            schedule: schedule(&config, seed, 0, None),
            waiting: BTreeMap::new(),
            batch: None,
            ends: BTreeSet::new(),
            deleting: Vec::new(),
            watches: BTreeMap::new(),
            steps: VecDeque::new(),
            next: 0,
        }
    }

    /// Take `message` in, whose `sender` waits for an answer until `until`. It
    /// is answered by then in any case.
    pub(crate) fn send(&mut self, message: Unsettled, until: Duration, sender: S) {
        if self.schedule.reserve(&message.line).is_err() {
            let refused = Err(Loss::Full);
            return self.steps.push_back(Step::Answer(sender, refused));
        }
        let number = self.number();
        self.ends.insert((until, number));
        let waiting = Waiting {
            message,
            until,
            sender,
        };
        self.waiting.insert(number, waiting);
    }

    /// Delete the entry of `line` at `position`. The `asker` hears of it once
    /// the log forgot it, or at `until`, though it is deleted after that all
    /// the same. All who ask meanwhile hear the same. Otherwise nothing is done
    /// while the lines of the log are not all read or it is asked which it is,
    /// nor for a position that it is not known to have given out: an entry may
    /// be there that nobody finds yet.
    pub(crate) fn delete(&mut self, line: Line, position: u64, until: Duration, asker: D) {
        let mut deleting = self.deleting.iter_mut();
        if let Some(deleting) = deleting.find(|it| it.is(&line, position)) {
            return deleting.askers.push((until, asker));
        }
        if !self.is_serving() || self.newest.is_none_or(|newest| position > newest) {
            let refused = Err(Loss::Refused);
            return self.steps.push_back(Step::Deleted(asker, refused));
        }
        self.deleting.push(Deleting {
            line: line.clone(),
            position,
            found: false,
            forget: None,
            askers: vec![(until, asker)],
        });
        let log = self.log;
        let deletion = Deletion {
            line,
            position,
            log,
        };
        self.steps.push_back(Step::Do(Order::Find(deletion)));
    }

    /// Tell of each answer that settles any of the entries stored by now, or in
    /// doubt, as [`Step::Settled`] with `id`, until [`Step::Over`]. While the
    /// log's lines are not all read, that is all of them, and so it is of
    /// another log that takes its place.
    pub(crate) fn watch(&mut self, id: u64) {
        let watch = self.new_watch();
        self.watches.insert(id, watch);
        self.end_watches();
    }

    /// Whoever waits for `id` went away.
    pub(crate) fn unwatch(&mut self, id: u64) {
        self.watches.remove(&id);
    }

    /// How many entries are left that the grains are not known to have settled,
    /// with those that may or may not have been stored, and with those that
    /// were deleted and that the log did not forget yet, as they run after a
    /// crash. What the log did not tell of yet is not counted.
    pub(crate) fn kept(&self) -> usize {
        let schedule = match &self.state {
            State::Listing { found, .. } => found,
            State::Opening | State::Serving | State::InDoubt => &self.schedule,
        };
        let batch = self.batch.as_ref().map_or(0, |batch| batch.lines.len());
        let deleted = self.deleting.iter().filter(|it| it.found).count();
        schedule.entries() + batch + deleted
    }

    /// The next thing to do at `now`. To be asked until it is `None`, after
    /// everything the machine is told and at [`wake_at`](Self::wake_at).
    pub(crate) fn next(&mut self, now: Duration) -> Option<Step<S, D>> {
        self.give_up_waiting(now);
        let step = self.steps.pop_front();
        step.or_else(|| self.ask(now))
            .or_else(|| self.append())
            .or_else(|| self.work(now))
    }

    /// When something is due that no answer brings about.
    pub(crate) fn wake_at(&self) -> Option<Duration> {
        let question = match self.question {
            Question::Due(at) => Some(at),
            Question::None | Question::Asked(_) => None,
        };
        let schedule = self.schedule.wake_at().filter(|_| self.is_serving());
        let sender = self.ends.first().map(|&(until, _)| until);
        let askers = self.deleting.iter().flat_map(|it| &it.askers);
        let asker = askers.map(|&(until, _)| until).min();
        let due = [question, schedule, sender, asker];
        due.into_iter().flatten().min()
    }

    /// The log answered question `number`, which log it is.
    pub(crate) fn identified(&mut self, number: u64, identity: Option<Identity>, now: Duration) {
        let Some(identity) = self.answer(number, identity, now) else {
            return;
        };
        let replaced = self.channel != Some(identity.channel);
        match &mut self.state {
            State::Opening => self.list(identity, now),
            State::Listing { .. } | State::InDoubt if replaced => {
                self.steps.push_back(Step::Replaced(identity.channel));
                // It may be a copy that has the batch, under any positions.
                if let Some(batch) = self.batch.take() {
                    for (number, (until, sender)) in batch.senders {
                        self.ends.remove(&(until, number));
                        let lost = Step::Answer(sender, Err(Loss::Lost));
                        self.steps.push_back(lost);
                    }
                }
                self.schedule = schedule(&self.config, self.seed, self.log, None);
                self.reserve_again();
                for deleting in mem::take(&mut self.deleting) {
                    self.tell_deleted(deleting, Err(Loss::Lost));
                }
                self.list(identity, now);
            }
            // The pace is not reset, as it is the page that failed.
            State::Listing { unsure, .. } => {
                *unsure = false;
                self.question = Question::Due(now);
            }
            State::InDoubt => {
                self.state = State::Serving;
                self.pace.reset();
                self.calm_until = now.saturating_add(self.config.retry_every);
                let batch = self.batch.as_ref();
                let after = batch.map_or(0, |batch| batch.lines.len().saturating_sub(1));
                let after = u64::try_from(after).unwrap_or(u64::MAX);
                let stored = identity.newest.filter(|_| identity.newest > self.newest);
                self.decide(stored.map(|newest| newest.saturating_sub(after)), now);
            }
            State::Serving => {}
        }
    }

    /// The log answered question `number` with a page of its lines.
    pub(crate) fn listed(&mut self, number: u64, page: Option<LinePage>, now: Duration) {
        let Some(page) = self.answer(number, page, now) else {
            return;
        };
        self.pace.reset();
        let State::Listing { after, found, .. } = &mut self.state else {
            return;
        };
        for waiting in page.lines {
            if let Some(entries) = NonZeroUsize::new(waiting.entries) {
                found.found(&waiting.line, entries, now);
            }
        }
        if page.next.is_some() {
            *after = page.next;
            self.question = Question::Due(now);
            return;
        }
        let State::Listing { found, .. } = mem::replace(&mut self.state, State::Serving) else {
            return;
        };
        self.schedule = *found;
        self.reserve_again();
        for mut watch in mem::take(&mut self.watches) {
            watch.1 = self.new_watch();
            self.watches.extend([watch]);
        }
        self.end_watches();
    }

    /// What the log answered of batch `number`, if it did.
    pub(crate) fn appended(&mut self, number: u64, stored: Stored, now: Duration) {
        let asked = self.batch.as_ref().map(|batch| batch.number);
        if asked != Some(number) {
            return;
        }
        match stored {
            Stored::From(first) => self.decide(Some(first), now),
            Stored::Nothing => self.decide(None, now),
            Stored::Unknown if matches!(self.state, State::Serving) => {
                self.state = State::InDoubt;
                self.question = Question::Due(now);
            }
            Stored::Unknown => {}
        }
    }

    /// The log failed at something other than a batch, or did not answer: ask
    /// which it is, but not again right after it said so. Until the question is
    /// asked the log still stores messages, so that one line whose reads fail
    /// does not hold up the others.
    fn doubt(&mut self, now: Duration) {
        if matches!(self.state, State::Serving) && self.question == Question::None {
            self.question = Question::Due(now.max(self.calm_until));
        }
    }

    /// The log answered a [`Order::Read`]. An entry is over once the wall
    /// clock, at `wall` since the Unix epoch, passed the end of its time to
    /// live. While nobody can tell the time, the first entry with one waits.
    pub(crate) fn read(
        &mut self,
        ticket: Ticket,
        logged: Option<Vec<Logged>>,
        wall: Option<Duration>,
        now: Duration,
    ) {
        if ticket.log != self.log {
            return;
        }
        if logged.is_none() {
            self.doubt(now);
        }
        let Ticket { line, number, .. } = &ticket;
        let timed = |entry: &Logged| wall.is_some() || entry.expires.is_none();
        let logged = logged.filter(|logged| logged.first().is_none_or(timed));
        let Some(mut logged) = logged else {
            return self.schedule.failed(line, *number, now);
        };
        logged.truncate(logged.iter().take_while(|entry| timed(entry)).count());
        let left = |entry: &Logged| {
            let left = entry.expires.zip(wall);
            left.map(|(expires, wall)| expires.saturating_sub(wall))
        };
        let positions = logged.iter().map(|entry| schedule::Logged {
            position: entry.position,
            expired: left(entry) == Some(Duration::ZERO),
        });
        let positions: Vec<_> = positions.collect();
        let sorted = self.schedule.read(line, *number, &positions, now);

        let mut entries = Vec::with_capacity(sorted.carried.len());
        for entry in logged {
            let ttl = left(&entry);
            let over = sorted.expired.iter();
            let mut over = over.filter(|(position, _)| *position == entry.position);
            if let Some(&(_, ran)) = over.next() {
                self.lose(line, entry.position, entry.message, ran);
            } else if sorted.carried.binary_search(&entry.position).is_ok() {
                entries.push(Entry {
                    position: entry.position,
                    message: entry.message,
                    payload: entry.payload,
                    ttl,
                });
            }
        }
        self.changed(line);
        if let Some(channel) = self.channel
            && !entries.is_empty()
        {
            let limit = self.config.limit;
            let attempt = Attempt {
                channel,
                limit,
                entries,
            };
            self.steps
                .push_back(Step::Do(Order::Attempt(ticket, attempt)));
        }
    }

    /// The log dropped the entries of a [`Order::Forget`], or may not have.
    pub(crate) fn forgotten(&mut self, ticket: &Ticket, done: bool, now: Duration) {
        if ticket.log != self.log {
            return;
        }
        if done {
            self.schedule.forgotten(&ticket.line, ticket.number, now);
            let forgot = |it: &mut Deleting<D>| it.forget == Some(ticket.number);
            let over: Vec<_> = self.deleting.extract_if(.., forgot).collect();
            for deleting in over {
                self.tell_deleted(deleting, Ok(true));
            }
            self.changed(&ticket.line);
        } else {
            self.doubt(now);
            self.schedule.failed(&ticket.line, ticket.number, now);
        }
    }

    /// The grain answered an attempt with the messages at these positions.
    pub(crate) fn attempted(
        &mut self,
        ticket: &Ticket,
        messages: &[(u64, Fingerprint)],
        progress: Option<&Progress>,
        now: Duration,
    ) {
        let Ticket { line, number, log } = ticket;
        if *log != self.log {
            return;
        }
        let Some(progress) = progress else {
            return self.schedule.failed(line, *number, now);
        };
        // The oldest is among those that settle.
        let watches = self
            .watches
            .iter()
            .filter(|(_, watch)| {
                watch.lines.contains(line) && self.schedule.has(line, watch.through)
            })
            .map(|(&id, _)| id)
            .collect::<Vec<_>>();
        let news = self.schedule.answered(line, *number, progress, now);
        if let Some(held) = news.held
            && let Some(&(position, message)) = messages.iter().find(|(at, _)| *at == held.position)
        {
            self.steps.push_back(Step::Lost {
                line: line.clone(),
                position,
                message,
                loss: Loss::Held,
            });
        }
        if news.settled {
            self.steps.extend(watches.into_iter().map(Step::Settled));
        }
        self.changed(line);
    }

    /// The log answered a [`Order::Find`] with what it has from the position
    /// on.
    pub(crate) fn found(&mut self, deletion: Deletion, logged: Option<&[Logged]>, now: Duration) {
        let Deletion {
            line,
            position,
            log,
        } = deletion;
        if log != self.log {
            return;
        }
        if logged.is_none() {
            self.doubt(now);
        }
        let entry = logged.map(|logged| logged.first().filter(|entry| entry.position == position));
        let known = entry.flatten();
        let deleted = known.filter(|_| self.schedule.deleted(&line, position, now));
        let Some(at) = self.deleting.iter().position(|it| it.is(&line, position)) else {
            return;
        };
        if let Some(&Logged { message, .. }) = deleted {
            self.deleting[at].found = true;
            // A crash may come before the log forgets it, and then it still
            // runs.
            self.lose(&line, position, message, Ran::Perhaps);
            self.changed(&line);
        } else {
            let deleting = self.deleting.remove(at);
            let none = entry.map(|_| false).ok_or(Loss::Refused);
            self.tell_deleted(deleting, none);
        }
    }

    fn tell_deleted(&mut self, deleting: Deleting<D>, deleted: Result<bool, Loss>) {
        let askers = deleting.askers.into_iter();
        let told = askers.map(|(_, asker)| Step::Deleted(asker, deleted));
        self.steps.extend(told);
    }

    /// Whether the lines of the log were read.
    pub(crate) const fn is_open(&self) -> bool {
        matches!(self.state, State::Serving | State::InDoubt)
    }

    /// Whether the log may be sent anything but a question. While it is asked
    /// which it is, it may be another, which serves from then on and has other
    /// entries at the positions known here.
    const fn is_serving(&self) -> bool {
        matches!(self.state, State::Serving)
    }

    const fn number(&mut self) -> u64 {
        let number = self.next;
        self.next += 1;
        number
    }

    /// What `number` was answered, if that is the question asked; it is asked
    /// again after a pause when there was no answer.
    fn answer<T>(&mut self, number: u64, answer: Option<T>, now: Duration) -> Option<T> {
        if self.question != Question::Asked(number) {
            return None;
        }
        if answer.is_some() {
            self.question = Question::None;
        } else {
            self.question = Question::Due(now.saturating_add(self.pace.wait()));
            if let State::Listing { unsure, .. } = &mut self.state {
                *unsure = true;
            }
        }
        answer
    }

    /// Read the lines of the log that is `identity`.
    fn list(&mut self, identity: Identity, now: Duration) {
        self.channel = Some(identity.channel);
        self.newest = identity.newest;
        self.log += 1;
        self.pace.reset();
        self.state = State::Listing {
            after: None,
            found: Box::new(schedule(&self.config, self.seed, self.log, identity.newest)),
            unsure: false,
        };
        self.question = Question::Due(now);
    }

    /// Take room in a new schedule for the messages that wait already.
    fn reserve_again(&mut self) {
        let schedule = &mut self.schedule;
        let full =
            |_: &u64, waiting: &mut Waiting<S>| schedule.reserve(&waiting.message.line).is_err();
        for (number, waiting) in self.waiting.extract_if(.., full) {
            self.ends.remove(&(waiting.until, number));
            let refused = Step::Answer(waiting.sender, Err(Loss::Full));
            self.steps.push_back(refused);
        }
    }

    /// Answer the senders whose time is over, and who waits for a deletion.
    fn give_up_waiting(&mut self, now: Duration) {
        for deleting in &mut self.deleting {
            let over = deleting.askers.extract_if(.., |(until, _)| *until <= now);
            let told = over.map(|(_, asker)| Step::Deleted(asker, Err(Loss::Lost)));
            self.steps.extend(told);
        }
        while let Some(&(until, number)) = self.ends.first()
            && until <= now
        {
            self.ends.pop_first();
            let (sender, loss) = if let Some(waiting) = self.waiting.remove(&number) {
                self.schedule.withdrawn(&waiting.message.line, now);
                (waiting.sender, Loss::Refused)
            } else if let Some(batch) = &mut self.batch
                && let Some((_, sender)) = batch.senders.remove(&number)
            {
                (sender, Loss::Lost)
            } else {
                continue;
            };
            self.steps.push_back(Step::Answer(sender, Err(loss)));
        }
    }

    /// The question to the log that is due.
    fn ask(&mut self, now: Duration) -> Option<Step<S, D>> {
        if !matches!(self.question, Question::Due(at) if at <= now) {
            return None;
        }
        let number = self.number();
        self.question = Question::Asked(number);
        Some(Step::Do(match &mut self.state {
            State::Listing {
                after,
                unsure: false,
                ..
            } => {
                let after = after.clone();
                let limit = self.config.page;
                Order::List(number, Lines { after, limit })
            }
            State::Opening | State::Listing { .. } | State::InDoubt => Order::Identify(number),
            serving @ State::Serving => {
                *serving = State::InDoubt;
                Order::Identify(number)
            }
        }))
    }

    /// Have the log store what waited longest, as much as may go at once,
    /// unless it still stores something.
    fn append(&mut self) -> Option<Step<S, D>> {
        let serving = matches!(self.state, State::Serving) && self.batch.is_none();
        if !serving || self.waiting.is_empty() {
            return None;
        }
        let number = self.number();
        let most = self.config.append_entries.limit().unwrap_or(usize::MAX);
        let mut bytes = self.config.append_bytes.limit().unwrap_or(usize::MAX);
        let mut messages = Vec::with_capacity(self.waiting.len().min(most));
        let mut lines = Vec::with_capacity(messages.capacity());
        let mut senders = BTreeMap::new();
        while messages.len() < most
            && let Some(first) = self.waiting.first_entry()
        {
            let size = first.get().message.payload.len();
            if size > bytes && !messages.is_empty() {
                break;
            }
            bytes = bytes.saturating_sub(size);
            let (number, waiting) = first.remove_entry();
            lines.push((number, waiting.message.line.clone()));
            senders.insert(number, (waiting.until, waiting.sender));
            messages.push(waiting.message);
        }
        self.batch = Some(Batch {
            number,
            lines,
            senders,
        });
        Some(Step::Do(Order::Append(number, messages)))
    }

    /// The log stored the batch from position `first` on, or did not.
    fn decide(&mut self, first: Option<u64>, now: Duration) {
        let Some(mut batch) = self.batch.take() else {
            return;
        };
        let mut position = first;
        for (number, line) in &batch.lines {
            if let Some(at) = position {
                self.schedule.stored(line, at, now);
                self.newest = Some(at);
                position = at.checked_add(1);
            } else {
                self.schedule.withdrawn(line, now);
            }
            if let Some((until, sender)) = batch.senders.remove(number) {
                self.ends.remove(&(until, *number));
                let answer = first.map(|_| ()).ok_or(Loss::Refused);
                self.steps.push_back(Step::Answer(sender, answer));
            }
        }
        for watch in self.watches.values_mut().filter(|watch| watch.batch) {
            watch.batch = false;
            if first.is_some() {
                watch.through = self.newest.unwrap_or_default();
                let lines = batch.lines.iter().map(|(_, line)| line.clone());
                watch.lines.extend(lines);
            }
        }
        self.end_watches();
    }

    /// What the schedule has due.
    fn work(&mut self, now: Duration) -> Option<Step<S, D>> {
        if !self.is_serving() {
            return None;
        }
        let step = self.schedule.next(now)?;
        let ticket = Ticket {
            line: step.line,
            number: step.number,
            log: self.log,
        };
        Some(match step.work {
            Work::Forget(positions) => {
                let deleting = self.deleting.iter_mut().filter(|it| {
                    it.found && it.line == ticket.line && positions.contains(&it.position)
                });
                for deleting in deleting {
                    deleting.forget = Some(ticket.number);
                }
                Step::Do(Order::Forget(ticket, positions))
            }
            Work::Read { from, entries } => {
                let line = ticket.line.clone();
                let bytes = self.config.bytes;
                let read = Read {
                    line,
                    from,
                    entries,
                    bytes,
                };
                Step::Do(Order::Read(ticket, read))
            }
        })
    }

    /// A stored message was given up.
    fn lose(&mut self, line: &Line, position: u64, message: Fingerprint, ran: Ran) {
        let loss = match ran {
            Ran::Never => Loss::Refused,
            Ran::Perhaps => Loss::Lost,
        };
        let line = line.clone();
        self.steps.push_back(Step::Lost {
            line,
            position,
            message,
            loss,
        });
    }

    /// Entries of `line` may be over.
    fn changed(&mut self, line: &Line) {
        let deleted = self.deleting.iter();
        let deleted = deleted.filter(|it| it.found && it.line == *line);
        let deleted = deleted.map(|it| it.position).min();
        for watch in self.watches.values_mut() {
            if !watch.lines.contains(line) {
                continue;
            }
            let deleted = deleted.is_some_and(|position| position <= watch.through);
            if !deleted && !self.schedule.has(line, watch.through) {
                watch.lines.remove(line);
            }
        }
        self.end_watches();
    }

    /// A watch for all that is stored by now, or in doubt.
    fn new_watch(&self) -> Watch {
        let deleted = self.deleting.iter().filter(|it| it.found);
        let lines = self.schedule.lines().chain(deleted.map(|it| &it.line));
        let lines = lines.filter(|_| self.is_open());
        Watch {
            lines: lines.cloned().collect(),
            through: self.newest.unwrap_or_default(),
            batch: self.batch.is_some(),
        }
    }

    /// Tell the watches that nothing is left for.
    fn end_watches(&mut self) {
        if !self.is_open() {
            return;
        }
        let over = |_: &u64, watch: &mut Watch| watch.lines.is_empty() && !watch.batch;
        let over = self.watches.extract_if(.., over);
        self.steps.extend(over.map(|(id, _)| Step::Over(id)));
    }
}

/// The schedule of the `log`th log, whose pauses differ from those of others.
fn schedule(config: &ReplayConfig, seed: Seed, log: u64, newest: Option<u64>) -> Schedule<Line> {
    let seeds = seed.child(log).draws(Domain::Pace);
    Schedule::new(*config, seeds, newest)
}

#[cfg(test)]
mod model;

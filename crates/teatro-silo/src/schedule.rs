//! Which entries of a persistent channel each grain is handed next, and when.
//!
//! See [`Schedule`].

use alloc::boxed::Box;
use alloc::collections::BTreeMap;
use alloc::collections::BTreeSet;
use alloc::collections::VecDeque;
use alloc::vec::Vec;
use core::hash::Hash;
use core::mem;
use core::num::NonZeroUsize;
use core::ops::RangeInclusive;
use core::time::Duration;

use bon::Builder;
use hashbrown::HashMap;
use teatro::system::Held;
use teatro::system::Progress;

use crate::binding::Capacity;
use crate::pace::Pace;
use crate::seed::Draws;

/// What a [`Schedule`] goes by.
#[derive(Debug, Clone, Copy, Builder)]
pub(crate) struct Rules {
    /// How many entries an attempt carries at most.
    pub(crate) attempt: NonZeroUsize,
    /// How many lines may have an attempt under way at once, each of which
    /// holds its messages in memory and has the log read. As many more may be
    /// forgetting. A line whose grain does not answer takes one of these places
    /// until the channel gives the attempt up, and then waits behind those that
    /// were due before.
    ///
    /// The default is that of
    /// [`ClusterConfig::in_flight`](crate::ClusterConfig::in_flight): more
    /// would only wait for their way to another silo.
    #[builder(default = Capacity::from_const(64))]
    pub(crate) under_way: Capacity,
    /// How many entries one line holds.
    pub(crate) line: Capacity,
    /// How many entries all lines hold together.
    pub(crate) channel: Capacity,
    /// The pause after the first failure of a line; it doubles with each
    /// further one.
    pub(crate) pause: Duration,
    /// The longest pause, jitter aside.
    pub(crate) longest: Duration,
    /// Whether pauses are stretched at random, up to twice as long, so that
    /// lines that failed together are not tried again together.
    pub(crate) jitter: bool,
}

/// What the channel is to do next for a line. It tells how that went under the
/// same number.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct Step<L> {
    pub(crate) line: L,
    /// Tells this step from every other of the schedule.
    pub(crate) number: u64,
    pub(crate) work: Work,
}

/// See [`Step`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum Work {
    /// Drop the entries at these positions from the log, then tell
    /// [`Schedule::forgotten`].
    Forget(RangeInclusive<u64>),
    /// Read at most `entries` entries from position `from` on, and as many
    /// bytes as an attempt may carry, then tell [`Schedule::read`].
    Read { from: u64, entries: NonZeroUsize },
}

/// An entry that the log returned.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct Logged {
    pub(crate) position: u64,
    /// Whether its time to live ran out. The channel judges that by a wall
    /// clock, as the entry may be older than the silo, and not by the clock of
    /// the schedule.
    pub(crate) expired: bool,
}

/// What the answer to an attempt told.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub(crate) struct News {
    /// The entry that holds the line up, once for each.
    pub(crate) held: Option<Held>,
    /// Whether it settled an entry that was not over yet. One that was deleted
    /// or expired before does not count, nor does one found that no read
    /// returned yet: no attempt of this schedule carried it.
    pub(crate) settled: bool,
}

/// What becomes of the entries that the log returned.
#[derive(Debug, Default, PartialEq, Eq)]
pub(crate) struct Sorted {
    /// Those to attempt now, in their order.
    pub(crate) carried: Vec<u64>,
    /// Those that expired and are over with this, and whether they ran.
    pub(crate) expired: Vec<(u64, Ran)>,
}

/// Whether an entry that is over without having been settled ran.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Ran {
    /// It certainly never did.
    Never,
    /// Nobody can tell: an attempt that carried it got no answer, or is under
    /// way, or its turn was not saved, or the silo found it as it started.
    Perhaps,
}

/// There is no room for another entry.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct Full;

/// The order in which the entries of a persistent channel are attempted: for
/// each *line*, which is what waits for one grain, which entries come next and
/// when. The channel owns it, tells it what happened and at what time, and does
/// what [`next`](Self::next) says. It knows positions and counts, never
/// messages or their sizes: the log's read applies the limit in bytes.
///
/// A line does one thing at a time: it forgets in the log what is over, or it
/// has one attempt, which begins with a read. Lines wait for each other only
/// while as many are under way as [`Rules::under_way`] says, and then go in the
/// order they became due in.
///
/// Each `now` is the time on one monotonic clock, such as that of
/// [`Binding::now`](crate::Binding::now). Only [`Logged::expired`] goes by
/// another.
///
/// # Failures
///
/// An attempt failed unless every entry it carried is over once it ends. Then
/// the line pauses, and goes one entry at a time until every entry that attempt
/// carried is over. Pauses grow with each failure in a row. **An answer that
/// settled something starts them over at the shortest**, and does not do away
/// with the pause: it does not say whether the next entry failed or expired, or
/// a drain or the time limit came first. Two things end the pause at once: a
/// late answer that settled something, and deleting the oldest entry. Once the
/// oldest entry of a line was told to be held, each pause that a failed attempt
/// begins after that is the longest. One already running stays as it is, when a
/// late answer tells of the held entry.
///
/// # What was found
///
/// Of entries found as the silo started only their number is known, until reads
/// return them. The grain may have settled some of them before, and some may be
/// deleted unread, so [`entries`](Self::entries) may be too high until a read
/// returns an entry stored since, or nothing, or the grain settled all that the
/// log held at the start. It is never too low. Otherwise it is exact.
///
/// # What is being appended
///
/// The log may return an entry before the channel knows that it was stored.
/// Such an entry lies above the newest position the log had given out at the
/// start, and the line does not know it. It is left alone until
/// [`stored`](Self::stored) tells of it: it is not attempted, does not expire,
/// and cannot be deleted.
///
/// # What the channel has to see to
///
/// - It tells of the lines it [found](Self::found) before it appends.
/// - It has one append under way at a time, and tells of each message, in their
///   order, whether it was [stored](Self::stored) or
///   [withdrawn](Self::withdrawn) before it begins the next. When the append
///   failed or got no answer, it asks the log first.
/// - It [deletes](Self::deleted) only what it read from the log as an entry of
///   that line.
/// - It sets a time limit for each step, and tells when it
///   [passed](Self::failed).
/// - It starts a new schedule when the log was replaced by another, and hands
///   it no answer to a step of the old one: positions and the numbers of steps
///   begin anew, so such an answer could settle an entry that never ran.
#[derive(Debug)]
pub(crate) struct Schedule<L> {
    rules: Rules,
    seeds: Draws,
    lines: HashMap<L, Line>,
    attempts: Queue<L>,
    forgets: Queue<L>,
    /// The first position the log had not given out at the start. What was
    /// found lies below it, and what was stored since does not.
    fresh: u64,
    /// The number of the next step or slot.
    next: u64,
    /// The entries of all lines.
    entries: usize,
    /// The entries whose append did not end yet.
    asked: usize,
}

/// When a line is due, and its place among those due at the same time.
type Slot = (Duration, u64);

/// The lines that wait for a step of one kind.
#[derive(Debug)]
struct Queue<L> {
    due: BTreeMap<Slot, L>,
    /// How many such steps are under way.
    under_way: usize,
}

impl<L> Queue<L> {
    const fn new() -> Self {
        Self {
            due: BTreeMap::new(),
            under_way: 0,
        }
    }

    /// When its next step may begin, unless one has to end first.
    fn wake_at(&self, room: Capacity) -> Option<Duration> {
        let full = room.limit().is_some_and(|limit| self.under_way >= limit);
        let first = self.due.first_key_value().filter(|_| !full);
        first.map(|(slot, _)| slot.0)
    }

    /// Begin the step that is due at `now`: the line it is for.
    fn begin(&mut self, room: Capacity, now: Duration) -> Option<L> {
        self.wake_at(room).filter(|&at| at <= now)?;
        let (_, line) = self.due.pop_first()?;
        self.under_way += 1;
        Some(line)
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Kind {
    Attempt,
    Forget,
}

/// What a line does.
#[derive(Debug, Clone, PartialEq, Eq)]
enum Doing {
    Nothing,
    /// It waits for its next step.
    Waiting(Kind, Slot),
    Forgetting(u64, RangeInclusive<u64>),
    Reading(u64),
    /// It has an attempt whose last entry is at `last`.
    Attempting {
        number: u64,
        last: u64,
    },
}

impl Doing {
    /// The step under way.
    const fn step(&self) -> Option<(Kind, u64)> {
        match self {
            Self::Nothing | Self::Waiting(..) => None,
            Self::Forgetting(number, _) => Some((Kind::Forget, *number)),
            Self::Reading(number) | Self::Attempting { number, .. } => {
                Some((Kind::Attempt, *number))
            }
        }
    }
}

#[derive(Debug)]
struct Line {
    doing: Doing,
    /// The entries whose position is known, in order.
    known: VecDeque<u64>,
    /// How many entries found at the start no read returned yet, at most. They
    /// come after those a read returned and before those stored since.
    unread: usize,
    /// Those of them that were deleted, forgotten or not.
    deleted: BTreeSet<u64>,
    /// The entries whose append did not end yet.
    asked: usize,
    /// The lowest position that is not over: below it, every entry was
    /// settled, expired or was deleted.
    from: u64,
    /// The log forgot everything below.
    forgot: u64,
    /// What is over from `from` on, and not forgotten yet.
    gone: BTreeSet<u64>,
    /// The entries told to be held.
    held: BTreeSet<u64>,
    /// Entries below it may have run. It is above each entry found that a read
    /// returned, and so not above any that is unread.
    ran: u64,
    /// Entries below it go one at a time, as an attempt with them failed.
    alone: u64,
    /// So many entries go one at a time before others may go together.
    trial: usize,
    /// The next attempt waits until then.
    pause: Duration,
    /// So does whatever asks the log.
    log_pause: Duration,
    pace: Option<Box<Pace>>,
}

impl Line {
    const fn new() -> Self {
        Self {
            doing: Doing::Nothing,
            known: VecDeque::new(),
            unread: 0,
            deleted: BTreeSet::new(),
            asked: 0,
            from: 0,
            forgot: 0,
            gone: BTreeSet::new(),
            held: BTreeSet::new(),
            ran: 0,
            alone: 0,
            trial: 0,
            pause: Duration::ZERO,
            log_pause: Duration::ZERO,
            pace: None,
        }
    }

    fn entries(&self) -> usize {
        self.known.len() + self.unread
    }

    /// Whether the entry at `position` is the oldest, and known to be.
    fn is_oldest(&self, position: u64, fresh: u64) -> bool {
        self.known.front() == Some(&position) && (self.unread == 0 || position < fresh)
    }

    /// No entry found is unread any more.
    fn all_read(&mut self) {
        self.unread = 0;
        self.deleted.clear();
    }

    /// Everything below `from` is over.
    fn pass(&mut self, from: u64, fresh: u64) {
        if from <= self.from {
            return;
        }
        self.from = from;
        if from >= fresh {
            self.all_read();
        }
        self.deleted = self.deleted.split_off(&from);
        let over = self.known.partition_point(|&position| position < from);
        self.known.drain(..over);
        self.trial = self.trial.saturating_sub(over);
        self.gone = self.gone.split_off(&from);
        self.held = self.held.split_off(&from);
    }

    /// The entry at `position` is over, unlike those before it. Tells whether
    /// it ran, or `None` when the line has no such entry.
    fn remove(&mut self, position: u64, fresh: u64) -> Option<Ran> {
        let Ok(at) = self.known.binary_search(&position) else {
            // It may be one that no read returned yet.
            let unread = (self.from.max(self.ran)..fresh).contains(&position);
            if self.unread == 0 || !unread || !self.deleted.insert(position) {
                return None;
            }
            self.gone.insert(position);
            return Some(Ran::Perhaps);
        };
        let carried = matches!(self.doing, Doing::Attempting { last, .. } if position <= last);
        let ran = if carried || position < self.ran {
            Ran::Perhaps
        } else {
            Ran::Never
        };
        if self.is_oldest(position, fresh) {
            self.pass(position.saturating_add(1), fresh);
        } else {
            self.known.remove(at);
            self.held.remove(&position);
            self.gone.insert(position);
        }
        Some(ran)
    }

    /// Take in what the log returned from `from` on.
    fn sort(&mut self, logged: &[Logged], fresh: u64) -> Sorted {
        if logged.is_empty() {
            self.all_read();
        }
        let mut sorted = Sorted::default();
        for &Logged { position, expired } in logged {
            if position < self.from || self.gone.contains(&position) {
                continue;
            }
            if position >= fresh {
                self.all_read();
            }
            if let Err(at) = self.known.binary_search(&position) {
                if position >= fresh {
                    // Its append is about to be told, and counts it already.
                    break;
                }
                self.unread = self.unread.saturating_sub(1);
                self.known.insert(at, position);
                self.ran = self.ran.max(position.saturating_add(1));
            }
            if expired {
                let ran = self.remove(position, fresh);
                sorted.expired.extend(ran.map(|ran| (position, ran)));
            } else {
                sorted.carried.push(position);
            }
        }
        sorted
    }

    /// Take in how far the grain got.
    fn settle(&mut self, progress: &Progress, fresh: u64) -> News {
        let before = self.known.len();
        if let Some(unsaved) = progress.unsaved {
            self.ran = self.ran.max(unsaved.saturating_add(1));
        }
        if let Some(settled) = progress.settled {
            self.pass(settled.saturating_add(1), fresh);
        }
        let held = progress.held.filter(|held| {
            self.known.binary_search(&held.position).is_ok() && self.held.insert(held.position)
        });
        News {
            held,
            settled: self.known.len() < before,
        }
    }

    /// What of the line the log is to forget next.
    fn owed(&self) -> Option<RangeInclusive<u64>> {
        if self.forgot < self.from {
            return Some(self.forgot..=self.from - 1);
        }
        self.gone.first().map(|&position| position..=position)
    }

    /// The next step and when it is due, if there is one.
    fn due(&self) -> Option<(Kind, Duration)> {
        if self.owed().is_some() {
            return Some((Kind::Forget, self.log_pause));
        }
        (self.entries() > 0).then(|| (Kind::Attempt, self.pause.max(self.log_pause)))
    }

    /// How many entries the next attempt carries at most.
    fn size(&self, attempt: NonZeroUsize) -> NonZeroUsize {
        let alone = self.known.front().is_some_and(|&first| first < self.alone);
        if alone || self.trial > 0 {
            NonZeroUsize::MIN
        } else {
            attempt
        }
    }

    /// The pause after another failure.
    fn wait(&mut self, rules: &Rules, seeds: &mut Draws) -> Duration {
        self.pace
            .get_or_insert_with(|| Box::new(pace(rules.pause, rules, seeds)))
            .wait()
    }

    /// Step `number` is over, if it is under way: what it was.
    fn finish(&mut self, number: u64) -> Option<Doing> {
        let (_, current) = self.doing.step()?;
        (current == number).then(|| mem::replace(&mut self.doing, Doing::Nothing))
    }

    /// Something was settled, or no longer is in the way: go on at once, and
    /// start the pauses over.
    fn go_on(&mut self) {
        self.pace = None;
        self.pause = Duration::ZERO;
    }

    /// The attempt whose last entry is at `last` ended.
    fn end(&mut self, last: u64, now: Duration, (rules, seeds): (&Rules, &mut Draws)) {
        let first = self.known.front().copied();
        let Some(oldest) = first.filter(|&first| first <= last) else {
            return self.go_on();
        };
        self.alone = self.alone.max(last.saturating_add(1));
        let pause = if self.held.contains(&oldest) {
            self.pace = None;
            pace(rules.longest, rules, seeds).wait()
        } else {
            self.wait(rules, seeds)
        };
        self.pause = now.saturating_add(pause);
    }
}

/// Pauses that grow from `shortest` up to the longest.
fn pace(shortest: Duration, rules: &Rules, seeds: &mut Draws) -> Pace {
    Pace::new(shortest, rules.longest, rules.jitter, seeds.draw())
}

impl<L: Clone + Eq + Hash> Schedule<L> {
    /// An empty schedule, whose pauses take their jitter from `seeds`, for a
    /// log that gave out positions up to `newest` before this, if any: see
    /// [`Identity::newest`](teatro::system::Identity::newest). Nothing may have
    /// been appended since the log was asked for it.
    pub(crate) fn new(rules: Rules, seeds: Draws, newest: Option<u64>) -> Self {
        Self {
            rules,
            seeds,
            lines: HashMap::new(),
            attempts: Queue::new(),
            forgets: Queue::new(),
            fresh: newest.map_or(0, |newest| newest.saturating_add(1)),
            next: 0,
            entries: 0,
            asked: 0,
        }
    }

    /// As the silo started, the log held `entries` entries of `line`. They
    /// count even beyond the room there is. The line goes one entry at a time
    /// until as many are over as an attempt may carry, since the silo may have
    /// died of one of them. Only entries that a read returned count towards
    /// that, and not one deleted or expired behind others that are left.
    pub(crate) fn found(&mut self, line: &L, entries: NonZeroUsize, now: Duration) {
        if self.lines.contains_key(line) {
            return;
        }
        let trial = self.rules.attempt.get();
        self.change(line, now, |line, _, _| {
            line.trial = trial;
            line.unread = entries.get();
        });
    }

    /// A message for `line` is about to be appended: take room for it, which
    /// [`stored`](Self::stored) or [`withdrawn`](Self::withdrawn) follows.
    ///
    /// # Errors
    ///
    /// [`Full`] when the line or the channel has no room left. Nothing changes
    /// then.
    pub(crate) fn reserve(&mut self, line: &L) -> Result<(), Full> {
        let full = |room: Capacity, taken| room.limit().is_some_and(|limit| taken >= limit);
        let taken = self
            .lines
            .get(line)
            .map_or(0, |line| line.entries() + line.asked);
        if full(self.rules.line, taken) || full(self.rules.channel, self.entries + self.asked) {
            return Err(Full);
        }
        self.lines.entry_ref(line).or_insert_with(Line::new).asked += 1;
        self.asked += 1;
        Ok(())
    }

    /// The log stored a message for `line` at `position`.
    pub(crate) fn stored(&mut self, line: &L, position: u64, now: Duration) {
        self.change(line, now, |line, _, _| {
            line.asked = line.asked.saturating_sub(1);
            if position >= line.from
                && let Err(at) = line.known.binary_search(&position)
            {
                line.known.insert(at, position);
            }
        });
    }

    /// The log did not store a message for `line`: give its room back.
    pub(crate) fn withdrawn(&mut self, line: &L, now: Duration) {
        self.change_known(line, now, |line, _, _| {
            line.asked = line.asked.saturating_sub(1);
        });
    }

    /// The next step that is due, if any and if there is room for it: the line
    /// that waited longest first. To be asked until it has none, after every
    /// event and at [`wake_at`](Self::wake_at).
    pub(crate) fn next(&mut self, now: Duration) -> Option<Step<L>> {
        let room = self.rules.under_way;
        let begun = self.forgets.begin(room, now);
        let key = begun.or_else(|| self.attempts.begin(room, now))?;
        let line = self.lines.get_mut(&key)?;
        let number = self.next;
        self.next += 1;
        let work = if let Some(positions) = line.owed() {
            line.doing = Doing::Forgetting(number, positions.clone());
            Work::Forget(positions)
        } else {
            line.doing = Doing::Reading(number);
            Work::Read {
                from: line.from,
                entries: line.size(self.rules.attempt),
            }
        };
        Some(Step {
            line: key,
            number,
            work,
        })
    }

    /// When the next pause ends, if a line waits for one that could then begin
    /// its step.
    pub(crate) fn wake_at(&self) -> Option<Duration> {
        let room = self.rules.under_way;
        let queues = [self.forgets.wake_at(room), self.attempts.wake_at(room)];
        queues.into_iter().flatten().min()
    }

    /// The log dropped what step `number` named.
    pub(crate) fn forgotten(&mut self, line: &L, number: u64, now: Duration) {
        self.change_known(line, now, |line, _, _| {
            let Some(Doing::Forgetting(_, positions)) = line.finish(number) else {
                return;
            };
            let (start, end) = positions.into_inner();
            if start == end {
                line.gone.remove(&end);
            }
            if start <= line.forgot {
                line.forgot = line.forgot.max(end.saturating_add(1));
            }
        });
    }

    /// The log answered the read of step `number` with `logged`. When nothing
    /// of it is to be attempted, the step is over. Otherwise
    /// [`answered`](Self::answered) or [`failed`](Self::failed) follows. What is
    /// neither to be attempted nor expired is not to be handed out.
    pub(crate) fn read(
        &mut self,
        line: &L,
        number: u64,
        logged: &[Logged],
        now: Duration,
    ) -> Sorted {
        let fresh = self.fresh;
        self.change_known(line, now, |line, rules, seeds| {
            if line.doing != Doing::Reading(number) {
                return Sorted::default();
            }
            let missing = logged.is_empty() && line.unread == 0;
            let sorted = line.sort(logged, fresh);
            line.doing = match sorted.carried.last() {
                Some(&last) => Doing::Attempting { number, last },
                None => Doing::Nothing,
            };
            if missing {
                // The log should have returned what it stored: do not ask again
                // at once.
                line.log_pause = now.saturating_add(line.wait(rules, seeds));
            }
            sorted
        })
    }

    /// The grain of `line` answered the attempt of step `number`. What it
    /// settled counts however late it answers, and starts the pauses over. Only
    /// the answer to the attempt under way ends it.
    pub(crate) fn answered(
        &mut self,
        line: &L,
        number: u64,
        progress: &Progress,
        now: Duration,
    ) -> News {
        let fresh = self.fresh;
        self.change_known(line, now, |line, rules, seeds| {
            let news = line.settle(progress, fresh);
            if news.settled {
                line.go_on();
            }
            if let Some(Doing::Attempting { last, .. }) = line.finish(number) {
                line.end(last, now, (rules, seeds));
            }
            news
        })
    }

    /// Step `number` failed or got no answer in time.
    pub(crate) fn failed(&mut self, line: &L, number: u64, now: Duration) {
        self.change_known(line, now, |line, rules, seeds| match line.finish(number) {
            Some(Doing::Attempting { last, .. }) => {
                line.ran = line.ran.max(last.saturating_add(1));
                line.end(last, now, (rules, seeds));
            }
            Some(Doing::Forgetting(..) | Doing::Reading(_)) => {
                line.log_pause = now.saturating_add(line.wait(rules, seeds));
            }
            Some(Doing::Nothing | Doing::Waiting(..)) | None => {}
        });
    }

    /// The operator deleted the entry of `line` at `position`. An attempt under
    /// way may still run it. The log is told to forget it once the line does
    /// nothing else. Tells whether it ran, or `None` when nothing was deleted:
    /// the entry is over already, or [`stored`](Self::stored) did not tell of
    /// it yet, or there never was one.
    pub(crate) fn deleted(&mut self, line: &L, position: u64, now: Duration) -> Option<Ran> {
        let fresh = self.fresh;
        self.change_known(line, now, |line, _, _| {
            let oldest = line.is_oldest(position, fresh);
            let ran = line.remove(position, fresh);
            if oldest {
                line.go_on();
            }
            ran
        })
    }

    /// The lines that have entries.
    pub(crate) fn lines(&self) -> impl Iterator<Item = &L> {
        let lines = self.lines.iter().filter(|(_, line)| line.entries() > 0);
        lines.map(|(line, _)| line)
    }

    /// Whether `line` may have an entry left at `through`, which is no lower
    /// than what the log had given out at the start, or before it.
    pub(crate) fn has(&self, line: &L, through: u64) -> bool {
        self.lines.get(line).is_some_and(|line| {
            let first = line.known.front();
            line.unread > 0 || first.is_some_and(|&first| first <= through)
        })
    }

    /// How many entries are left, without those whose append did not end.
    pub(crate) const fn entries(&self) -> usize {
        self.entries
    }

    /// Whether nothing is left to do, not even to forget what is over.
    #[cfg(test)]
    pub(crate) fn is_empty(&self) -> bool {
        self.lines.is_empty()
    }

    const fn queue(&mut self, kind: Kind) -> &mut Queue<L> {
        match kind {
            Kind::Attempt => &mut self.attempts,
            Kind::Forget => &mut self.forgets,
        }
    }

    /// [Change](Self::change) `line`, unless it is gone: a late answer does not
    /// bring it back.
    fn change_known<T: Default>(
        &mut self,
        line: &L,
        now: Duration,
        change: impl FnOnce(&mut Line, &Rules, &mut Draws) -> T,
    ) -> T {
        if self.lines.contains_key(line) {
            self.change(line, now, change)
        } else {
            T::default()
        }
    }

    /// Change `line` at `now`, and see to what follows from it: the counts of
    /// the channel, when the line is due, and that a line without entries
    /// goes.
    fn change<T>(
        &mut self,
        key: &L,
        now: Duration,
        change: impl FnOnce(&mut Line, &Rules, &mut Draws) -> T,
    ) -> T {
        let line = self.lines.entry_ref(key).or_insert_with(Line::new);
        self.entries -= line.entries();
        self.asked -= line.asked;
        let before = line.doing.step();
        let changed = change(line, &self.rules, &mut self.seeds);
        self.entries += line.entries();
        self.asked += line.asked;

        let waiting = match line.doing {
            Doing::Nothing => None,
            Doing::Waiting(kind, slot) => Some((kind, slot)),
            Doing::Forgetting(..) | Doing::Reading(_) | Doing::Attempting { .. } => {
                return changed;
            }
        };
        let due = line.due().map(|(kind, at)| (kind, at.max(now)));
        let stays = matches!(
            (due, waiting),
            (Some((kind, at)), Some((queue, slot))) if kind == queue && slot.0 <= at
        );
        if !stays {
            line.doing = Doing::Nothing;
            if let Some((kind, at)) = due {
                let slot = (at, self.next);
                self.next += 1;
                line.doing = Doing::Waiting(kind, slot);
                self.queue(kind).due.insert(slot, key.clone());
            } else if line.asked == 0 {
                self.lines.remove(key);
            }
            if let Some((queue, slot)) = waiting {
                self.queue(queue).due.remove(&slot);
            }
        }
        if let Some((kind, _)) = before {
            self.queue(kind).under_way -= 1;
        }
        changed
    }
}

#[cfg(test)]
mod tests;

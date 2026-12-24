//! The clock grain: its entries, and what each of its turns does.

use alloc::boxed::Box;
use alloc::collections::BTreeSet;
use alloc::vec::Vec;
use core::fmt;
use core::hash::BuildHasher as _;
use core::hash::Hasher as _;
use core::time::Duration;

use hashbrown::DefaultHashBuilder;
use hashbrown::HashTable;
use teatro::Dispatch;
use teatro::Grain;
use teatro::LocalDispatch;
use teatro::NoReply;
use teatro::Pinned;

use super::Asking;
use super::ClockApi;
use super::ClockConfig;
use super::ClockFlavor;
use super::ClockFull;
use super::Ended;
use super::Steer;
use super::Told;
use super::Wake as _;
use super::WakeAt;
use crate::binding::Capacity;
use crate::binding::Channels;

/// The grains a clock hands over as it is flushed, and the entry of each.
type Wakes<T> = Vec<(Asking, Box<<T as ClockFlavor>::Wake>)>;

/// One grain the clock wakes.
struct Entry<T: ClockFlavor> {
    /// Its deadline; `None` once it was told and has not asked again.
    at: Option<Duration>,
    wake: Box<T::Wake>,
    /// Tells the entry apart from every other the clock held, also of the
    /// same grain.
    asking: Asking,
    /// Whether the grain was given up with its state as its silo drains.
    lost: bool,
}

/// The grain behind [`ClockApi`]: one per silo, holding one entry per grain
/// it wakes, whatever the grain's interface, and keeping a single task of
/// its silo, its sleeper, that sleeps until the earliest deadline.
///
/// The sleeper asks the clock for what is due with [`Tick`](super::Tick), runs the tasks
/// telling each of those grains side by side, so that a grain being
/// activated holds no other back, and sleeps until the next deadline, or
/// until the clock pokes it, over a channel of `C`, because a grain asked
/// for an earlier one. The clock's own turns never wait, so a grain asking
/// it is answered at once.
///
/// A grain told it is due keeps its entry, without a deadline, until it
/// asks again or forgets it, so that a clock full of others still has room for
/// it. The task telling it waits for its answer: a grain that
/// did not answer, because the message was given up on its way or no answer
/// came within the response timeout, is told again after the clock's
/// [`retry`](ClockConfig::retry), as [`Missed`](super::Missed) asks, unless it asked for a
/// deadline meanwhile. So a grain may be told it is due more often than
/// needed: once per `retry` for as long as it takes the message but its
/// answer does not come back.
///
/// A clock whose mailbox is bounded and stays full wakes its grains late: for
/// as long as the clock is there, its sleeper asks again after the same
/// `retry`, and so does a task whose [`Missed`](super::Missed) had no room. A drain sends
/// [`Flush`](super::Flush) and [`Settle`](super::Settle) again in the same way, until its window passed, so
/// one without a window waits for as long as the clock takes no message. A
/// wake-up is lost with the silo of its clock.
///
/// When its silo drains, the clock is sent [`Flush`](super::Flush): it ends its sleeper and
/// hands back a task telling every grain it holds an entry for that it is
/// due, again after each `retry` until the grain answered or was given up,
/// when the task sends [`Ended`], again after each `retry` while the clock has
/// no room for it, and the clock lets the entry go, or keeps
/// that of a grain lost with its state until a drain heard of it. Each grain
/// told so is then activated where it lives next, through the draining
/// silo's activators, and asks the clock of that silo for its deadline. From
/// then on a grain that asks this clock for a deadline, as one still retiring
/// may, is told at once in the same way, unless it is being told already.
/// An [`Ended`] says which entry it is for, as several tasks may tell one grain
/// after a second drain, or after the grain forgot its entry and asked again:
/// one that comes late changes nothing about an entry made since.
/// Drains wait until no grain is being told, as [`Settle`](super::Settle) says, a later drain
/// also for those an earlier one left.
///
/// It goes on telling a grain for as long as some silo may take it: one that
/// has no room for it, or whose clock has none, one that is fenced, or one
/// that a directory which does not answer might name. A grain is given up only
/// once every answer of the directory during a whole response timeout named
/// no silo that could host it, as [`Told::Nowhere`] says; any other answer, or
/// none, starts that time anew. So a silo that comes up, or comes back with
/// the directory, has that long to take it. Without a network no other silo
/// exists, and the grain is given up at once. What is lost with it depends on
/// where its state is: see [`Drained::unwoken`](crate::Drained::unwoken).
///
/// Hosted with [`local::clock`](crate::local::clock) or
/// [`shared::clock`](crate::shared::clock).
#[derive(LocalDispatch, Dispatch)]
pub struct Clock<T: ClockFlavor, C: Channels> {
    entries: Capacity,
    pub(super) retry: Duration,
    slots: Vec<Option<Entry<T>>>,
    free: Vec<usize>,
    pub(super) index: HashTable<usize>,
    hasher: DefaultHashBuilder,
    timeline: BTreeSet<(Duration, usize)>,
    sleeper: Option<C::Sender<Steer<T>>>,
    /// Closes once the running sleeper ended.
    ended: Option<C::Receiver<()>>,
    poked: bool,
    told: Option<Duration>,
    /// Whether the clock was flushed, as its silo drains: from then on it
    /// holds an entry, without a deadline, for each grain being told, and
    /// for each it [lost](Entry::lost) until a drain heard of it.
    pub(super) flushed: bool,
    /// The entry inserted last, of any grain. It never goes back, so that a
    /// late [`Ended`] never names an entry made after it.
    last: Asking,
    /// How many of the entries are of lost grains.
    lost: usize,
    /// The drains waiting until no grain is being told.
    pub(super) settling: Vec<Box<T::Settled>>,
}

impl<T: ClockFlavor, C: Channels> fmt::Debug for Clock<T, C> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Clock")
            .field("entries", &self.index.len())
            .field("next", &self.timeline.first())
            .finish_non_exhaustive()
    }
}

impl<T: ClockFlavor, C: Channels> Grain for Clock<T, C> {
    type Interface = ClockApi<T>;
    type Error = NoReply;
}

impl<T: ClockFlavor, C: Channels> Pinned for Clock<T, C> {}

impl<T: ClockFlavor, C: Channels> Clock<T, C> {
    /// A clock configured by `config`.
    #[must_use]
    pub fn new(config: &ClockConfig) -> Self {
        Self {
            entries: config.entries,
            retry: config.retry,
            slots: Vec::new(),
            free: Vec::new(),
            index: HashTable::new(),
            hasher: DefaultHashBuilder::default(),
            timeline: BTreeSet::new(),
            sleeper: None,
            ended: None,
            poked: false,
            told: None,
            flushed: false,
            last: Asking(0),
            lost: 0,
            settling: Vec::new(),
        }
    }

    fn hash(hasher: &DefaultHashBuilder, wake: &T::Wake) -> u64 {
        let mut state = hasher.build_hasher();
        wake.hash_into(&mut state);
        state.finish()
    }

    fn entry(&self, slot: usize) -> Option<&Entry<T>> {
        self.slots.get(slot).and_then(Option::as_ref)
    }

    /// The slot of the grain `wake` wakes, if it has one.
    fn find(&self, hash: u64, wake: &T::Wake) -> Option<usize> {
        let wake = wake.as_any();
        self.index
            .find(hash, |&slot| {
                self.entry(slot).is_some_and(|entry| entry.wake.same(wake))
            })
            .copied()
    }

    /// Move the entry in `slot` to `at`.
    fn retime(&mut self, slot: usize, at: Option<Duration>) {
        let Some(Some(entry)) = self.slots.get_mut(slot) else {
            return;
        };
        if let Some(before) = entry.at {
            self.timeline.remove(&(before, slot));
        }
        entry.at = at;
        if let Some(at) = at {
            self.timeline.insert((at, slot));
        }
    }

    fn forget(&mut self, hash: u64, slot: usize) {
        self.retime(slot, None);
        if let Ok(found) = self.index.find_entry(hash, |&held| held == slot) {
            found.remove();
        }
        if let Some(held) = self.slots.get_mut(slot) {
            let lost = held.take().is_some_and(|entry| entry.lost);
            self.lost -= usize::from(lost);
            self.free.push(slot);
        }
    }

    fn insert(
        &mut self,
        hash: u64,
        at: Option<Duration>,
        wake: Box<T::Wake>,
    ) -> Result<usize, ClockFull> {
        if self
            .entries
            .limit()
            .is_some_and(|limit| self.index.len() >= limit)
        {
            return Err(ClockFull);
        }
        self.last = Asking(self.last.0 + 1);
        let entry = Entry {
            at,
            wake,
            asking: self.last,
            lost: false,
        };
        let slot = if let Some(slot) = self.free.pop()
            && let Some(held) = self.slots.get_mut(slot)
        {
            *held = Some(entry);
            slot
        } else {
            self.slots.push(Some(entry));
            self.slots.len() - 1
        };
        let slots = &self.slots;
        let hasher = &self.hasher;
        self.index.insert_unique(hash, slot, |&held| {
            slots
                .get(held)
                .and_then(Option::as_ref)
                .map_or(0, |entry| Self::hash(hasher, &entry.wake))
        });
        self.timeline.extend(at.map(|at| (at, slot)));
        Ok(slot)
    }

    /// Take [`WakeAt`], starting the sleeper with `start` when it is not
    /// running: without one, nothing changes for the grain.
    pub(super) fn wake_at(
        &mut self,
        WakeAt { at, wake }: WakeAt<T>,
        start: impl FnOnce(C::Receiver<Steer<T>>, C::Sender<()>) -> bool,
    ) -> Result<(), ClockFull> {
        let hash = Self::hash(&self.hasher, &wake);
        let found = self.find(hash, &wake);
        let Some(at) = at else {
            if let Some(slot) = found {
                self.forget(hash, slot);
            }
            return Ok(());
        };
        let before = found.and_then(|slot| self.entry(slot)?.at);
        let slot = if let Some(slot) = found {
            self.retime(slot, Some(at));
            slot
        } else {
            self.insert(hash, Some(at), wake)?
        };
        if !self.earlier() || self.poke(start) {
            return Ok(());
        }
        if found.is_some() {
            self.retime(slot, before);
        } else {
            self.forget(hash, slot);
        }
        Err(ClockFull)
    }

    /// Whether the earliest deadline is earlier than the one the sleeper
    /// was told, which it is told from now on.
    fn earlier(&mut self) -> bool {
        let earliest = self.timeline.first().map(|&(at, _)| at);
        let earlier = earliest.is_some_and(|at| self.told.is_none_or(|told| at < told));
        if earlier {
            self.told = earliest;
        }
        earlier
    }

    /// Take [`Missed`](super::Missed) at `now`, unless the clock was flushed, as every grain
    /// is being told then: tell the grain of `wake` again after the
    /// retry, unless it asked for a deadline since it was told, or forgot
    /// its entry; `true` when the sleeper must wake up to learn of an
    /// earlier deadline.
    pub(super) fn missed(&mut self, now: Duration, wake: &T::Wake) -> bool {
        if self.flushed {
            return false;
        }
        let hash = Self::hash(&self.hasher, wake);
        let Some(slot) = self.find(hash, wake) else {
            return false;
        };
        if self.entry(slot).is_none_or(|entry| entry.at.is_some()) {
            return false;
        }
        self.retime(slot, Some(now.saturating_add(self.retry)));
        self.earlier()
    }

    /// Take [`Tick`](super::Tick) at `now`: hand the sleeper the tasks telling the
    /// grains that are due, keeping their entries without a deadline, or
    /// keep their deadlines for the next sleeper when the sleeper is gone.
    pub(super) fn tick(
        &mut self,
        now: Duration,
        start: impl FnOnce(C::Receiver<Steer<T>>, C::Sender<()>) -> bool,
    ) {
        if self.flushed {
            return;
        }
        let mut due = Vec::new();
        let mut slots = Vec::new();
        while let Some(&(at, slot)) = self.timeline.first()
            && at <= now
        {
            self.retime(slot, None);
            if let Some(entry) = self.entry(slot) {
                due.push(entry.wake.due(self.retry));
                slots.push(slot);
            }
        }
        self.told = self.timeline.first().map(|&(at, _)| at);
        self.poked = false;
        let ticked = Steer::Ticked(due, self.told);
        let handed = self
            .sleeper
            .as_ref()
            .is_some_and(|sleeper| C::try_send(sleeper, ticked).is_ok());
        if !handed {
            for slot in slots {
                self.retime(slot, Some(now));
            }
            self.sleeper = None;
            self.told = Some(now);
            self.start(start);
        }
    }

    /// Wake the sleeper, starting it with `start` when it is not running;
    /// whether one runs.
    pub(super) fn poke(
        &mut self,
        start: impl FnOnce(C::Receiver<Steer<T>>, C::Sender<()>) -> bool,
    ) -> bool {
        if self.poked {
            return true;
        }
        if let Some(sleeper) = &self.sleeper {
            if C::try_send(sleeper, Steer::Poke).is_ok() {
                self.poked = true;
                return true;
            }
            self.sleeper = None;
        }
        self.start(start)
    }

    /// Whether the sleeper still holds its end of the channel the clock
    /// steers it by.
    pub(super) fn sleeping(&self) -> bool {
        self.sleeper
            .as_ref()
            .is_some_and(|sleeper| C::room(sleeper).is_some())
    }

    /// Start a sleeper with `start`, which sends [`Tick`](super::Tick) first and holds
    /// the sender of [`ended`](Self::ended) until it ends; whether it took it.
    fn start(&mut self, start: impl FnOnce(C::Receiver<Steer<T>>, C::Sender<()>) -> bool) -> bool {
        // Room for a poke that found the sleeper awake, the answer to its
        // `Tick`, and the poke for a deadline asked for after that.
        let (steer, steered) = C::channel(Capacity::from_const(3));
        let (alive, ended) = C::channel(Capacity::ONE);
        let started = start(steered, alive);
        if started {
            self.sleeper = Some(steer);
            self.ended = Some(ended);
        } else {
            self.told = None;
        }
        started
    }

    /// Take [`Flush`](super::Flush): forget every deadline, handing back what wakes the
    /// grains, stop the sleeper, handing back what closes once it ended, and
    /// from then on keep no deadline.
    pub(super) fn flush(&mut self) -> (Wakes<T>, Option<C::Receiver<()>>) {
        self.flushed = true;
        let entries = self.slots.iter_mut().flatten();
        let due = entries
            .filter(|entry| !entry.lost)
            .map(|entry| {
                entry.at = None;
                (entry.asking, entry.wake.another())
            })
            .collect();
        self.timeline.clear();
        self.sleeper = None;
        self.poked = false;
        self.told = None;
        (due, self.ended.take())
    }

    /// Take [`WakeAt`] once flushed: have `tell` start the task telling a
    /// grain not told yet that it is due, and forget one that asks for
    /// nothing any more, which then lost nothing either.
    pub(super) fn wake_flushed(
        &mut self,
        WakeAt { at, wake }: WakeAt<T>,
        tell: impl FnOnce(Asking, Box<T::Wake>) -> bool,
    ) -> Result<(), ClockFull> {
        let hash = Self::hash(&self.hasher, &wake);
        match (self.find(hash, &wake), at) {
            (Some(slot), None) => {
                self.forget(hash, slot);
                self.settle();
            }
            (Some(_), Some(_)) | (None, None) => {}
            (None, Some(_)) => {
                let slot = self.insert(hash, None, wake.another())?;
                if !tell(self.last, wake) {
                    self.forget(hash, slot);
                    self.settle();
                    return Err(ClockFull);
                }
            }
        }
        Ok(())
    }

    /// Take [`Ended`]: let the entry go, or keep it as lost when the grain was
    /// given up with its state, so that it counts once however often it asks
    /// again. A grain that forgot its entry meanwhile does not count, and one
    /// that asked anew since is still being told for its new entry, which
    /// stays.
    pub(super) fn ended(&mut self, Ended { wake, asking, told }: &Ended<T>) {
        let hash = Self::hash(&self.hasher, wake);
        let found = self.find(hash, wake);
        if let Some(slot) = found
            && self
                .entry(slot)
                .is_some_and(|entry| entry.asking == *asking)
        {
            if *told != (Told::Nowhere { kept: false }) {
                self.forget(hash, slot);
            } else if let Some(Some(entry)) = self.slots.get_mut(slot)
                && !entry.lost
            {
                entry.lost = true;
                self.lost += 1;
            }
        }
        self.settle();
    }

    /// Tell `told` how many grains were lost, once the clock holds no other.
    pub(super) fn settle_for(&mut self, told: Box<T::Settled>) {
        self.settling.push(told);
        self.settle();
    }

    /// Tell the drains that wait how many grains were lost, once no other is
    /// left, and let those go when a drain heard.
    pub(super) fn settle(&mut self) {
        if self.index.len() > self.lost {
            return;
        }
        let mut heard = false;
        for told in self.settling.drain(..) {
            heard |= told(self.lost);
        }
        if heard {
            self.slots.clear();
            self.free.clear();
            self.index.clear();
            self.lost = 0;
        }
    }
}

#[cfg(test)]
mod tests {
    use alloc::boxed::Box;
    use alloc::vec::Vec;
    use core::any::Any;
    use core::future::ready;
    use core::hash::Hasher;
    use core::time::Duration;

    use super::Asking;
    use super::Clock;
    use super::ClockConfig;
    use super::ClockFull;
    use super::Ended;
    use super::Steer;
    use super::Told;
    use super::WakeAt;
    use crate::binding::Capacity;
    use crate::binding::Channels;
    use crate::binding::LocalTask;
    use crate::clock::Local;
    use crate::clock::Wake;
    use crate::still::Wires;

    /// The wake-up of the grain of this number, which nobody hears.
    struct Numbered(u8);

    impl Wake<Local> for Numbered {
        fn due(&self, _: Duration) -> LocalTask {
            Box::pin(ready(()))
        }

        fn tell(&self) -> <Local as crate::flavor::Flavor>::Boxed<Told> {
            Box::pin(ready(Told::Answered))
        }

        fn another(&self) -> Box<dyn Wake<Local>> {
            Box::new(Self(self.0))
        }

        fn hash_into(&self, state: &mut dyn Hasher) {
            state.write_u8(self.0);
        }

        fn same(&self, other: &dyn Any) -> bool {
            other
                .downcast_ref::<Self>()
                .is_some_and(|other| other.0 == self.0)
        }

        fn as_any(&self) -> &dyn Any {
            self
        }
    }

    /// What a sleeper that was started holds.
    type Sleeper = (
        <Wires as Channels>::Receiver<Steer<Local>>,
        <Wires as Channels>::Sender<()>,
    );

    fn clock() -> Clock<Local, Wires> {
        Clock::new(&ClockConfig::default())
    }

    fn seconds(count: u64) -> Duration {
        Duration::from_secs(count)
    }

    /// Ask `clock` to wake grain `grain` at `at`, when a sleeper that is
    /// started goes to `sleeper`, or is refused when there is no such place.
    fn ask(
        clock: &mut Clock<Local, Wires>,
        grain: u8,
        at: Option<Duration>,
        sleeper: Option<&mut Option<Sleeper>>,
    ) -> Result<(), ClockFull> {
        let wake: Box<dyn Wake<Local>> = Box::new(Numbered(grain));
        let wake = WakeAt { at, wake };
        clock.wake_at(wake, |steered, alive| {
            sleeper.is_some_and(|sleeper| {
                assert!(sleeper.is_none(), "a second sleeper was started");
                *sleeper = Some((steered, alive));
                true
            })
        })
    }

    #[test]
    fn deadlines_that_no_sleeper_waits_for_are_refused() {
        let mut clock = clock();
        assert_eq!(
            ask(&mut clock, 1, Some(seconds(5)), None),
            Err(ClockFull),
            "the grain believes that it is woken"
        );
        assert!(clock.index.is_empty(), "the refused grain has an entry");
        assert_eq!(clock.timeline.first(), None);
        assert_eq!(ask(&mut clock, 1, None, None), Ok(()));

        let mut sleeper = None;
        let asked = ask(&mut clock, 1, Some(seconds(5)), Some(&mut sleeper));
        assert_eq!(asked, Ok(()));
        assert!(sleeper.is_some(), "the next deadline started no sleeper");
        assert_eq!(clock.index.len(), 1);
    }

    #[test]
    fn refused_deadlines_leave_the_one_before() {
        let mut clock = clock();
        let mut sleeper = None;
        let asked = ask(&mut clock, 1, Some(seconds(5)), Some(&mut sleeper));
        assert_eq!(asked, Ok(()));
        // Its executor is gone, and the next one finds no room.
        sleeper = None;
        assert_eq!(
            ask(&mut clock, 1, Some(seconds(3)), None),
            Err(ClockFull),
            "the grain believes that it is woken earlier"
        );
        let kept = clock.timeline.iter().map(|&(at, _)| at);
        assert!(kept.eq([seconds(5)]), "the grain lost its deadline");

        // Any grain that asks has the sleeper started for the earliest one.
        let asked = ask(&mut clock, 2, Some(seconds(9)), Some(&mut sleeper));
        assert_eq!(asked, Ok(()));
        assert!(sleeper.is_some());
        assert_eq!(clock.told, Some(seconds(5)));
    }

    #[test]
    fn a_sleeper_that_is_behind_is_not_replaced() {
        let mut clock = clock();
        let mut sleeper = None;
        let mut asks = |clock: &mut Clock<Local, Wires>, grain, at| {
            assert_eq!(
                ask(clock, grain, Some(seconds(at)), Some(&mut sleeper)),
                Ok(())
            );
        };
        asks(&mut clock, 1, 9);
        // The sleeper takes nothing it is sent from here on: a poke, the
        // answer to a `Tick` it sent before it, and the next poke.
        asks(&mut clock, 2, 8);
        clock.tick(seconds(1), |_, _| unreachable!("a second sleeper"));
        asks(&mut clock, 3, 7);
        asks(&mut clock, 4, 6);
        assert!(clock.sleeping());
    }

    /// What may happen to the one grain of a flushed clock.
    #[derive(Debug, Clone, Copy, PartialEq, Eq)]
    enum Event {
        /// Another drain begins.
        Flush,
        /// The grain asks for a deadline, and the spawner has room for the
        /// task telling it, or not.
        Asks { room: bool },
        /// The grain asks for none any more.
        Forgets,
        /// The clock hears of the end of a task that tells the grain for this
        /// entry.
        Ended(Asking, Told),
        /// A drain waits for the clock's count, or gave up doing so, which the
        /// clock learns only as it tells it.
        Settle { listens: bool },
    }

    /// What a flushed clock should hold for a grain.
    #[derive(Debug, Clone, Copy, PartialEq, Eq)]
    enum Held {
        Nothing,
        Telling(Asking),
        Lost(Asking),
    }

    /// A flushed clock of one grain, what is still on its way to it, and what
    /// it should do.
    struct Model {
        /// What happened, for the message of a failure.
        order: Vec<Event>,
        clock: Clock<Local, Wires>,
        held: Held,
        /// The entry each task telling the grain was started for, until the
        /// clock heard of its end.
        tasks: Vec<Asking>,
        /// The entries the grain had.
        askings: Vec<Asking>,
        /// Whether each drain that waits for a count still listens.
        waiting: Vec<bool>,
        tells: <Wires as Channels>::Sender<usize>,
        told: <Wires as Channels>::Receiver<usize>,
    }

    impl Model {
        /// The grain asked for a deadline, and the first drain began.
        fn flushed() -> Self {
            let mut clock = clock();
            let mut sleeper = None;
            let asked = ask(&mut clock, 1, Some(seconds(5)), Some(&mut sleeper));
            assert_eq!(asked, Ok(()));
            let (tells, told) = Wires::channel(Capacity::Unbounded);
            let tasks: Vec<_> = clock.flush().0.iter().map(|&(asking, _)| asking).collect();
            assert_eq!(tasks.len(), 1);
            Self {
                order: Vec::new(),
                clock,
                held: Held::Telling(tasks[0]),
                askings: tasks.clone(),
                tasks,
                waiting: Vec::new(),
                tells,
                told,
            }
        }

        /// What may happen next.
        fn next(&self) -> Vec<Event> {
            let mut events = Vec::from([
                Event::Flush,
                Event::Asks { room: true },
                Event::Asks { room: false },
                Event::Forgets,
                Event::Settle { listens: true },
                Event::Settle { listens: false },
            ]);
            // Tasks telling the grain for the same entry are alike.
            for &asking in &self.askings {
                if self.tasks.contains(&asking) {
                    events.extend(
                        [
                            Told::Answered,
                            Told::Nowhere { kept: true },
                            Told::Nowhere { kept: false },
                        ]
                        .map(|told| Event::Ended(asking, told)),
                    );
                }
            }
            events
        }

        fn wake(&mut self, at: Option<Duration>, room: bool) -> Result<(), ClockFull> {
            let wake: Box<dyn Wake<Local>> = Box::new(Numbered(1));
            let Self { clock, tasks, .. } = self;
            clock.wake_flushed(WakeAt { at, wake }, |asking, _| {
                tasks.extend(room.then_some(asking));
                room
            })
        }

        fn take(&mut self, event: Event) {
            self.order.push(event);
            match event {
                Event::Flush => {
                    let (due, _) = self.clock.flush();
                    let due: Vec<_> = due.into_iter().map(|(asking, _)| asking).collect();
                    let expected: &[_] = match &self.held {
                        Held::Telling(asking) => core::slice::from_ref(asking),
                        Held::Nothing | Held::Lost(_) => &[],
                    };
                    assert_eq!(due, expected, "a drain, after {:?}", self.order);
                    self.tasks.extend(due);
                }
                Event::Asks { room } => {
                    let before = self.tasks.len();
                    let asked = self.wake(Some(seconds(5)), room);
                    let absent = self.held == Held::Nothing;
                    let refused = absent && !room;
                    let expected = if refused { Err(ClockFull) } else { Ok(()) };
                    assert_eq!(asked, expected, "after {:?}", self.order);
                    let started = self.tasks.get(before).copied();
                    let expected = absent && room;
                    assert_eq!(started.is_some(), expected, "after {:?}", self.order);
                    if let Some(started) = started {
                        assert!(!self.askings.contains(&started), "an entry is known");
                        self.askings.push(started);
                        self.held = Held::Telling(started);
                    }
                }
                Event::Forgets => {
                    assert_eq!(self.wake(None, true), Ok(()));
                    self.held = Held::Nothing;
                }
                Event::Ended(asking, told) => {
                    let task = self.tasks.iter().position(|&task| task == asking);
                    assert!(task.is_some(), "no such task was out");
                    task.map(|task| self.tasks.remove(task));
                    let wake: Box<dyn Wake<Local>> = Box::new(Numbered(1));
                    self.clock.ended(&Ended { wake, asking, told });
                    let given_up = told == Told::Nowhere { kept: false };
                    self.held = match self.held {
                        Held::Telling(held) if held == asking && given_up => Held::Lost(held),
                        Held::Telling(held) if held == asking => Held::Nothing,
                        Held::Lost(held) if held == asking && !given_up => Held::Nothing,
                        held @ (Held::Nothing | Held::Telling(_) | Held::Lost(_)) => held,
                    };
                }
                Event::Settle { listens } => {
                    let tells = self.tells.clone();
                    self.waiting.push(listens);
                    self.clock.settling.push(Box::new(move |lost| {
                        assert!(Wires::try_send(&tells, lost).is_ok());
                        listens
                    }));
                    self.clock.settle();
                }
            }
        }

        /// Hold the clock against what it should have done.
        fn check(&mut self) {
            let order = &self.order;
            let told: Vec<_> = core::iter::from_fn(|| Wires::try_recv(&mut self.told)).collect();
            if let Held::Telling(asking) = self.held {
                let out = self.tasks.contains(&asking);
                assert!(out, "no task tells the grain after {order:?}");
                assert!(
                    told.is_empty(),
                    "a drain left a grain being told after {order:?}"
                );
            } else {
                let lost = usize::from(matches!(self.held, Held::Lost(_)));
                let expected: Vec<_> = self.waiting.iter().map(|_| lost).collect();
                assert_eq!(told, expected, "the drains' counts after {order:?}");
                if self.waiting.drain(..).any(|listens| listens) {
                    self.held = Held::Nothing;
                }
            }
            let entries = self.clock.slots.iter().flatten().map(|entry| {
                if entry.lost {
                    Held::Lost(entry.asking)
                } else {
                    Held::Telling(entry.asking)
                }
            });
            let entries: Vec<_> = entries.collect();
            let expected: &[_] = match &self.held {
                Held::Nothing => &[],
                held @ (Held::Telling(_) | Held::Lost(_)) => core::slice::from_ref(held),
            };
            assert_eq!(entries, expected, "the clock's entries after {order:?}");
            assert_eq!(self.clock.index.len(), expected.len(), "after {order:?}");
            let lost = usize::from(matches!(self.held, Held::Lost(_)));
            assert_eq!(self.clock.lost, lost, "after {order:?}");
        }
    }

    /// Every order of what happens to a grain of a flushed clock, for as many
    /// steps as it takes to have a second drain, a late [`Ended`] after the
    /// grain asked anew, and a drain that then asks for the count.
    ///
    /// A clock cannot be copied, so each order runs from its beginning.
    #[test]
    fn grains_asked_for_anew_are_told_until_their_own_task_ended() {
        const STEPS: usize = 6;
        let mut orders = Vec::from([Vec::new()]);
        while let Some(order) = orders.pop() {
            let mut model = Model::flushed();
            for &event in &order {
                model.take(event);
                model.check();
            }
            if order.len() < STEPS {
                orders.extend(model.next().into_iter().map(|event| {
                    let mut longer = order.clone();
                    longer.push(event);
                    longer
                }));
            }
        }
    }
}

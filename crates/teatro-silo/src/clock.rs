//! The clock of a silo: one pinned grain that wakes the grains asking it
//! when their deadline comes, and the only thing on the silo that sleeps
//! for them.
//!
//! A draining clock hands its grains over: see [`Clock`].

use alloc::boxed::Box;
use alloc::collections::BTreeSet;
use alloc::vec::Vec;
use core::any::Any;
use core::fmt;
use core::future::Future;
use core::future::poll_fn;
use core::future::ready;
use core::hash::BuildHasher as _;
use core::hash::Hasher;
use core::pin::Pin;
use core::pin::pin;
use core::task::Poll;
use core::time::Duration;

use futures_util::future::Either;
use futures_util::future::select;
use futures_util::stream::FuturesUnordered;
use futures_util::stream::StreamExt as _;
use hashbrown::DefaultHashBuilder;
use hashbrown::HashTable;
use teatro::Dispatch;
use teatro::Grain;
use teatro::Handle;
use teatro::LocalDispatch;
use teatro::LocalHandle;
use teatro::Message;
use teatro::NoReply;
use teatro::Pinned;
use teatro::SiloOnly;
use teatro::system::SpawnApi;

use crate::binding::Binding as _;
use crate::binding::Capacity;
use crate::binding::Channels;
use crate::binding::LocalTask;
use crate::binding::Route;
use crate::binding::SendTask;
use crate::binding::Silo;
use crate::config::HostConfig;
use crate::context::Cx;

/// What a [`Clock`] holds for one grain it wakes: how to tell that grain it
/// is due, and what tells it apart from every other grain the clock wakes,
/// of whatever interface.
///
/// `K` is the clock's flavor: [`Local`] on silos running local grains,
/// [`Shared`] on silos running `Send` grains.
pub trait Wake<K: ClockFlavor>: Any {
    /// The task telling the grain it is due, and waiting until the grain
    /// answered. When the grain did not answer, because the message was
    /// given up or refused, or no answer came within the response timeout,
    /// the task sends the clock [`Missed`] with a [`Wake`] of the same
    /// grain, again after each `retry` until the clock took it, so that the
    /// clock tells the grain again. The clock drops the task as it ends.
    fn due(&self, retry: Duration) -> K::Task;

    /// The task telling the grain, as its silo drains, that it is due once
    /// some silo hosts it, and waiting until the grain answered, or no silo
    /// can host it, or that is in doubt. It sends the clock nothing.
    fn tell(&self) -> K::Telling;

    /// Another [`Wake`] of the same grain.
    fn another(&self) -> Box<K::Wake>;

    /// Feed what tells the grain apart into `state`.
    fn hash_into(&self, state: &mut dyn Hasher);

    /// Whether `other` wakes the same grain.
    fn same(&self, other: &dyn Any) -> bool;

    /// This, as [`Any`], for [`same`](Self::same).
    fn as_any(&self) -> &dyn Any;
}

/// How telling a grain that it is due went, while its clock's silo drains.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Told {
    /// The grain answered.
    Answered,
    /// It did not, but some silo may still take it, or whether one may is in
    /// doubt, as when the directory did not answer once.
    Missed,
    /// Every answer of the directory during a whole response timeout named no
    /// silo that could host it; or the silo has no network, and so no other
    /// to host the grain.
    Nowhere {
        /// Whether the grain's state
        /// [outlives this silo](crate::Stores::outlives_silo).
        kept: bool,
    },
}

/// How a [`Clock`] runs: the task its sleeper runs to tell a grain it is
/// due, and the [`Wake`] it keeps for that grain.
pub trait ClockFlavor: Sized + 'static {
    /// The task telling a grain it is due.
    type Task: Future<Output = ()> + Unpin + 'static;
    /// The task telling a grain it is due, and how that went.
    type Telling: Future<Output = Told> + Unpin + 'static;
    /// The [`Wake`] of a grain, boxed in a [`WakeAt`].
    type Wake: ?Sized + Wake<Self>;
    /// What takes what a clock hands over, boxed in a [`Flush`].
    type HandOver: ?Sized + FnOnce(Flushed<Self>);
    /// What takes the count of a [`Settle`], boxed in it, and tells whether
    /// anybody still wants it.
    type Settled: ?Sized + FnOnce(usize) -> bool;
}

/// The clock of a silo running local grains, whose tasks are
/// [`LocalTask`]s.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum Local {}

/// The clock of a silo running `Send` grains, whose tasks are
/// [`SendTask`]s.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum Shared {}

impl ClockFlavor for Local {
    type Task = LocalTask;
    type Telling = Pin<Box<dyn Future<Output = Told>>>;
    type Wake = dyn Wake<Self>;
    type HandOver = dyn FnOnce(Flushed<Self>);
    type Settled = dyn FnOnce(usize) -> bool;
}

impl ClockFlavor for Shared {
    type Task = SendTask;
    type Telling = Pin<Box<dyn Future<Output = Told> + Send>>;
    type Wake = dyn Wake<Self> + Send + Sync;
    type HandOver = dyn FnOnce(Flushed<Self>) + Send;
    type Settled = dyn FnOnce(usize) -> bool + Send + Sync;
}

/// The silo's clock, as grains reach it: it wakes each grain that asks
/// with [`WakeAt`] once its deadline comes, running the [`Wake::due`] task
/// the grain left with it.
#[teatro::interface(
    name = "_teatro.clock",
    version = 1,
    key = (),
    placement = SiloOnly,
)]
pub trait ClockApi<T: ClockFlavor> {
    #[accepts]
    #[local]
    fn wake_at(_: WakeAt<T>);
    #[accepts]
    #[local]
    fn tick(_: Tick);
    #[accepts]
    #[local]
    fn slots(_: Slots);
    #[accepts]
    #[local]
    fn sleeping(_: Sleeping);
    #[accepts]
    #[local]
    fn flush(_: Flush<T>);
    #[accepts]
    #[local]
    fn ended(_: Ended<T>);
    #[accepts]
    #[local]
    fn settle(_: Settle<T>);
    #[accepts]
    #[local]
    fn missed(_: Missed<T>);
}

/// Wake the grain of `wake` at `at`, on the silo's clock, replacing the
/// deadline it had there; `None` forgets the grain.
pub struct WakeAt<T: ClockFlavor> {
    /// When the grain is due, on the binding's clock; `None` forgets it.
    pub at: Option<Duration>,
    /// The grain, and how to tell it.
    pub wake: Box<T::Wake>,
}

impl<T: ClockFlavor> fmt::Debug for WakeAt<T> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("WakeAt")
            .field("at", &self.at)
            .finish_non_exhaustive()
    }
}

impl<T: ClockFlavor> Message for WakeAt<T> {
    const NAME: &'static str = "_teatro.clock.wake_at";
    type Reply = Result<(), ClockFull>;
}

/// The clock took no deadline: it already wakes as many grains as its
/// [`ClockConfig::entries`] allows, or the silo's spawner did not take the
/// task it needs: its sleeper, when none runs yet, or, flushed as its silo
/// drains, the one telling the grain at once that it is due. The clock then
/// holds what it held before: nothing for a grain it did not know, and the
/// deadline it had for one it knew. A reminder grain refuses the start that
/// asked, or does not answer the `Due` that woke it, so that its sender tells
/// it again.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct ClockFull;

/// The grain of `wake` did not answer that it was told it is due: the
/// message was given up, by a link, a full mailbox, a fence or a drain, or
/// no answer came within the response timeout. What the task telling it
/// sends the clock, which tells the grain again after its
/// [`ClockConfig::retry`], unless the grain asked for a deadline or forgot
/// its entry meanwhile.
pub struct Missed<T: ClockFlavor> {
    /// The grain, and how to tell it.
    pub wake: Box<T::Wake>,
}

impl<T: ClockFlavor> fmt::Debug for Missed<T> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Missed").finish_non_exhaustive()
    }
}

impl<T: ClockFlavor> Message for Missed<T> {
    const NAME: &'static str = "_teatro.clock.missed";
    type Reply = ();
}

/// What the clock's sleeper sends when it wakes up: the clock hands it, over
/// their channel, the tasks telling the grains whose deadline passed, and
/// the next deadline to sleep until.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Tick;

impl Message for Tick {
    const NAME: &'static str = "_teatro.clock.tick";
    type Reply = ();
}

/// What the clock tells its sleeper.
pub(crate) enum Steer<T: ClockFlavor> {
    /// A grain asked for a deadline earlier than the one it sleeps until:
    /// send [`Tick`] again.
    Poke,
    /// The answer to [`Tick`]: a task telling each grain whose deadline
    /// passed, and the earliest deadline still held.
    Ticked(Vec<T::Task>, Option<Duration>),
}

/// How many grains the clock holds an entry for, due or not.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Slots;

impl Message for Slots {
    const NAME: &'static str = "_teatro.clock.slots";
    type Reply = usize;
}

/// Whether the clock's sleeper task runs.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Sleeping;

impl Message for Sleeping {
    const NAME: &'static str = "_teatro.clock.sleeping";
    type Reply = bool;
}

/// Hand over every grain the clock wakes, as its silo drains: the clock
/// forgets their deadlines, stops its sleeper, and from then on wakes at once
/// every grain that asks it for a deadline, wherever that grain lives next.
/// It holds each until it [`Ended`]. The silo sends it once a drain starts,
/// and a later drain has it hand over anew those it still holds.
pub struct Flush<T: ClockFlavor> {
    /// Takes what the clock hands over, within the clock's turn.
    pub hand_over: Box<T::HandOver>,
}

impl<T: ClockFlavor> fmt::Debug for Flush<T> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Flush").finish_non_exhaustive()
    }
}

impl<T: ClockFlavor> Message for Flush<T> {
    const NAME: &'static str = "_teatro.clock.flush";
    type Reply = ();
}

/// Telling the grain of `wake`, as its silo drains, that it is due came to an
/// end, as `told`, which is not [`Told::Missed`]: the clock lets go of it.
/// What the task telling it sends.
pub struct Ended<T: ClockFlavor> {
    /// The grain.
    pub wake: Box<T::Wake>,
    /// How that went.
    pub told: Told,
}

impl<T: ClockFlavor> fmt::Debug for Ended<T> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Ended")
            .field("told", &self.told)
            .finish_non_exhaustive()
    }
}

impl<T: ClockFlavor> Message for Ended<T> {
    const NAME: &'static str = "_teatro.clock.ended";
    type Reply = ();
}

/// Tell `told`, once a flushed clock tells no grain any more, how many it
/// gave up whose state ends with the silo, since it last told a drain that
/// still listened, leaving out those that asked for no deadline since. A drain
/// sends it once every activation retired, as those may ask the clock for
/// deadlines until then.
pub struct Settle<T: ClockFlavor> {
    /// Takes the count, within a turn of the clock.
    pub told: Box<T::Settled>,
}

impl<T: ClockFlavor> fmt::Debug for Settle<T> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Settle").finish_non_exhaustive()
    }
}

impl<T: ClockFlavor> Message for Settle<T> {
    const NAME: &'static str = "_teatro.clock.settle";
    type Reply = ();
}

/// What a [`Clock`] hands over when flushed.
pub struct Flushed<T: ClockFlavor> {
    /// A task telling each grain the clock woke, due or not, that it is
    /// due, so that it learns its deadline again where it lives next, until
    /// the grain [answered](Told::Answered) or can live
    /// [nowhere](Told::Nowhere), and then sending the clock [`Ended`].
    pub due: Vec<T::Task>,
    /// A task that ends once the clock's sleeper ended, if it had one.
    pub sleeper: Option<T::Task>,
}

impl<T: ClockFlavor> fmt::Debug for Flushed<T> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Flushed")
            .field("due", &self.due.len())
            .field("sleeper", &self.sleeper.is_some())
            .finish()
    }
}

/// Settings of a silo's [`Clock`].
#[derive(Debug, Clone, Copy, PartialEq, Eq, bon::Builder)]
pub struct ClockConfig {
    /// How many grains the clock holds an entry for at once. A grain keeps
    /// its entry from its first [`WakeAt`] until it forgets it, also while
    /// it is being told it is due; one more is refused with [`ClockFull`], as
    /// is any whose deadline finds no sleeper running and no room in the
    /// silo's spawner to start one.
    /// The [`Lookout`](crate::Lookout) of each type of timer whose store
    /// outlives the silo keeps one too, from when the silo starts.
    #[builder(default = Capacity::Unbounded)]
    pub entries: Capacity,
    /// How long after a grain did not answer that it was told it is due the
    /// clock tells it again, for as long as the grain neither asks for a
    /// deadline nor forgets its entry. A grain is told again only when it
    /// did not answer, so it is told once more than it needed only when it
    /// took the message but its answer was lost or came after the response
    /// timeout: at most once per `retry` while that lasts.
    ///
    /// Also how long the clock's sleeper waits before it asks again what is
    /// due, and a task telling a grain before it says again that the grain did
    /// not answer, when the clock's mailbox had no room for that during a
    /// whole response timeout. A grain is then told that it is due up to that
    /// much later still, unless the clock wakes the sleeper before. A drain
    /// waits as long before it sends the clock again what had no room, so it
    /// ends up to that much later each time one had none.
    #[builder(default = Duration::from_secs(1))]
    pub retry: Duration,
    /// Settings of the clock's host.
    #[builder(default = HostConfig::builder().build())]
    pub host: HostConfig,
}

impl Default for ClockConfig {
    fn default() -> Self {
        Self::builder().build()
    }
}

/// The grains a clock hands over as it is flushed.
type Wakes<T> = Vec<Box<<T as ClockFlavor>::Wake>>;

/// One grain the clock wakes.
struct Entry<T: ClockFlavor> {
    /// Its deadline; `None` once it was told and has not asked again.
    at: Option<Duration>,
    wake: Box<T::Wake>,
    /// Whether the grain was given up with its state as its silo drains.
    lost: bool,
}

/// The grain behind [`ClockApi`]: one per silo, holding one entry per grain
/// it wakes, whatever the grain's interface, and keeping a single task of
/// its silo, its sleeper, that sleeps until the earliest deadline.
///
/// The sleeper asks the clock for what is due with [`Tick`], runs the tasks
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
/// [`retry`](ClockConfig::retry), as [`Missed`] asks, unless it asked for a
/// deadline meanwhile. So a grain may be told it is due more often than
/// needed: once per `retry` for as long as it takes the message but its
/// answer does not come back.
///
/// A clock whose mailbox is bounded and stays full wakes its grains late: for
/// as long as the clock is there, its sleeper asks again after the same
/// `retry`, and so does a task whose [`Missed`] had no room. A drain sends
/// [`Flush`] and [`Settle`] again in the same way, until its window passed, so
/// one without a window waits for as long as the clock takes no message. A
/// wake-up is lost with the silo of its clock.
///
/// When its silo drains, the clock is sent [`Flush`]: it ends its sleeper and
/// hands back a task telling every grain it holds an entry for that it is
/// due, again after each `retry` until the grain answered or was given up,
/// when the task sends [`Ended`], again after each `retry` while the clock has
/// no room for it, and the clock lets the entry go, or keeps
/// that of a grain lost with its state until a drain heard of it. Each grain
/// told so is then activated where it lives next, through the draining
/// silo's activators, and asks the clock of that silo for its deadline. From
/// then on a grain that asks this clock for a deadline, as one still retiring
/// may, is told at once in the same way, unless it is being told already.
/// Drains wait until no grain is being told, as [`Settle`] says, a later drain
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
    retry: Duration,
    slots: Vec<Option<Entry<T>>>,
    free: Vec<usize>,
    index: HashTable<usize>,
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
    flushed: bool,
    /// How many of the entries are of lost grains.
    lost: usize,
    /// The drains waiting until no grain is being told.
    settling: Vec<Box<T::Settled>>,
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
        let entry = Entry {
            at,
            wake,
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
    fn wake_at(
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

    /// Take [`Missed`] at `now`, unless the clock was flushed, as every grain
    /// is being told then: tell the grain of `wake` again after the
    /// retry, unless it asked for a deadline since it was told, or forgot
    /// its entry; `true` when the sleeper must wake up to learn of an
    /// earlier deadline.
    fn missed(&mut self, now: Duration, wake: &T::Wake) -> bool {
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

    /// Take [`Tick`] at `now`: hand the sleeper the tasks telling the
    /// grains that are due, keeping their entries without a deadline, or
    /// keep their deadlines for the next sleeper when the sleeper is gone.
    fn tick(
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
    fn poke(&mut self, start: impl FnOnce(C::Receiver<Steer<T>>, C::Sender<()>) -> bool) -> bool {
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
    fn sleeping(&self) -> bool {
        self.sleeper
            .as_ref()
            .is_some_and(|sleeper| C::room(sleeper).is_some())
    }

    /// Start a sleeper with `start`, which sends [`Tick`] first and holds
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

    /// Take [`Flush`]: forget every deadline, handing back what wakes the
    /// grains, stop the sleeper, handing back what closes once it ended, and
    /// from then on keep no deadline.
    fn flush(&mut self) -> (Wakes<T>, Option<C::Receiver<()>>) {
        self.flushed = true;
        let entries = self.slots.iter_mut().flatten();
        let due = entries
            .filter(|entry| !entry.lost)
            .map(|entry| {
                entry.at = None;
                entry.wake.another()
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
    fn wake_flushed(
        &mut self,
        WakeAt { at, wake }: WakeAt<T>,
        tell: impl FnOnce(Box<T::Wake>) -> bool,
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
                if !tell(wake) {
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
    /// again. A grain that forgot its entry meanwhile does not count.
    fn ended(&mut self, Ended { wake, told }: &Ended<T>) {
        let hash = Self::hash(&self.hasher, wake);
        if let Some(slot) = self.find(hash, wake) {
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

    /// Tell the drains that wait how many grains were lost, once no other is
    /// left, and let those go when a drain heard.
    fn settle(&mut self) {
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

/// Tell the grain of `wake`, as its silo drains, that it is due, again after
/// each `retry`, until it answered or no silo can host it: the outcome is
/// never [`Told::Missed`].
async fn tell_until<S: Silo, T: ClockFlavor>(
    silo: &'static S,
    wake: &T::Wake,
    retry: Duration,
) -> Told {
    loop {
        match wake.tell().await {
            Told::Missed => silo.binding().sleep(retry).await,
            told @ (Told::Answered | Told::Nowhere { .. }) => return told,
        }
    }
}

/// Wait until `ended` closes, as the sleeper holding its sender ends.
async fn until_ended<C: Channels>(mut ended: C::Receiver<()>) {
    while C::recv(&mut ended).await.is_some() {}
}

/// Wait until `at`, or until poked: `false` once the clock is gone, also when
/// `at` has passed.
async fn sleep_until<S: Silo, T: ClockFlavor>(
    silo: &'static S,
    at: Option<Duration>,
    steered: &mut <<S::Binding as crate::binding::Binding>::Channels as Channels>::Receiver<
        Steer<T>,
    >,
) -> bool {
    type C<S> = <<S as Silo>::Binding as crate::binding::Binding>::Channels;
    let poked = poll_fn(|cx| C::<S>::poll_recv(steered, cx));
    match at {
        Some(at) => {
            let sleeping = silo
                .binding()
                .sleep(at.saturating_sub(silo.binding().now()));
            match select(pin!(poked), pin!(sleeping)).await {
                Either::Left((Some(_), _)) | Either::Right(((), _)) => true,
                Either::Left((None, _)) => false,
            }
        }
        None => poked.await.is_some(),
    }
}

/// Wait for `wait`, telling the grains in `telling` meanwhile, each as soon
/// as it can be told, none waiting for another.
async fn telling_while<W: Future, T: Future<Output = ()> + Unpin>(
    telling: &mut FuturesUnordered<T>,
    wait: W,
) -> W::Output {
    let mut wait = pin!(wait);
    poll_fn(|cx| {
        while let Poll::Ready(Some(())) = telling.poll_next_unpin(cx) {}
        wait.as_mut().poll(cx)
    })
    .await
}

/// Wait for the clock's answer to [`Tick`]: `None` once the clock is gone.
async fn ticked<S: Silo, T: ClockFlavor>(
    steered: &mut <<S::Binding as crate::binding::Binding>::Channels as Channels>::Receiver<
        Steer<T>,
    >,
) -> Option<(Vec<T::Task>, Option<Duration>)> {
    type C<S> = <<S as Silo>::Binding as crate::binding::Binding>::Channels;
    loop {
        match C::<S>::recv(steered).await? {
            Steer::Poke => {}
            Steer::Ticked(due, next) => return Some((due, next)),
        }
    }
}

duplicate::duplicate! {
    [
        flavor route_trait handle_trait task kind post_fn pin_all_path maybe_send post_bounds shared_bounds;
        [local] [Route] [LocalHandle] [LocalTask] [Local] [post_local] [crate::activation::local::PinAll] [] [] [];
        [shared] [crate::SharedRoute] [Handle] [SendTask] [Shared] [post] [crate::activation::shared::PinAll] [+ Send] [
            S: crate::SharedRoute<ClockApi<Shared>>,
            crate::host::ReplySender<S>: Sync,
            <crate::host::ChannelsOf<S> as Channels>::Sender<Vec<SendTask>>: Send,
        ] [
            S: crate::SharedRoute<ClockApi<Shared>>,
            <crate::host::ChannelsOf<S> as Channels>::Sender<Steer<Shared>>: Send + Sync,
            <crate::host::ChannelsOf<S> as Channels>::Receiver<Steer<Shared>>: Send,
        ];
    ]
    pub(crate) mod flavor {
        use teatro::{GrainId, GrainInterface, Message, Receives};

        use futures_util::stream::FuturesUnordered;

        use alloc::boxed::Box;
        use alloc::vec::Vec;

        use futures_util::future::{Either, join_all, select};
        use futures_util::stream::StreamExt as _;

        use super::{Clock, ClockApi, ClockConfig, ClockFlavor, Ended, Flush, Flushed, Missed, Settle, Steer, Tick, sleep_until, tell_until, telling_while, ticked};
        use teatro::system::SpawnApi;

        use crate::binding::{Binding as _, Capacity, Channels, Route, Silo, task};
        use pin_all_path as _;
        use crate::crash::fatal;
        use crate::spawner::spawn_detached;
        use super::kind;
        use crate::context::Client;
        use crate::cluster::Sends;
        use crate::host::{Boot, Drained, Host, Reply, Target};

        /// Start the [`sleeper`] of the silo's clock; `false` when the
        /// spawner did not take it. It is the clock's own loop, so that a
        /// panic in it ends the process, as one in a turn does.
        pub(crate) fn start_sleeper<S>(
            silo: &'static S,
            steered: <crate::host::ChannelsOf<S> as Channels>::Receiver<Steer<kind>>,
            alive: <crate::host::ChannelsOf<S> as Channels>::Sender<()>,
            retry: core::time::Duration,
        ) -> bool
        where
            S: Route<ClockApi<kind>> + Route<SpawnApi<task>>,
            shared_bounds
        {
            let sleeper: task = Box::pin(fatal("the sleeper of the clock", sleeper::<S>(silo, steered, alive, retry)));
            spawn_detached(silo, sleeper)
        }

        /// The sleeper of the silo's clock: asks it what is due, tells
        /// those grains, and sleeps until the next deadline or a poke. A
        /// clock that did not take the question is asked again after
        /// `retry`, or once it pokes. It holds `alive` until it ends, once
        /// the clock let go of the channel it steers it by.
        pub(crate) async fn sleeper<S>(
            silo: &'static S,
            mut steered: <crate::host::ChannelsOf<S> as Channels>::Receiver<Steer<kind>>,
            alive: <crate::host::ChannelsOf<S> as Channels>::Sender<()>,
            retry: core::time::Duration,
        ) where
            S: Route<ClockApi<kind>>,
            shared_bounds
        {
            let _alive = alive;
            let clock = GrainId::<ClockApi<kind>>::new(());
            let mut telling = FuturesUnordered::new();
            loop {
                let asked = Client::new(silo).post_fn(&clock, Tick);
                if telling_while(&mut telling, asked).await.is_err() {
                    // The clock is gone only once its channel closes: it may
                    // have had no room.
                    let again = silo.binding().now().saturating_add(retry);
                    let waited = sleep_until::<S, kind>(silo, Some(again), &mut steered);
                    if !telling_while(&mut telling, waited).await {
                        return;
                    }
                    continue;
                }
                let answered = ticked::<S, kind>(&mut steered);
                let Some((due, next)) = telling_while(&mut telling, answered).await else {
                    return;
                };
                telling.extend(due);
                let slept = sleep_until::<S, kind>(silo, next, &mut steered);
                if !telling_while(&mut telling, slept).await {
                    return;
                }
            }
        }

        /// Host the silo's [`Clock`], configured by `config`: the one
        /// grain of the silo that sleeps until the deadlines of the
        /// grains asking it, such as the reminder grains keeping timers.
        /// Its sleeper starts with the first deadline.
        ///
        /// The silo routes `ClockApi` of the flavor's task type through
        /// the host returned.
        ///
        /// When the silo drains, the clock hands every grain it wakes
        /// over to the silo where that grain lives next: it tells each one
        /// it is due, through the silo's activators, which send it on to
        /// that silo, and the grain asks that silo's clock for its
        /// deadline. A grain that did not answer, because its message was
        /// given up on its way, waiting for a grain still retiring or for
        /// the directory, or because no clock keeps its deadline, is told
        /// again after the clock's retry, unless no silo can host it: see
        /// [`Clock`](crate::Clock). The drain returns once each grain
        /// answered or was given up and the clock's sleeper ended, when the
        /// clock holds no entry, or at its window. While the clock's bounded
        /// mailbox has no room, the drain asks it again after each retry, and
        /// waits for no clock that is gone, but is then
        /// [cut short](Drained::cut_short), as nothing tells whether the clock
        /// left a grain behind. The grains are told by a
        /// task of their own, which a drain cut short by its window leaves
        /// running, telling them again for as long as the drained silo runs:
        /// a later drain waits for them, and one still unanswered when the
        /// silo stops is lost. A grain whose state stays in the drained silo's own store, such as a reminder grain on
        /// [`MemoryStores`](crate::MemoryStores), forgets its deadlines on
        /// the next silo.
        pub fn clock<S>(boot: &mut Boot<S>, config: ClockConfig) -> Host<ClockApi<kind>, S>
        where
            S: Silo + Route<ClockApi<kind>> + Route<SpawnApi<task>>,
            Clock<kind, crate::host::ChannelsOf<S>>: pin_all_path<S, Interface = ClockApi<kind>>,
            post_bounds
        {
            let retry = config.retry;
            boot.on_drain(move |silo| flush::<S>(silo, retry));
            boot.on_moved(move |silo, until| settled::<S>(silo, until, retry));
            Clock::<kind, crate::host::ChannelsOf<S>>::new(&config).hosted(boot, config.host)
        }

        /// Post `msg` to the silo's clock, again after each `retry` until the
        /// clock had room for it, which takes it once, or is gone, which drops
        /// it.
        async fn post_until<S, M>(silo: &'static S, mut msg: M, retry: core::time::Duration)
        where
            S: route_trait<ClockApi<kind>>,
            ClockApi<kind>: Receives<M> + GrainInterface<Key = (), Placement: Sends<S, ClockApi<kind>, M>>,
            M: Message maybe_send,
        {
            let clock = GrainId::<ClockApi<kind>>::new(());
            while let Err(refused) = Client::new(silo).post_fn(&clock, msg).await {
                if gone(silo) {
                    return;
                }
                msg = refused.into_message();
                silo.binding().sleep(retry).await;
            }
        }

        /// Whether the silo's clock takes no message any more.
        fn gone<S: Route<ClockApi<kind>>>(silo: &'static S) -> bool {
            match Route::<ClockApi<kind>>::host(silo).target(silo, &()) {
                Target::Grain(mailbox) => crate::host::ChannelsOf::<S>::room(mailbox).is_none(),
                Target::Refused | Target::Activator(_) => true,
            }
        }

        /// Tell the silo's clock that the grain of `wake` did not answer, again
        /// after each `retry` until the clock had room for it or is gone.
        pub(crate) async fn missed<S>(
            silo: &'static S,
            wake: Box<<kind as ClockFlavor>::Wake>,
            retry: core::time::Duration,
        ) where
            S: route_trait<ClockApi<kind>>,
        {
            post_until(silo, Missed::<kind> { wake }, retry).await;
        }

        /// Tell the grain of `wake` until that [`Ended`], and tell the clock.
        pub(crate) fn telling<S>(
            silo: &'static S,
            wake: Box<<kind as ClockFlavor>::Wake>,
            retry: core::time::Duration,
        ) -> task
        where
            S: Route<ClockApi<kind>>,
            shared_bounds
        {
            Box::pin(fatal("a wake-up of the clock", async move {
                let told = tell_until::<S, kind>(silo, &*wake, retry).await;
                post_until(silo, Ended::<kind> { wake, told }, retry).await;
            }))
        }

        /// Wait until the silo's flushed clock holds no grain, or until
        /// `until`, and tell how many it gave up with their state. A clock
        /// without room is asked again after each `retry`.
        async fn settled<S>(
            silo: &'static S,
            until: Option<core::time::Duration>,
            retry: core::time::Duration,
        ) -> Drained
        where
            S: Route<ClockApi<kind>>,
            post_bounds
        {
            type C<S> = crate::host::ChannelsOf<S>;
            let (tells, mut heard) = C::<S>::channel::<Result<Reply, teatro::CallError>>(Capacity::ONE);
            let settle = Settle::<kind> {
                told: Box::new(move |lost| C::<S>::try_send(&tells, Ok(Reply(Box::new(lost)))).is_ok()),
            };
            let settling = async {
                post_until(silo, settle, retry).await;
                C::<S>::recv(&mut heard).await
            };
            let told = match until {
                None => settling.await,
                Some(until) => {
                    let lapsed = silo.binding().sleep(until.saturating_sub(silo.binding().now()));
                    match select(core::pin::pin!(settling), core::pin::pin!(lapsed)).await {
                        Either::Left((told, _)) => told,
                        Either::Right(_) => None,
                    }
                }
            };
            // The clock forgets a count that it could send, so one sent just
            // as the window passed is read, and later ones are refused.
            let told = told.or_else(|| {
                C::<S>::close(&mut heard);
                C::<S>::try_recv(&mut heard)
            });
            let lost = told.and_then(Result::ok);
            let lost = lost.and_then(|lost| crate::context::downcast::<usize>(lost).ok());
            // Without a count, by the window or as the clock is gone, grains
            // may be left behind.
            Drained {
                unwoken: lost.unwrap_or_default(),
                cut_short: lost.is_none(),
                ..Drained::default()
            }
        }

        /// Flush the silo's clock, have every grain it woke told, each as
        /// soon as it can be, and wait until its sleeper ended. A clock
        /// without room is asked again after each `retry`.
        async fn flush<S>(silo: &'static S, retry: core::time::Duration)
        where
            S: Route<ClockApi<kind>> + Route<SpawnApi<task>>,
            post_bounds
        {
            type C<S> = crate::host::ChannelsOf<S>;
            let (handed, mut taken) = C::<S>::channel::<Vec<task>>(Capacity::ONE);
            let flush = Flush::<kind> {
                hand_over: Box::new(move |Flushed { due, sleeper }| {
                    let telling = due.into_iter().collect::<FuturesUnordered<_>>().collect::<()>();
                    let telling: task = Box::pin(telling);
                    let mut awaited: Vec<task> = Vec::new();
                    if let Err(telling) = crate::spawner::try_spawn_detached(silo, telling) {
                        awaited.push(telling);
                    }
                    awaited.extend(sleeper);
                    let _drain_given_up = C::<S>::try_send(&handed, awaited);
                }),
            };
            post_until(silo, flush, retry).await;
            if let Some(awaited) = C::<S>::recv(&mut taken).await {
                join_all(awaited).await;
            }
        }
    }

    impl<S> handle_trait<Flush<kind>, Cx<S, ClockApi<kind>>> for Clock<kind, crate::host::ChannelsOf<S>>
    where
        S: Route<ClockApi<kind>>,
        shared_bounds
    {
        fn handle(
            &mut self,
            Flush { hand_over }: Flush<kind>,
            cx: &mut Cx<S, ClockApi<kind>>,
        ) -> impl Future<Output = Result<(), NoReply>> maybe_send {
            let silo = cx.silo();
            let retry = self.retry;
            let (wakes, ended) = self.flush();
            let due = wakes
                .into_iter()
                .map(|wake| flavor::telling::<S>(silo, wake, retry))
                .collect();
            let sleeper = ended.map(|ended| -> task {
                Box::pin(until_ended::<crate::host::ChannelsOf<S>>(ended))
            });
            hand_over(Flushed { due, sleeper });
            ready(Ok(()))
        }
    }

    impl<S> handle_trait<Ended<kind>, Cx<S, ClockApi<kind>>> for Clock<kind, crate::host::ChannelsOf<S>>
    where
        S: Route<ClockApi<kind>>,
        shared_bounds
    {
        fn handle(
            &mut self,
            ended: Ended<kind>,
            _: &mut Cx<S, ClockApi<kind>>,
        ) -> impl Future<Output = Result<(), NoReply>> maybe_send {
            self.ended(&ended);
            ready(Ok(()))
        }
    }

    impl<S> handle_trait<Settle<kind>, Cx<S, ClockApi<kind>>> for Clock<kind, crate::host::ChannelsOf<S>>
    where
        S: Route<ClockApi<kind>>,
        shared_bounds
    {
        fn handle(
            &mut self,
            Settle { told }: Settle<kind>,
            _: &mut Cx<S, ClockApi<kind>>,
        ) -> impl Future<Output = Result<(), NoReply>> maybe_send {
            self.settling.push(told);
            self.settle();
            ready(Ok(()))
        }
    }

    impl<S> handle_trait<Missed<kind>, Cx<S, ClockApi<kind>>> for Clock<kind, crate::host::ChannelsOf<S>>
    where
        S: Route<ClockApi<kind>> + Route<SpawnApi<task>>,
        shared_bounds
    {
        fn handle(
            &mut self,
            Missed { wake }: Missed<kind>,
            cx: &mut Cx<S, ClockApi<kind>>,
        ) -> impl Future<Output = Result<(), NoReply>> maybe_send {
            let silo = cx.silo();
            let retry = self.retry;
            if self.missed(silo.binding().now(), &*wake) {
                self.poke(|steered, alive| flavor::start_sleeper(silo, steered, alive, retry));
            }
            ready(Ok(()))
        }
    }

    impl<S> handle_trait<WakeAt<kind>, Cx<S, ClockApi<kind>>> for Clock<kind, crate::host::ChannelsOf<S>>
    where
        S: Route<ClockApi<kind>> + Route<SpawnApi<task>>,
        shared_bounds
    {
        fn handle(
            &mut self,
            wake: WakeAt<kind>,
            cx: &mut Cx<S, ClockApi<kind>>,
        ) -> impl Future<Output = Result<Result<(), ClockFull>, NoReply>> maybe_send {
            let silo = cx.silo();
            let retry = self.retry;
            if self.flushed {
                let woken = self.wake_flushed(wake, |wake| {
                    crate::spawner::spawn_detached(silo, flavor::telling::<S>(silo, wake, retry))
                });
                return ready(Ok(woken));
            }
            let woken = self.wake_at(wake, |steered, alive| {
                flavor::start_sleeper(silo, steered, alive, retry)
            });
            ready(Ok(woken))
        }
    }

    impl<S> handle_trait<Tick, Cx<S, ClockApi<kind>>> for Clock<kind, crate::host::ChannelsOf<S>>
    where
        S: Route<ClockApi<kind>> + Route<SpawnApi<task>>,
        shared_bounds
    {
        fn handle(
            &mut self,
            Tick: Tick,
            cx: &mut Cx<S, ClockApi<kind>>,
        ) -> impl Future<Output = Result<(), NoReply>> maybe_send {
            let silo = cx.silo();
            let retry = self.retry;
            self.tick(silo.binding().now(), |steered, alive| {
                flavor::start_sleeper(silo, steered, alive, retry)
            });
            ready(Ok(()))
        }
    }

    impl<S> handle_trait<Slots, Cx<S, ClockApi<kind>>> for Clock<kind, crate::host::ChannelsOf<S>>
    where
        S: Route<ClockApi<kind>>,
        shared_bounds
    {
        fn handle(
            &mut self,
            Slots: Slots,
            _: &mut Cx<S, ClockApi<kind>>,
        ) -> impl Future<Output = Result<usize, NoReply>> maybe_send {
            ready(Ok(self.index.len()))
        }
    }

    impl<S> handle_trait<Sleeping, Cx<S, ClockApi<kind>>> for Clock<kind, crate::host::ChannelsOf<S>>
    where
        S: Route<ClockApi<kind>>,
        shared_bounds
    {
        fn handle(
            &mut self,
            Sleeping: Sleeping,
            _: &mut Cx<S, ClockApi<kind>>,
        ) -> impl Future<Output = Result<bool, NoReply>> maybe_send {
            ready(Ok(self.sleeping()))
        }
    }
}

#[cfg(test)]
mod tests {
    use alloc::boxed::Box;
    use core::any::Any;
    use core::future::ready;
    use core::hash::Hasher;
    use core::time::Duration;

    use super::Clock;
    use super::ClockConfig;
    use super::ClockFull;
    use super::Local;
    use super::Steer;
    use super::Told;
    use super::Wake;
    use super::WakeAt;
    use crate::binding::Channels;
    use crate::binding::LocalTask;
    use crate::still::Wires;

    /// The wake-up of the grain of this number, which nobody hears.
    struct Numbered(u8);

    impl Wake<Local> for Numbered {
        fn due(&self, _: Duration) -> LocalTask {
            Box::pin(ready(()))
        }

        fn tell(&self) -> <Local as super::ClockFlavor>::Telling {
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
}

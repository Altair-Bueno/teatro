//! The clock of a silo: one pinned grain that wakes the grains asking it
//! when their deadline comes, and the only thing on the silo that sleeps
//! for them.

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
use crate::spawner::spawn_detached;

/// What a [`Clock`] holds for one grain it wakes: how to tell that grain it
/// is due, and what tells it apart from every other grain the clock wakes,
/// of whatever interface.
///
/// `K` is the clock's flavor: [`Local`] on silos running local grains,
/// [`Shared`] on silos running `Send` grains.
pub trait Wake<K: ClockFlavor>: Any {
    /// The task telling the grain it is due.
    fn due(&self) -> K::Task;

    /// Feed what tells the grain apart into `state`.
    fn hash_into(&self, state: &mut dyn Hasher);

    /// Whether `other` wakes the same grain.
    fn same(&self, other: &dyn Any) -> bool;

    /// This, as [`Any`], for [`same`](Self::same).
    fn as_any(&self) -> &dyn Any;
}

/// How a [`Clock`] runs: the task its sleeper runs to tell a grain it is
/// due, and the [`Wake`] it keeps for that grain.
pub trait ClockFlavor: Sized + 'static {
    /// The task telling a grain it is due.
    type Task: Future<Output = ()> + Unpin + 'static;
    /// The [`Wake`] of a grain, boxed in a [`WakeAt`].
    type Wake: ?Sized + Wake<Self>;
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
    type Wake = dyn Wake<Self>;
}

impl ClockFlavor for Shared {
    type Task = SendTask;
    type Wake = dyn Wake<Self> + Send + Sync;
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

/// The clock already wakes as many grains as its
/// [`ClockConfig::entries`] allows, and took no new one.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct ClockFull;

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

/// Settings of a silo's [`Clock`].
#[derive(Debug, Clone, Copy, PartialEq, Eq, bon::Builder)]
pub struct ClockConfig {
    /// How many grains the clock holds an entry for at once. A grain keeps
    /// its entry from its first [`WakeAt`] until it forgets it, also while
    /// it is being told it is due; one more is refused with [`ClockFull`].
    #[builder(default = Capacity::Unbounded)]
    pub entries: Capacity,
    /// Settings of the clock's host.
    #[builder(default = HostConfig::builder().build())]
    pub host: HostConfig,
}

impl Default for ClockConfig {
    fn default() -> Self {
        Self::builder().build()
    }
}

/// One grain the clock wakes.
struct Entry<T: ClockFlavor> {
    /// Its deadline; `None` once it was told and has not asked again.
    at: Option<Duration>,
    wake: Box<T::Wake>,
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
/// asks again or forgets it, so that a bounded clock never refuses a grain
/// it already wakes.
///
/// Hosted with [`local::clock`](crate::local::clock) or
/// [`shared::clock`](crate::shared::clock).
#[derive(LocalDispatch, Dispatch)]
pub struct Clock<T: ClockFlavor, C: Channels> {
    entries: Capacity,
    slots: Vec<Option<Entry<T>>>,
    free: Vec<usize>,
    index: HashTable<usize>,
    hasher: DefaultHashBuilder,
    timeline: BTreeSet<(Duration, usize)>,
    sleeper: Option<C::Sender<Steer<T>>>,
    poked: bool,
    told: Option<Duration>,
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
            slots: Vec::new(),
            free: Vec::new(),
            index: HashTable::new(),
            hasher: DefaultHashBuilder::default(),
            timeline: BTreeSet::new(),
            sleeper: None,
            poked: false,
            told: None,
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
            *held = None;
            self.free.push(slot);
        }
    }

    fn insert(&mut self, hash: u64, at: Duration, wake: Box<T::Wake>) -> Result<(), ClockFull> {
        if self
            .entries
            .limit()
            .is_some_and(|limit| self.index.len() >= limit)
        {
            return Err(ClockFull);
        }
        let entry = Entry { at: Some(at), wake };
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
        self.timeline.insert((at, slot));
        Ok(())
    }

    /// Take [`WakeAt`]; `true` when the sleeper must wake up to learn of an
    /// earlier deadline.
    fn wake_at(&mut self, WakeAt { at, wake }: WakeAt<T>) -> Result<bool, ClockFull> {
        let hash = Self::hash(&self.hasher, &wake);
        match (self.find(hash, &wake), at) {
            (Some(slot), Some(at)) => self.retime(slot, Some(at)),
            (Some(slot), None) => self.forget(hash, slot),
            (None, Some(at)) => self.insert(hash, at, wake)?,
            (None, None) => {}
        }
        let earliest = self.timeline.first().map(|&(at, _)| at);
        let earlier = earliest.is_some_and(|at| self.told.is_none_or(|told| at < told));
        if earlier {
            self.told = earliest;
        }
        Ok(earlier)
    }

    /// Take [`Tick`] at `now`: hand the sleeper the tasks telling the
    /// grains that are due, keeping their entries without a deadline, or
    /// keep their deadlines for the next sleeper when the sleeper is gone.
    fn tick(&mut self, now: Duration, start: impl FnOnce(C::Receiver<Steer<T>>) -> bool) {
        let mut due = Vec::new();
        let mut slots = Vec::new();
        while let Some(&(at, slot)) = self.timeline.first()
            && at <= now
        {
            self.retime(slot, None);
            if let Some(entry) = self.entry(slot) {
                due.push(entry.wake.due());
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

    /// Wake the sleeper, starting it with `start` when it is not running.
    fn poke(&mut self, start: impl FnOnce(C::Receiver<Steer<T>>) -> bool) {
        if self.poked {
            return;
        }
        if let Some(sleeper) = &self.sleeper {
            if C::try_send(sleeper, Steer::Poke).is_ok() {
                self.poked = true;
                return;
            }
            self.sleeper = None;
        }
        self.start(start);
    }

    /// Whether the sleeper still holds its end of the channel the clock
    /// steers it by.
    fn sleeping(&self) -> bool {
        self.sleeper
            .as_ref()
            .is_some_and(|sleeper| C::room(sleeper).is_some())
    }

    /// Start a sleeper with `start`, which sends [`Tick`] first.
    fn start(&mut self, start: impl FnOnce(C::Receiver<Steer<T>>) -> bool) {
        let (steer, steered) = C::channel(Capacity::from_const(2));
        if start(steered) {
            self.sleeper = Some(steer);
        } else {
            self.told = None;
        }
    }
}

/// Wait until `at`, or until poked: `false` once the clock is gone.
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
            match select(pin!(sleeping), pin!(poked)).await {
                Either::Left(((), _)) | Either::Right((Some(_), _)) => true,
                Either::Right((None, _)) => false,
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
        flavor handle_trait task kind post_fn pin_all_path maybe_send shared_bounds;
        [local] [LocalHandle] [LocalTask] [Local] [post_local] [crate::activation::local::PinAll] [] [];
        [shared] [Handle] [SendTask] [Shared] [post] [crate::activation::shared::PinAll] [+ Send] [
            S: Sync,
            <S::Binding as crate::binding::Binding>::Sleep: Send,
            <S::Binding as crate::binding::Binding>::Channels: crate::binding::SendChannels,
            crate::host::ReplySender<S>: Send,
            crate::host::ReplyReceiver<S>: Send,
            crate::host::Envelope<ClockApi<Shared>, S>: Send,
            crate::host::Mailbox<ClockApi<Shared>, S>: Send,
            <crate::host::ChannelsOf<S> as Channels>::Sender<Steer<Shared>>: Send + Sync,
            <crate::host::ChannelsOf<S> as Channels>::Receiver<Steer<Shared>>: Send,
            crate::host::Envelope<ClockApi<Shared>, S, crate::host::Mail<ClockApi<Shared>, S>>: Send,
            crate::host::Envelope<crate::ActivatorApi<ClockApi<Shared>, S, crate::host::Mail<ClockApi<Shared>, S>>, S>: Send,
            crate::host::Mailbox<ClockApi<Shared>, S, crate::host::Mail<ClockApi<Shared>, S>>: Send,
            crate::host::Mailbox<crate::ActivatorApi<ClockApi<Shared>, S, crate::host::Mail<ClockApi<Shared>, S>>, S>: Send,
            crate::host::Resolution<ClockApi<Shared>, S, crate::host::Mail<ClockApi<Shared>, S>>: Send,
            crate::host::Resolver<ClockApi<Shared>, S, crate::host::Mail<ClockApi<Shared>, S>>: Send,
            crate::host::Mailbox<crate::CallsApi<S>, S>: Send,
            crate::host::Envelope<crate::CallsApi<S>, S>: Send,
            crate::host::Mailbox<teatro::system::LinkApi<crate::BufferOf<S>, crate::PeerOf<S>>, S>: Send,
            crate::host::Envelope<teatro::system::LinkApi<crate::BufferOf<S>, crate::PeerOf<S>>, S>: Send,
        ];
    ]
    pub(crate) mod flavor {
        use teatro::GrainId;

        use futures_util::stream::FuturesUnordered;

        use super::{Clock, ClockApi, ClockConfig, Steer, Tick, sleep_until, telling_while, ticked};
        use crate::binding::{Channels, Route, Silo};
        use pin_all_path as _;
        use super::kind;
        use crate::context::Client;
        use crate::host::{Boot, Host};

        /// The sleeper of the silo's clock: asks it what is due, tells
        /// those grains, and sleeps until the next deadline or a poke.
        pub(crate) async fn sleeper<S>(
            silo: &'static S,
            mut steered: <crate::host::ChannelsOf<S> as Channels>::Receiver<Steer<kind>>,
        ) where
            S: Route<ClockApi<kind>>,
            shared_bounds
        {
            let clock = GrainId::<ClockApi<kind>>::new(());
            let mut telling = FuturesUnordered::new();
            loop {
                let asked = Client::new(silo).post_fn(&clock, Tick);
                if telling_while(&mut telling, asked).await.is_err() {
                    return;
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
        pub fn clock<S>(boot: &mut Boot<S>, config: ClockConfig) -> Host<ClockApi<kind>, S>
        where
            S: Silo,
            Clock<kind, crate::host::ChannelsOf<S>>: pin_all_path<S, Interface = ClockApi<kind>>,
        {
            Clock::<kind, crate::host::ChannelsOf<S>>::new(&config).hosted(boot, config.host)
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
            let woken = self.wake_at(wake);
            if woken == Ok(true) {
                self.poke(|steered| {
                    let sleeper: task = Box::pin(flavor::sleeper::<S>(silo, steered));
                    spawn_detached(silo, sleeper)
                });
            }
            ready(Ok(woken.map(|_| ())))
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
            self.tick(silo.binding().now(), |steered| {
                let sleeper: task = Box::pin(flavor::sleeper::<S>(silo, steered));
                spawn_detached(silo, sleeper)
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

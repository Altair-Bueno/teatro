//! A link between two silos on the cores of one chip, through memory that both
//! share.
//!
//! Each core runs an executor and a silo of its own, so a slow grain on one
//! never holds up the other, and one core can be switched off while the other
//! goes on. The silos form a cluster of two:
//!
//! - [`Rings`] is the memory between them, a `static` that you place;
//! - [`Rings::join`] gives a silo its [`RingCluster`]: a link, the task that
//!   carries its frames, and a directory;
//! - that [`FixedDirectory`] says which core hosts what: tell the one of each
//!   core which interfaces are [its own](FixedDirectory::hosting).
//!
//! Only silos on two cores that share memory can use this link. For a UART or
//! any other wire between two chips, write a grain of [`LinkApi`]; the
//! directory can be the same.
//!
//! # What it needs
//!
//! - **One firmware image and one allocator.** Frames cross as they are, so one
//!   core frees what the other one allocated.
//! - **A critical section that spans both cores.** The rings are embassy
//!   channels with a [`CriticalSectionRawMutex`]. An implementation of the
//!   `critical-section` crate that only masks the interrupts of one core is
//!   unsound here; take the one of your chip's crate that also holds a hardware
//!   spinlock.
//! - **An executor that the other core can wake.** A channel calls the waker of
//!   the task that waits for it. That calls the `__pender` of the task's
//!   executor, but on the core that sent, and it must reach the other one.
//!   Embassy's thread-mode executor for Cortex-M uses the instruction `SEV`,
//!   which works where the chip passes that event on to the other core, as the
//!   RP2350 does. Its `InterruptExecutor` raises an interrupt on the calling
//!   core alone and does not work here. Where neither fits, run a
//!   `raw::Executor` with a `__pender` of your own that raises the interrupt
//!   between the cores.
//!
//! This has run on two threads of a desktop computer, and on no chip.
//!
//! # Runs
//!
//! The [`Address`] of a silo is its core and its run. Draw the number of the
//! run as you draw the silo's [`Seed`], such that no earlier run of that core
//! had it: what an earlier run left in the rings is told apart by it alone.
//!
//! A run greets the other core when its silo starts, and sends nothing before
//! that greeting was answered. While the other core is off, or has not answered
//! yet, the link refuses frames, and the directory knows no peer.
//!
//! # Turning a core off
//!
//! [Stop](teatro_silo::Running::stop) the silo, and then the core may sleep.
//! The link's task is one of the
//! [tasks beside the silo](teatro_silo::lifecycle#tasks-beside-the-silo), so
//! the drain ends it last. It then waits until the other core took the replies
//! that this one had by then, and answers for the frames that it read. What it
//! never read is sent again by the other core, to the next run if that comes in
//! time. The reply to a call that came later, as to a pinned grain, may stay
//! behind; its caller then waits until its time runs out.
//!
//! If the drain is cut short before that, as when its window passes, the task
//! is dropped with the silo. It still tells the other core that this run is
//! over, and there a frame without an answer has an unknown fate, as it may
//! have run.
//!
//! # Crashes
//!
//! The link has no heartbeat. When a core stops without a word, as when it was
//! reset, the other one only learns of it when you
//! [tell the rings](Rings::gone), or when the next run of that core greets.
//! Until then its calls time out and its one-way messages wait. After that, a
//! frame that was in the rings or without an answer has an unknown fate, and
//! one that still waited for a place there is sent again.
//!
//! What the crashed run had allocated stays allocated. An embassy task that ran
//! when its core was reset still counts as spawned, so the next run needs
//! another place in its `pool_size`. It also needs another executor: the rings
//! still hold the waker of the crashed task, and the next run or the other core
//! wakes it. On the executor it was spawned on, the crashed silo would then go
//! on beside the new one. The memory of that task and of that executor must not
//! be used for anything else. A core that is reset within a critical section
//! leaves it held, unless your chip's crate gives it back: then the other core
//! hangs too.
//!
//! # Size
//!
//! `N` is how many frames, and how many answers to them, each direction holds
//! until the task of the other core runs. Until its silo drained, that task
//! takes them out at once, whatever its grains do, so `N` trades memory for
//! wake-ups. Frames that find no place wait in the task that sends them. That
//! wait counts towards their time to live, and one whose time passes in a ring
//! is refused by the task that reads it. How many frames can be without an
//! answer is up to [`ClusterConfig::in_flight`] for one-way messages,
//! [`ClusterConfig::offers`] for what waits for a full grain and
//! [`ClusterConfig::pending_calls`] for calls, and on embassy to the size of
//! the binding's channels. The link holds no call back: one that finds the
//! ingress of the other silo full is refused at once, so give the [binding](crate#capacity) room for the largest burst of
//! calls.
//!
//! # Example
//!
//! The first core is always on, and calls a motor on the second one, which runs
//! while it is needed.
//!
//! ```no_run
//! use core::future::Future;
//!
//! use teatro::Dispatch;
//! use teatro::NoReply;
//! use teatro::grain::Grain;
//! use teatro::grain::Handle;
//! use teatro::grain::Virtual;
//! use teatro::placement::Anywhere;
//! use teatro_embassy::Embassy;
//! use teatro_embassy::cores::Address;
//! use teatro_embassy::cores::Core;
//! use teatro_embassy::cores::RingCluster;
//! use teatro_embassy::cores::Rings;
//! use teatro_postcard::Postcard;
//! use teatro_silo::cluster::Membership;
//! use teatro_silo::lifecycle::DrainConfig;
//! use teatro_silo::lifecycle::NotStarted;
//! use teatro_silo::part::Remote;
//! use teatro_silo::part::Stored;
//! use teatro_silo::seed::Seed;
//! use teatro_silo::store::MemoryStores;
//!
//! #[teatro::interface(
//!     name = "doc.motor",
//!     version = 1,
//!     key = u8,
//!     placement = Anywhere,
//!     derive(Clone, Debug, serde::Serialize, serde::Deserialize),
//! )]
//! pub trait MotorApi {
//!     fn turn(steps: u32) -> u32;
//! }
//!
//! #[derive(Clone, Default, Dispatch)]
//! pub struct Motor(u32);
//!
//! impl Grain for Motor {
//!     type Interface = MotorApi;
//!     type Error = NoReply;
//! }
//!
//! impl Virtual for Motor {}
//!
//! impl<C> Handle<Turn, C> for Motor {
//!     async fn handle(&mut self, Turn { steps }: Turn, _: &mut C) -> Result<u32, NoReply> {
//!         self.0 += steps;
//!         Ok(self.0)
//!     }
//! }
//!
//! // The memory between the cores, with four places in each ring.
//! static RINGS: Rings<Vec<u8>, 4> = Rings::new();
//!
//! type Pair = RingCluster<Postcard, Vec<u8>, 4>;
//!
//! teatro_silo::silo! {
//!     struct Always on Embassy in Pair {
//!         motors: remote MotorApi,
//!     }
//! }
//!
//! teatro_silo::silo! {
//!     struct Fast on Embassy in Pair {
//!         motors: stored MotorApi => Motor in MemoryStores,
//!     }
//! }
//!
//! /// Runs on the first core. On both, another embassy task awaits
//! /// `teatro_embassy::drive` with the `Tasks` of the `binding`.
//! async fn always(binding: Embassy, run: u64, seed: Seed) -> Result<(), NotStarted> {
//!     let me = Address { core: Core::First, run };
//!     let cluster = RINGS.join(me, Postcard, seed);
//!     let silo = Always { cluster, motors: Remote::default() }.start(binding)?;
//!     let client = silo.client();
//!     let _steps = client.grain::<MotorApi>(1_u8).turn(5).await;
//!     Ok(())
//! }
//!
//! /// Runs on the second core each time it wakes, with a new `run` and `seed`.
//! /// Once it returns, the core may sleep.
//! async fn fast(
//!     binding: Embassy,
//!     run: u64,
//!     seed: Seed,
//!     idle: impl Future<Output = ()>,
//! ) -> Result<(), NotStarted> {
//!     let me = Address { core: Core::Second, run };
//!     let joined = RINGS.join(me, Postcard, seed);
//!     let cluster = Membership {
//!         directory: joined.directory.hosting::<MotorApi>(),
//!         ..joined
//!     };
//!     let silo = Fast { cluster, motors: Stored::new(MemoryStores) }.start(binding)?;
//!     idle.await;
//!     silo.stop(DrainConfig::default()).await;
//!     Ok(())
//! }
//! ```

use alloc::boxed::Box;
use alloc::rc::Rc;
use core::convert::Infallible;
use core::fmt;
use core::future::Future;
use core::future::poll_fn;
use core::future::ready;
use core::pin::Pin;
use core::pin::pin;
use core::task::Context;
use core::task::Poll;
use core::time::Duration;

use embassy_sync::blocking_mutex::raw::CriticalSectionRawMutex;
use embassy_sync::blocking_mutex::raw::NoopRawMutex;
use embassy_sync::channel::Channel;
use embassy_time::Instant;
use futures_util::future::FutureExt as _;
use futures_util::stream::FuturesUnordered;
use futures_util::stream::StreamExt as _;
use teatro::Activation as _;
use teatro::Dispatch;
use teatro::Grain;
use teatro::Handle;
use teatro::Pinned;
use teatro::system::Fate;
use teatro::system::Frame;
use teatro::system::Header;
use teatro::system::Kind;
use teatro::system::LinkApi;
use teatro::system::Refused;
use teatro::system::Transmit;
use teatro_silo::Accompanied;
use teatro_silo::Binding as _;
use teatro_silo::Capacity;
use teatro_silo::Channels as _;
use teatro_silo::Client;
use teatro_silo::Cluster;
use teatro_silo::ClusterConfig;
use teatro_silo::Companion;
use teatro_silo::CompanionResult;
use teatro_silo::Cx;
use teatro_silo::Declined;
use teatro_silo::Flavor;
use teatro_silo::HostConfig;
use teatro_silo::Local;
use teatro_silo::LocalTask;
use teatro_silo::Membership;
use teatro_silo::Seed;
use teatro_silo::Silo;
use teatro_silo::fixed::FixedDirectory;

use crate::CAPACITY;
use crate::EmbassyChannels;
use crate::EmbassyReceiver;
use crate::EmbassySender;

mod protocol;

use protocol::Arrival;
use protocol::Door;
use protocol::Entry;
use protocol::Hello;
use protocol::LEAVES;
use protocol::Leave;
use protocol::Receipt;
use protocol::Side;
use protocol::Wires;

type Shared<T, const N: usize> = Channel<CriticalSectionRawMutex, T, N>;

/// The channel within one core on which the link hands its task the frames.
type Near = EmbassyChannels<CAPACITY>;

/// Who the other core's silo is, if one is up: the task replaces it, and the
/// link and the directory look at it.
type Peer = Rc<Channel<NoopRawMutex, Address, 1>>;

/// One of the two cores. Which is which is yours to say, but each silo must
/// know its own.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum Core {
    /// One core.
    First,
    /// The other core.
    Second,
}

impl Core {
    /// The core that this one is not.
    #[must_use]
    pub const fn other(self) -> Self {
        match self {
            Self::First => Self::Second,
            Self::Second => Self::First,
        }
    }
}

/// The address of a silo in the cluster of two cores.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct Address {
    /// The core it runs on.
    pub core: Core,
    /// The run of that core's silo: a number that no earlier run had. See
    /// [runs](self#runs).
    pub run: u64,
}

/// What one core writes and the other one reads.
struct Direction<B, const N: usize> {
    hello: Shared<Hello, 1>,
    leaves: Shared<Leave, LEAVES>,
    entries: Shared<Entry<Departed<B>>, N>,
    receipts: Shared<Receipt, N>,
    /// A run of the writing core that somebody, on any core, says is gone.
    gone: Shared<u64, 1>,
}

impl<B, const N: usize> Direction<B, N> {
    const fn new() -> Self {
        Self {
            hello: Channel::new(),
            leaves: Channel::new(),
            entries: Channel::new(),
            receipts: Channel::new(),
            gone: Channel::new(),
        }
    }
}

impl<B, const N: usize> Door for &Direction<B, N> {
    fn retract(&mut self) -> Option<Hello> {
        self.hello.try_receive().ok()
    }

    fn greet(&mut self, hello: Hello) {
        let _just_retracted = self.hello.try_send(hello);
    }

    fn leave(&mut self, leave: Leave) {
        let _always_has_room = self.leaves.try_send(leave);
    }
}

/// The memory between two cores, with `N` places in each ring, for a cluster
/// whose [`Buffer`](Cluster::Buffer) is `B`.
///
/// Put it in a `static` that both cores can reach. It is never reset: each run
/// sorts out what earlier ones left in it. See [the module](self) for what it
/// needs, and [size](self#size) for `N`, which is at least 1.
pub struct Rings<B, const N: usize> {
    first: Direction<B, N>,
    second: Direction<B, N>,
}

impl<B, const N: usize> fmt::Debug for Rings<B, N> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Rings").finish_non_exhaustive()
    }
}

impl<B, const N: usize> Default for Rings<B, N> {
    fn default() -> Self {
        Self::new()
    }
}

impl<B, const N: usize> Rings<B, N> {
    /// Empty rings.
    #[must_use]
    pub const fn new() -> Self {
        const {
            assert!(N > 0, "a ring needs a place");
        }
        Self {
            first: Direction::new(),
            second: Direction::new(),
        }
    }

    const fn written_by(&self, core: Core) -> &Direction<B, N> {
        match core {
            Core::First => &self.first,
            Core::Second => &self.second,
        }
    }

    /// Tell the core that `run` is not on that `run` stopped without a word, as
    /// when you reset its core. Do so only once that run certainly does nothing
    /// any more: what waited here for a place in the rings is sent again, and
    /// what was in them has an unknown fate.
    ///
    /// Any core may tell. A run that the other core does not know, or that left
    /// after all, makes no difference. The future waits until that core read
    /// the word before this one, so while its link does not run, a second call
    /// waits too; dropping it takes the word back.
    pub async fn gone(&self, run: Address) {
        self.written_by(run.core).gone.send(run.run).await;
    }
}

/// How a silo on one of two cores joins the other, from [`Rings::join`]. Name
/// it after `in` in [`silo!`](teatro_silo::silo!), with the codec `C` and the
/// buffer `B` of the cluster and the size `N` of the rings.
pub type RingCluster<C, B, const N: usize> = Membership<
    Address,
    C,
    RingLink<B>,
    FixedDirectory<B, Address, Box<dyn FnMut() -> Option<Address>>>,
    RingTask<B, N>,
>;

impl<B: 'static, const N: usize> Rings<B, N> {
    /// Join as the silo `me`, once for each run and only after the one before
    /// it on this core stopped or crashed. The other core hears nothing before
    /// the silo starts.
    ///
    /// The directory takes every interface to live on the other core. Replace
    /// it by one that [hosts](FixedDirectory::hosting) those of this one, as
    /// the [example](self#example) does, and the settings if you need others.
    #[must_use]
    pub fn join<C>(&'static self, me: Address, codec: C, seed: Seed) -> RingCluster<C, B, N> {
        let (frames, taken) = Near::channel(Capacity::Unbounded);
        let peer = Peer::new(Channel::new());
        let known = Rc::clone(&peer);
        let who: Box<dyn FnMut() -> Option<Address>> = Box::new(move || known.try_peek().ok());
        Membership {
            me,
            codec,
            seed,
            config: ClusterConfig::default(),
            host: HostConfig::default(),
            links: RingLink {
                peer: Rc::clone(&peer),
                frames,
            },
            directory: FixedDirectory::new(me, who),
            listener: RingTask {
                rings: self,
                me,
                taken,
                peer,
            },
            upkeep: (),
        }
    }
}

/// A frame as it crosses, and when it was sent. Both cores read one clock.
type Departed<B> = (Frame<B, Address>, Instant);

/// A frame as the link took it, and when.
struct Kept<B> {
    frame: Frame<B, Address>,
    at: Duration,
}

impl<B> Kept<B> {
    /// When its time runs out.
    fn deadline(&self) -> Option<Duration> {
        let Header { ttl, waits, .. } = self.frame.header;
        let left = ttl.into_iter().chain(waits).min()?;
        Some(self.at.saturating_add(left))
    }
}

/// The grain that takes the frames for the other core. It hands each to the
/// [`RingTask`] and never waits for the other core in its turn. See
/// [the module](self).
#[derive(Dispatch)]
pub struct RingLink<B: 'static> {
    peer: Peer,
    frames: EmbassySender<(Address, Kept<B>), CAPACITY>,
}

impl<B: 'static> fmt::Debug for RingLink<B> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("RingLink")
            .field("peer", &self.peer.try_peek().ok())
            .finish_non_exhaustive()
    }
}

impl<B: 'static> Grain for RingLink<B> {
    type Interface = LinkApi<B, Address>;
    type Error = Infallible;
}

impl<B: 'static> Pinned for RingLink<B> {}

impl<B, S> Handle<Transmit<B, Address>, Cx<S, LinkApi<B, Address>>> for RingLink<B>
where
    B: 'static,
    S: Silo<Cluster: Cluster<Buffer = B, Peer = Address>>,
{
    async fn handle(
        &mut self,
        Transmit(frame): Transmit<B, Address>,
        cx: &mut Cx<S, LinkApi<B, Address>>,
    ) -> Result<Result<(), Refused>, Infallible> {
        let to = *cx.id().key();
        let at = cx.silo().binding().now();
        if self.peer.try_peek() != Ok(to) {
            return Ok(Err(Refused));
        }
        // The task reads this channel whatever the other core does, so there is
        // room soon, or none ever again once the task ended.
        let Some(room) = Near::reserve(&self.frames).await else {
            return Ok(Err(Refused));
        };
        Near::send(room, (to, Kept { frame, at }));
        Ok(Ok(()))
    }
}

/// Carries the frames between the silo and the other core, as the
/// [listener](Membership::listener) of its cluster.
pub struct RingTask<B: 'static, const N: usize> {
    rings: &'static Rings<B, N>,
    me: Address,
    taken: EmbassyReceiver<(Address, Kept<B>), CAPACITY>,
    peer: Peer,
}

impl<B: 'static, const N: usize> fmt::Debug for RingTask<B, N> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("RingTask")
            .field("me", &self.me)
            .finish_non_exhaustive()
    }
}

/// The side of a run whose task goes on. Dropped before the run left, it says
/// that the run is over, so that only a core that lost its power leaves the
/// other one in the dark.
struct Going<B: 'static, const N: usize> {
    side: Side<Kept<B>>,
    door: &'static Direction<B, N>,
}

impl<B: 'static, const N: usize> Drop for Going<B, N> {
    fn drop(&mut self) {
        let Self { side, door } = self;
        side.retract(door);
        side.leave(door, false);
    }
}

type Answering = Pin<Box<dyn Future<Output = (Arrival, Result<(), Declined>)>>>;

/// What the task needs of its silo. As an object, so that the poll loop and the
/// protocol are compiled once for a buffer and not again for each silo.
trait Ashore<B> {
    fn time(&self) -> Duration;
    fn sleep(&'static self, until: Duration) -> LocalTask;
    fn hand_in(
        &'static self,
        from: Address,
        arrival: Arrival,
        frame: Frame<B, Address>,
    ) -> Answering;
    fn settle(&'static self, to: Address, kept: Kept<B>, fate: Fate) -> LocalTask;
}

impl<B: 'static, S> Ashore<B> for S
where
    S: Silo<Cluster: Cluster<Buffer = B, Peer = Address>>,
{
    fn time(&self) -> Duration {
        self.binding().now()
    }

    fn sleep(&'static self, until: Duration) -> LocalTask {
        Box::pin(self.binding().sleep_until(until))
    }

    fn hand_in(
        &'static self,
        from: Address,
        arrival: Arrival,
        frame: Frame<B, Address>,
    ) -> Answering {
        let taking = Client::new(self).receive_local(from, frame);
        Box::pin(async move { (arrival, taking.await) })
    }

    fn settle(&'static self, to: Address, kept: Kept<B>, fate: Fate) -> LocalTask {
        let Kept { frame, at } = kept;
        let elapsed = self.time().saturating_sub(at);
        let client = Client::new(self);
        Box::pin(async move {
            client.settle_local(to, frame, fate, elapsed).await;
        })
    }
}

/// The rings and the silo as one poll of the task sees them. What is not there
/// yet wakes the task once it is.
struct Shore<'a, 'cx, B: 'static, const N: usize> {
    silo: &'static dyn Ashore<B>,
    other: Core,
    now: Duration,
    written: &'static Direction<B, N>,
    read: &'static Direction<B, N>,
    answering: &'a FuturesUnordered<Answering>,
    settling: &'a FuturesUnordered<LocalTask>,
    cx: &'a mut Context<'cx>,
}

/// What there is to read, or `None` until the task is woken.
fn read<T, const N: usize>(channel: &Shared<T, N>, cx: &mut Context<'_>) -> Option<T> {
    match channel.poll_receive(cx) {
        Poll::Ready(value) => Some(value),
        Poll::Pending => None,
    }
}

impl<B: Clone + 'static, const N: usize> Wires for Shore<'_, '_, B, N> {
    type Kept = Kept<B>;
    type Sent = Departed<B>;

    fn hello(&mut self) -> Option<Hello> {
        read(&self.read.hello, self.cx)
    }

    fn left(&mut self) -> Option<Leave> {
        read(&self.read.leaves, self.cx)
    }

    fn entry(&mut self) -> Option<Entry<Self::Sent>> {
        read(&self.read.entries, self.cx)
    }

    fn receipt(&mut self) -> Option<Receipt> {
        read(&self.read.receipts, self.cx)
    }

    fn give(&mut self, receipt: Receipt) -> bool {
        let receipts = &self.written.receipts;
        receipts.poll_ready_to_send(self.cx).is_ready() && receipts.try_send(receipt).is_ok()
    }

    fn has_room(&mut self) -> bool {
        let entries = &self.written.entries;
        entries.poll_ready_to_send(self.cx).is_ready()
    }

    fn send(&mut self, entry: Entry<Self::Sent>) {
        let _had_room = self.written.entries.try_send(entry);
    }

    fn door(&mut self) -> &mut impl Door {
        &mut self.written
    }

    fn replies(&self, kept: &Kept<B>) -> bool {
        match kept.frame.header.kind {
            Kind::Reply(_) | Kind::NoReply(..) | Kind::Outcome | Kind::NoOutcome(_) => true,
            Kind::Send | Kind::Call(_) | Kind::Moved => false,
        }
    }

    fn late(&self, kept: &Kept<B>) -> bool {
        kept.deadline().is_some_and(|deadline| deadline <= self.now)
    }

    fn depart(&self, kept: &Kept<B>) -> Option<Self::Sent> {
        let waited = self.now.saturating_sub(kept.at);
        let mut frame = kept.frame.clone().aged(waited)?;
        let leave = &mut frame.header.leave;
        *leave = leave
            .and_then(|leave| leave.checked_sub(waited))
            .filter(|leave| !leave.is_zero());
        Some((frame, Instant::now()))
    }

    fn settle(&mut self, run: u64, kept: Kept<B>, fate: Fate) {
        let to = Address {
            core: self.other,
            run,
        };
        self.settling.push(self.silo.settle(to, kept, fate));
    }

    fn arrive(&mut self, arrival: Arrival, (frame, departed): Self::Sent) {
        let from = Address {
            core: self.other,
            run: arrival.from,
        };
        // The silo counts the whole time to live from here, so a frame that
        // ran out of it on its way must not get there.
        let passed = crate::elapsed(departed);
        self.answering
            .push(if frame.header.ttl.is_some_and(|ttl| ttl <= passed) {
                Box::pin(ready((arrival, Err(Declined::Busy))))
            } else {
                self.silo.hand_in(from, arrival, frame)
            });
    }
}

impl<B, S, const N: usize> Companion<S, Local> for RingTask<B, N>
where
    B: Clone + 'static,
    S: Silo<Cluster: Cluster<Buffer = B, Peer = Address>>,
{
    fn run(self, silo: Accompanied<S>) -> <Local as Flavor>::Boxed<CompanionResult> {
        Box::pin(async move {
            self.carry(silo.silo(), pin!(silo.drained())).await;
            Ok(())
        })
    }
}

impl<B: Clone + 'static, const N: usize> RingTask<B, N> {
    /// Carry frames for `silo` until it `drained` and what is under way is
    /// done. Nothing here waits for a grain or for the other core: what does is
    /// a future of its own, or a frame or receipt in a queue.
    async fn carry(self, silo: &'static dyn Ashore<B>, drained: Pin<&mut dyn Future<Output = ()>>) {
        let Self {
            rings,
            me,
            mut taken,
            peer,
        } = self;
        let other = me.core.other();
        let mut going = Going {
            side: Side::new(me.run),
            door: rings.written_by(me.core),
        };
        let mut answering: FuturesUnordered<Answering> = FuturesUnordered::new();
        let mut settling: FuturesUnordered<LocalTask> = FuturesUnordered::new();
        let mut drained = drained.fuse();
        let mut expiring: Option<(Duration, LocalTask)> = None;
        poll_fn(|cx| {
            let side = &mut going.side;
            loop {
                let mut worked = false;
                while let Poll::Ready(Some((arrival, answer))) = answering.poll_next_unpin(cx) {
                    side.answered(arrival, answer);
                }
                while let Some(run) = read(&rings.written_by(other).gone, cx) {
                    side.gone(run);
                }
                if side.has_ended() {
                    // What the link took until now comes back below, and it
                    // takes nothing more.
                    Near::close(&mut taken);
                }
                let mut shore = Shore {
                    silo,
                    other,
                    now: silo.time(),
                    written: rings.written_by(me.core),
                    read: rings.written_by(other),
                    answering: &answering,
                    settling: &settling,
                    cx: &mut *cx,
                };
                while let Poll::Ready(Some((to, kept))) = Near::poll_recv(&mut taken, shore.cx) {
                    side.take(&mut shore, to.run, kept);
                    worked = true;
                }
                // Only now, so that the replies the link took are counted.
                if drained.poll_unpin(shore.cx).is_ready() {
                    side.stop();
                }
                worked |= side.expire(&mut shore);
                while side.step(&mut shore) {
                    worked = true;
                }
                let _old = peer.try_receive();
                if let Some(run) = side.peer() {
                    let _has_room = peer.try_send(Address { core: other, run });
                }
                while let Poll::Ready(Some(())) = settling.poll_next_unpin(cx) {}
                if worked {
                    // A step may have made a future that nobody polled yet, or
                    // ended the run.
                    continue;
                }
                if side.has_ended() && settling.is_empty() {
                    return Poll::Ready(());
                }
                let deadline = side.waiting().filter_map(Kept::deadline).min();
                if expiring.as_ref().map(|(at, _)| *at) != deadline {
                    expiring = deadline.map(|at| (at, silo.sleep(at)));
                }
                let Some((at, sleep)) = &mut expiring else {
                    return Poll::Pending;
                };
                if sleep.as_mut().poll(cx).is_pending() {
                    return Poll::Pending;
                }
                let at = *at;
                expiring = None;
                if silo.time() < at {
                    // A sleep ends early only once its binding does, which
                    // drops this task. Going round would never end.
                    return Poll::Pending;
                }
            }
        })
        .await;
    }
}

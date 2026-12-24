//! The clock's interface and the messages it takes and hands over.

use alloc::boxed::Box;
use alloc::vec::Vec;
use core::fmt;
use core::time::Duration;

use teatro::Message;
use teatro::SiloOnly;

use super::ClockFlavor;
use super::Told;

/// The silo's clock, as grains reach it: it wakes each grain that asks
/// with [`WakeAt`] once its deadline comes, running the [`Wake::due`](super::Wake::due) task
/// the grain left with it.
#[teatro::interface(
    name = "_teatro.clock",
    version = 1,
    key = (),
    placement = SiloOnly,
)]
pub trait ClockApi<T: ClockFlavor> {
    #[accepts]
    #[silo_only]
    fn wake_at(_: WakeAt<T>);
    #[accepts]
    #[silo_only]
    fn tick(_: Tick);
    #[accepts]
    #[silo_only]
    fn slots(_: Slots);
    #[accepts]
    #[silo_only]
    fn sleeping(_: Sleeping);
    #[accepts]
    #[silo_only]
    fn flush(_: Flush<T>);
    #[accepts]
    #[silo_only]
    fn ended(_: Ended<T>);
    #[accepts]
    #[silo_only]
    fn settle(_: Settle<T>);
    #[accepts]
    #[silo_only]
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
/// [`ClockConfig::entries`](super::ClockConfig::entries) allows, or the silo's spawner did not take the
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
/// [`ClockConfig::retry`](super::ClockConfig::retry), unless the grain asked for a deadline or forgot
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
    Ticked(Vec<T::Boxed<()>>, Option<Duration>),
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

/// Which entry of a [`Clock`](super::Clock) a task tells a grain for: a grain
/// that asks for a deadline after the clock let go of its entry gets another
/// one, with an `Asking` that the clock gave to no entry before.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct Asking(pub(super) u64);

/// Telling the grain of `wake`, as its silo drains, that it is due came to an
/// end, as `told`, which is not [`Told::Missed`]: the clock lets go of it, or
/// keeps it as lost, unless the entry it holds for the grain is of another
/// `asking`, or it holds none. A task may send it late, when another one told
/// the grain too and the grain asked anew since.
/// What the task telling it sends.
pub struct Ended<T: ClockFlavor> {
    /// The grain.
    pub wake: Box<T::Wake>,
    /// The entry the grain was told for.
    pub asking: Asking,
    /// How that went.
    pub told: Told,
}

impl<T: ClockFlavor> fmt::Debug for Ended<T> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Ended")
            .field("asking", &self.asking)
            .field("told", &self.told)
            .finish_non_exhaustive()
    }
}

impl<T: ClockFlavor> Message for Ended<T> {
    const NAME: &'static str = "_teatro.clock.ended";
    type Reply = ();
}

/// Tell `told`, once a flushed clock tells no grain any more, how many it
/// [lost](Told::Lost) with the silo, since it last told a drain that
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

/// What a [`Clock`](super::Clock) hands over when flushed.
pub struct Flushed<T: ClockFlavor> {
    /// A task telling each grain the clock woke, due or not, that it is
    /// due, so that it learns its deadline again where it lives next, until
    /// the grain [answered](Told::Answered), can live
    /// [nowhere](Told::Nowhere) or is [lost](Told::Lost), and then sending the
    /// clock [`Ended`].
    pub due: Vec<T::Boxed<()>>,
    /// A task that ends once the clock's sleeper ended, if it had one.
    pub sleeper: Option<T::Boxed<()>>,
}

impl<T: ClockFlavor> fmt::Debug for Flushed<T> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Flushed")
            .field("due", &self.due.len())
            .field("sleeper", &self.sleeper.is_some())
            .finish()
    }
}

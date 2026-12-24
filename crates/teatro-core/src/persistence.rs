//! When a virtual grain is saved, and how a turn changes that.
//!
//! You need nothing from here to keep state: a [`Virtual`] grain is saved after
//! every write turn, and its caller is answered after that. A reply therefore
//! means that the state is in the store. Open this module to save less often,
//! to delete a grain, or to take messages from a persistent channel.
//!
//! [`Virtual`]: crate::grain::Virtual
//!
//! # Choosing what a turn stores
//!
//! Bound the context by [`Persist`] and call [`persist`](Persist::persist)
//! during a write turn. The last call counts, for this turn only.
//!
//! | [`Persistence`]                          | The grain is                  | Its caller waits for the store                |
//! | ---------------------------------------- | ----------------------------- | ------------------------------------------    |
//! | [`Save`](Persistence::Save), the default | saved                         | yes                                           |
//! | [`Skip`](Persistence::Skip)              | not saved, as nothing changed | no                                            |
//! | [`Defer`](Persistence::Defer)            | saved later, with other turns | no, if the host [bounds it](#deferring-saves) |
//! | [`Clear`](Persistence::Clear)            | deleted from the store        | yes                                           |
//!
//! ```
//! # use teatro::LocalDispatch;
//! # use teatro::grain::{Grain, Virtual};
//! # use teatro::placement::Anywhere;
//! # #[teatro::interface(name = "doc.sensor", version = 1, key = u8, placement = Anywhere)]
//! # pub trait SensorApi {
//! #     fn report(celsius: i16);
//! #     fn forget();
//! # }
//! # impl Grain for Sensor { type Interface = SensorApi; type Error = NoReply; }
//! # impl Virtual for Sensor {}
//! use teatro::grain::LocalHandle;
//! use teatro::messaging::NoReply;
//! use teatro::persistence::{Persist, Persistence};
//!
//! #[derive(Default, LocalDispatch)]
//! pub struct Sensor {
//!     celsius: Option<i16>,
//! }
//!
//! impl<C: Persist> LocalHandle<Report, C> for Sensor {
//!     async fn handle(&mut self, Report { celsius }: Report, cx: &mut C) -> Result<(), NoReply> {
//!         if self.celsius == Some(celsius) {
//!             cx.persist(Persistence::Skip);
//!         }
//!         self.celsius = Some(celsius);
//!         Ok(())
//!     }
//! }
//!
//! impl<C: Persist> LocalHandle<Forget, C> for Sensor {
//!     async fn handle(&mut self, _: Forget, cx: &mut C) -> Result<(), NoReply> {
//!         *self = Self::default();
//!         cx.persist(Persistence::Clear);
//!         Ok(())
//!     }
//! }
//! ```
//!
//! # When a turn or its save fails
//!
//! - **A turn that returns `Err` is saved regardless** of what it asked for. A
//!   failure does not undo what the handler changed, so change the state only
//!   once you know the outcome.
//! - **A save that fails** leaves the caller without a reply and ends the
//!   activation. The next message loads the grain as it is in the store.
//! - **What a turn did elsewhere stays done**, such as the messages it sent,
//!   even if its own state is lost.
//!
//! # Deferring saves
//!
//! [`Persistence::Defer`] is for state that changes often and is cheap to lose,
//! such as a reading that comes again. The turns are saved together, with the
//! next turn that saves, before the activation ends, or when a bound of the
//! host is reached: `defer_turns` and `defer_for` in the `HostConfig` of
//! teatro-silo. With neither bound, which is the default, the turn is saved at
//! once.
//!
//! A crash or a failed save loses the deferred turns, although their callers
//! saw them succeed. A silo that knows it may soon lose its grains to another
//! saves at once.
//!
//! # Clearing a grain
//!
//! [`Persistence::Clear`] deletes what is stored, and drops the deferred saves
//! before it. The next activation starts from [`Default`].
//!
//! - **The activation goes on** with the value the turn left. The next turn
//!   that saves stores it again. A grain that handles
//!   [`Activated`](crate::grain::Activated) and must stay deleted skips the
//!   save of that turn.
//! - **The store may refuse**, if another activation saved the grain meanwhile.
//!   That counts as a failed save, and leaves the stored grain as it was.
//! - **A late save can undo it**: an old activation that stalled and expects
//!   nothing stored may store the grain after it was cleared.
//! - **A read turn clears nothing.**
//! - **A grain that settled messages of persistent channels** is not deleted.
//!   Its [`Default`] is stored in its place, with the settled positions, so
//!   that old messages do not take effect again.
//!
//! # Persistent channels
//!
//! A persistent channel keeps messages in a log until their grain settled them,
//! so that they outlive a crash. It may deliver one twice. To make each take
//! effect once, keep a [`Settled`] in the state of the grain and hand it out:
//!
//! ```
//! # use teatro::LocalDispatch;
//! # use teatro::grain::{Grain, LocalHandle};
//! # use teatro::messaging::NoReply;
//! # use teatro::placement::Anywhere;
//! # #[teatro::interface(name = "doc.counter", version = 1, key = u8, placement = Anywhere)]
//! # pub trait CounterApi {
//! #     fn add(count: u64);
//! # }
//! # impl Grain for Counter { type Interface = CounterApi; type Error = NoReply; }
//! # impl<C> LocalHandle<Add, C> for Counter {
//! #     async fn handle(&mut self, Add { count }: Add, _: &mut C) -> Result<(), NoReply> {
//! #         self.total += count;
//! #         Ok(())
//! #     }
//! # }
//! use teatro::grain::Virtual;
//! use teatro::persistence::Settled;
//!
//! #[derive(Default, LocalDispatch)]
//! pub struct Counter {
//!     total: u64,
//!     settled: Settled,
//! }
//!
//! impl Virtual for Counter {
//!     fn settled(&mut self) -> Option<&mut Settled> {
//!         Some(&mut self.settled)
//!     }
//! }
//! ```
//!
//! For each channel, the runtime writes into it the position of the last
//! message whose turn is part of the state, and the two are saved together. A
//! message that comes again is recognised. One whose turn was not saved runs
//! again, from the state before it.
//!
//! - **Hand it out in every state**, [`Default`] included, and store it with
//!   the rest of the grain. A grain that returns `None` takes no messages from
//!   persistent channels.
//! - **Leave it alone.** The runtime takes it out before every write turn, so a
//!   handler finds it empty, and what a handler leaves there is dropped.
//!   Setting the whole grain to its [`Default`] does not lose it.
//! - **It covers the state only.** What a turn did elsewhere is repeated if its
//!   save failed or its silo crashed. Even behind a persistent channel a repeat
//!   is a new message. A receiver that must not count it twice needs an id of
//!   your own in the message.
//! - **Its size** is one position for each channel that ever sent to the grain.
//!   It allocates nothing before the first.
//! - **Adding it to a grain that is already stored** needs a default for the
//!   field, such as `#[serde(default)]`, and a codec that can tell that a field
//!   is missing.

use alloc::vec::Vec;

use crate::grain::Activation;
use crate::grain::GrainInterface;
use crate::placement::SingleActivation;

/// What happens to a virtual grain in its store when a write turn ends.
///
/// Ask for one with [`Persist::persist`]. A turn that fails is saved whatever
/// it asked for. See
/// [choosing what a turn stores](crate::persistence#choosing-what-a-turn-stores).
#[derive(Debug, Default, Clone, Copy, PartialEq, Eq, Hash)]
pub enum Persistence {
    /// Save the grain, then reply.
    #[default]
    Save,
    /// Reply without saving, as the turn changed nothing worth storing.
    ///
    /// It undoes nothing. A change made anyway stays in memory, and is stored
    /// by the next turn that saves, or lost if the activation ends before one.
    Skip,
    /// Reply now, and save later together with other turns.
    ///
    /// A crash can lose the turn although its caller saw it succeed. Without a
    /// bound set by the host it saves at once: see
    /// [deferring saves](crate::persistence#deferring-saves).
    Defer,
    /// Delete the stored grain, then reply.
    ///
    /// The activation goes on, and its next save stores the grain again: see
    /// [clearing a grain](crate::persistence#clearing-a-grain).
    Clear,
}

/// Context: choose what the running write turn stores.
///
/// Only grains whose placement is a [`SingleActivation`] have it. See
/// [choosing what a turn stores](crate::persistence#choosing-what-a-turn-stores).
pub trait Persist: Activation<Interface: GrainInterface<Placement: SingleActivation>> {
    /// Store the running turn as `persistence` says, instead of
    /// [`Persistence::Save`]. The last call of a turn counts.
    fn persist(&mut self, persistence: Persistence);
}

/// The identity of the log behind a persistent channel.
///
/// It belongs to the log, not to the silo that reads it, and stays the same for
/// as long as the positions in the log go on. A log that is created anew or
/// restored from a backup takes a new one. Otherwise its messages would count
/// as [`Settled`] and be dropped.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
pub struct ChannelId([u8; 16]);

impl ChannelId {
    /// The channel with these bytes. Draw them at random when you create its
    /// log.
    #[must_use]
    pub const fn from_bytes(bytes: [u8; 16]) -> Self {
        Self(bytes)
    }

    /// The bytes it was made from.
    #[must_use]
    pub const fn to_bytes(self) -> [u8; 16] {
        self.0
    }
}

/// Which messages of persistent channels a grain has settled.
///
/// It holds one position per channel: that message and all before it are part
/// of the state of the grain. Keep one in the grain, hand it out in
/// [`Virtual::settled`](crate::grain::Virtual::settled), and leave it to the
/// runtime. See
/// [persistent channels](crate::persistence#persistent-channels).
#[derive(Debug, Clone, Default, PartialEq, Eq)]
#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
pub struct Settled(Vec<(ChannelId, u64)>);

impl Settled {
    /// Nothing settled yet.
    #[must_use]
    pub const fn new() -> Self {
        Self(Vec::new())
    }

    /// Whether nothing was settled yet, of any channel.
    #[must_use]
    pub const fn is_empty(&self) -> bool {
        self.0.is_empty()
    }

    /// The highest settled position of `channel`. All before it are settled
    /// too.
    #[must_use]
    pub fn position(&self, channel: ChannelId) -> Option<u64> {
        self.0
            .iter()
            .find(|(settled, _)| *settled == channel)
            .map(|(_, position)| *position)
    }

    /// Settle every message of `channel` up to `position`. For runtimes: a
    /// grain does not call it. A lower position than the settled one changes
    /// nothing.
    pub fn settle(&mut self, channel: ChannelId, position: u64) {
        match self.0.iter_mut().find(|(settled, _)| *settled == channel) {
            Some((_, settled)) => *settled = position.max(*settled),
            None => self.0.push((channel, position)),
        }
    }
}

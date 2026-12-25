//! Messages of a persistent channel that a grain runs together.

mod encoding;

use alloc::vec::Vec;
use core::time::Duration;

use teatro_core::ChannelId;
use teatro_core::Message;
use teatro_core::runtime::Fingerprint;

/// The [`message`](crate::Header::message) of a [call](crate::Kind::Call) that
/// carries an [`Attempt`] in [its own encoding](Attempt::to_bytes) to the silo
/// of its grain, and of the reply, which carries a
/// [`Progress`](Progress::to_bytes). Such a call is never sent again, nor on
/// to another silo: whoever keeps the entries attempts them again.
pub const ATTEMPT: Fingerprint = Fingerprint::message::<Attempted>();

/// The name of [`ATTEMPT`]. No grain accepts it.
struct Attempted;

impl Message for Attempted {
    const NAME: &'static str = "_teatro.attempt";
    type Reply = Progress;
}

/// One-way messages of a persistent channel that a grain runs together, one
/// after the other, and that are then [settled](Progress) together. Each takes
/// effect once, however often it is attempted.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Attempt<B> {
    /// The channel that keeps the messages.
    pub channel: ChannelId,
    /// How long the attempt may run: once it did, no further entry starts.
    /// However short it is, one entry runs, so that an attempt gets somewhere,
    /// unless a fence or a drain comes first.
    pub limit: Duration,
    /// The messages, in the order of their positions. One that comes after a
    /// higher position counts as settled and never runs.
    pub entries: Vec<Entry<B>>,
}

/// A message that a persistent channel keeps for a grain.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Entry<B> {
    /// Where the channel keeps it. A channel uses no position twice, and
    /// gives later messages higher ones.
    pub position: u64,
    /// The message.
    pub message: Fingerprint,
    /// The message, encoded with the cluster's codec.
    pub payload: B,
    /// How long it may still wait for its turn to begin, unless for ever. The
    /// attempt ends before an entry that waited longer. Whoever keeps the
    /// messages finds that out by its own clock, and hands it over no more.
    pub ttl: Option<Duration>,
}

/// How far a grain got with an [`Attempt`].
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct Progress {
    /// The highest position of the channel that the grain settled, in this
    /// attempt or before it: every entry handed to it up to there ran, and
    /// never runs again.
    pub settled: Option<u64>,
    /// The highest position of an entry that ran in this attempt and is not
    /// settled, as its save was refused or came too late. No entry behind it
    /// ran in this attempt, and without one, none behind
    /// [`settled`](Self::settled) did.
    pub unsaved: Option<u64>,
    /// The entry that kept those from it on from running, if one did.
    pub held: Option<Held>,
}

/// An entry that its grain can never run where it lives now.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct Held {
    /// Its position.
    pub position: u64,
    /// Why it cannot run.
    pub why: Unrunnable,
}

/// Why a grain can never run an [`Entry`] where it lives now.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum Unrunnable {
    /// The silo of the grain does not know the message, or cannot decode it.
    Undecodable,
    /// The grain keeps no [`Settled`](teatro_core::Settled), so nothing would
    /// tell that the entry ran: see
    /// [`Virtual::settled`](teatro_core::Virtual::settled).
    Unsettled,
    /// The grain is pinned, pooled or stateless, so it is never saved.
    Unsaved,
    /// It lives on another silo, and the entry alone is too large for a frame
    /// there, by the limit of the silo that keeps it. The silo that hands the
    /// entry over tells this, without asking the other: the entry may have been
    /// settled before.
    Oversized,
    /// No silo hosts the grain now: the one that keeps the entry does not, and
    /// it has no network, or the directory names no other. That silo tells
    /// this, without the grain's: the entry may have been settled before. A
    /// silo that hosts the grain may join at any time, so a persistent channel
    /// tells of the entry only once it was tried for a while.
    Unhosted,
}

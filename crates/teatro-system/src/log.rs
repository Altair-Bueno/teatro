//! The log that keeps the messages of persistent channels.
//!
//! Read this to write a log: your own database or file. A persistent channel
//! keeps in it the messages it has not settled yet. The log is a capability of
//! the silo that reads the channel, whose only key is `()`, as one log serves
//! every interface of a silo. The channel alone writes it, one request after
//! the other.
//!
//! What the channel sends, here as a function over any context that reaches the
//! log:
//!
//! ```
//! use teatro::messaging::CallError;
//! use teatro::placement::LocalOnSilo;
//! use teatro::system::log::{Append, LogApi, Unsettled};
//!
//! /// Stores a message, and answers its position.
//! pub async fn keep<C>(cx: &mut C, message: Unsettled) -> Result<Option<u64>, CallError>
//! where
//!     C: LocalOnSilo<LogApi, Append>,
//! {
//!     let messages = vec![message];
//!     cx.grain::<LogApi>(()).append(Append { messages }).await
//! }
//! ```
//!
//! `teatro-conformance` tests a log with the scenarios of its `log` module,
//! which `log_tests!` runs, and keeps one in memory, `Journal` in its
//! `src/replay/channel.rs`.
//!
//! An *entry* is a message with its position. A [`Line`] is what waits for one
//! grain. The channel stores with [`Append`], asks how far the log got with
//! [`Identify`], finds what waits with [`Lines`] and [`Read`], and drops what
//! is settled with [`ForgetEntries`].
//!
//! # Stored before answered
//!
//! When an [`Append`] is answered, its messages survive the end of the process.
//! What else they survive, such as a loss of power, is the log's to say.
//!
//! # All or none
//!
//! One [`Append`] stores every message of it, or none. Their positions follow
//! each other without a gap, in the order given. Without messages, nothing is
//! stored and the reply is `None`.
//!
//! A log that cannot store them all at once fails the turn. The channel sends
//! no more in one request than its settings allow, so a log with a limit of its
//! own names it to whoever chooses them.
//!
//! # No position twice
//!
//! Positions rise over the whole log, across lines, and none is ever given out
//! again, not even after the newest entry was forgotten and the log opened
//! again.
//!
//! # The newest position tells what was stored
//!
//! An answer to [`Identify`] counts every [`Append`] asked for before it,
//! whether that turn ended, failed or was dropped, and one that is not stored
//! by then never is. So if the newest position rose over a failed [`Append`],
//! all of its messages were stored, at the positions that end there; otherwise
//! none were.
//!
//! # One identity
//!
//! [`Identify`] answers the same
//! [`ChannelId`] for as long as positions go
//! on. A log draws it at random when it is created and keeps it. A log that was
//! restored from a backup, or copied, must be given a new one before it is
//! used: under the old one, positions that grains settled would be given out
//! again, and those messages dropped.
//!
//! A log may get a new one while a channel uses it, with or without entries.
//! It then has to fail everything else until it was asked [`Identify`], also
//! what was sent to the log before and is still to be done. The channel asks
//! again after a request that failed or had no answer, so one that has nothing
//! to do does not notice, and sends nothing else until it has the answer, as
//! its positions may be those of other messages here. Then it goes on with what
//! this log has:
//!
//! - whoever waited for an [`Append`] hears that its message may be
//!   [lost](crate::link::Loss::Lost), as a copy may hold it;
//! - entries of the log before that this one lacks are gone, and as the channel
//!   no longer has them it can only trace an error;
//! - entries that a grain settled before the log was copied, and that the copy
//!   still holds, run once more.
//!
//! # Time to live
//!
//! The log only keeps when an entry [expires](Unsettled::expires): it drops no
//! entry by itself.
//!
//! # Reading
//!
//! Following the pages of [`Lines`] misses no line that had an entry all along,
//! whatever was appended or forgotten meanwhile. The order of lines is the
//! log's to choose. A [`Read`] returns the oldest entries first.
//!
//! # Failed turns
//!
//! A turn may fail, or never be answered. Then nothing is known:
//!
//! - of an [`Append`], whether its messages were stored, which [`Identify`]
//!   tells;
//! - of a [`ForgetEntries`], which of its entries are gone, so it is sent
//!   again, and sending it again must do no harm.
//!
//! [`Identify`], [`Lines`] and [`Read`] change nothing.

use alloc::vec::Vec;
use core::num::NonZeroUsize;
use core::ops::RangeInclusive;
use core::time::Duration;

use teatro_core::ChannelId;
use teatro_core::Message;
use teatro_core::SiloOnly;
use teatro_core::runtime::Fingerprint;

/// The log in which a persistent channel keeps what it has not settled yet.
///
/// See [the module](crate::log) for what a log must keep.
#[teatro_macros::interface(
    crate = ::teatro_core,
    name = "_teatro.log",
    version = 1,
    key = (),
    placement = SiloOnly,
)]
pub trait LogApi {
    #[accepts]
    #[silo_only]
    fn identify(_: Identify);
    #[accepts]
    #[silo_only]
    fn append(_: Append);
    #[accepts]
    #[silo_only]
    fn lines(_: Lines);
    #[accepts]
    #[silo_only]
    fn read(_: Read);
    #[accepts]
    #[silo_only]
    fn forget(_: ForgetEntries);
}

/// What waits in a log for one grain.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct Line {
    /// Fingerprint of the grain's interface.
    pub interface: Fingerprint,
    /// The grain's key, encoded.
    pub key: Vec<u8>,
}

/// Ask which log this is and how far its positions got.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Identify;

impl Message for Identify {
    const NAME: &'static str = "_teatro.log.identify";
    type Reply = Identity;
}

/// The reply to [`Identify`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Identity {
    /// The identity of the log, drawn at random when it was created and kept
    /// in it.
    pub channel: ChannelId,
    /// The highest position the log ever gave out, also if its entry was
    /// forgotten since, or `None` if it gave out none.
    pub newest: Option<u64>,
}

/// A message to keep until it is forgotten.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Unsettled {
    /// The grain it is for.
    pub line: Line,
    /// The message.
    pub message: Fingerprint,
    /// The message, encoded.
    pub payload: Vec<u8>,
    /// When its time to live runs out, as the time since the Unix epoch,
    /// unless never: see [time to live](crate::log#time-to-live).
    pub expires: Option<Duration>,
}

/// Store messages; the reply is the position of the first one, or `None`
/// without messages.
///
/// See [all or none](crate::log#all-or-none).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Append {
    /// The messages, those of one grain in the order they are to run in.
    pub messages: Vec<Unsettled>,
}

impl Message for Append {
    const NAME: &'static str = "_teatro.log.append";
    type Reply = Option<u64>;
}

/// Ask for the next page of the lines that have entries: see
/// [reading](crate::log#reading).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Lines {
    /// Where the previous page ended, its [`next`](LinePage::next), or `None`
    /// to start with the first one.
    pub after: Option<Line>,
    /// How many lines the page holds at most.
    pub limit: NonZeroUsize,
}

impl Message for Lines {
    const NAME: &'static str = "_teatro.log.lines";
    type Reply = LinePage;
}

/// The lines a [`Lines`] read.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct LinePage {
    /// The lines.
    pub lines: Vec<Waiting>,
    /// Where the next page starts after, or `None` once there are no more.
    /// The page after it may be empty.
    pub next: Option<Line>,
}

/// A line that has entries.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Waiting {
    /// The line.
    pub line: Line,
    /// How many entries it has.
    pub entries: usize,
    /// The position of its oldest entry.
    pub first: u64,
}

/// Read entries of a line, the oldest first.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Read {
    /// The line.
    pub line: Line,
    /// The lowest position to read.
    pub from: u64,
    /// How many entries to read at most.
    pub entries: NonZeroUsize,
    /// How many bytes of payload to read at most, over all entries. The first
    /// entry is read however large it is.
    pub bytes: usize,
}

impl Message for Read {
    const NAME: &'static str = "_teatro.log.read";
    type Reply = Vec<Logged>;
}

/// An entry of a log.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Logged {
    /// Where the log keeps it.
    pub position: u64,
    /// The message.
    pub message: Fingerprint,
    /// The message, encoded.
    pub payload: Vec<u8>,
    /// As [`Unsettled::expires`] of the message.
    pub expires: Option<Duration>,
}

/// Drop the entries of a line at these positions, those that are there.
/// Sending it again does no harm, and an empty range drops nothing.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ForgetEntries {
    /// The line.
    pub line: Line,
    /// The positions.
    pub positions: RangeInclusive<u64>,
}

impl Message for ForgetEntries {
    const NAME: &'static str = "_teatro.log.forget";
    type Reply = ();
}

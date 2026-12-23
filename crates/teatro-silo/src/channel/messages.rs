//! The channel's interface, the messages it takes, and what its grain and its
//! runner tell each other.

use alloc::vec::Vec;
use core::fmt;
use core::ops::RangeInclusive;
use core::time::Duration;

use teatro::Message;
use teatro::SiloOnly;
use teatro::runtime::Fingerprint;
use teatro::system::Attempt;
use teatro::system::Identity;
use teatro::system::Line;
use teatro::system::LinePage;
use teatro::system::Lines;
use teatro::system::Logged;
use teatro::system::Progress;
use teatro::system::Read;
use teatro::system::Unsettled;

use super::machine::Deletion;
use super::machine::Ticket;
use crate::binding::Silo;
use crate::host::ReplySender;

/// A persistent channel of a silo: it has its [log](teatro::system::LogApi)
/// store the one-way messages for the interfaces routed through it, answers
/// their senders, and has the grains run them, in order for each grain, until
/// they are settled.
///
/// The grain only decides. Its runner, a task of its own, asks the log and the
/// grains, and tells it how that went.
#[teatro::interface(name = "_teatro.channel", version = 1, key = (), placement = SiloOnly)]
pub trait ChannelApi<S: Silo> {
    #[accepts]
    #[local]
    fn keep(_: Keep<S>);
    #[accepts]
    #[local]
    fn delete(_: Delete<S>);
    #[accepts]
    #[local]
    fn watch(_: Watch<S>);
    #[accepts]
    #[local]
    fn turn(_: Turn<S>);
}

/// Store a message. `answer` hears a `Result<(), Loss>` by `until`.
#[derive(Message)]
#[message(name = "_teatro.channel.keep", reply = ())]
pub struct Keep<S: Silo> {
    pub(crate) message: Unsettled,
    pub(crate) until: Duration,
    pub(crate) answer: ReplySender<S>,
}

impl<S: Silo> fmt::Debug for Keep<S> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Keep")
            .field("message", &self.message)
            .field("until", &self.until)
            .finish_non_exhaustive()
    }
}

/// Delete the entry of `line` at `position`. `answer` hears a
/// `Result<bool, Loss>` by `until`.
#[derive(Message)]
#[message(name = "_teatro.channel.delete", reply = ())]
pub struct Delete<S: Silo> {
    pub(crate) line: Line,
    pub(crate) position: u64,
    pub(crate) until: Duration,
    pub(crate) answer: ReplySender<S>,
}

impl<S: Silo> fmt::Debug for Delete<S> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Delete")
            .field("line", &self.line)
            .field("position", &self.position)
            .finish_non_exhaustive()
    }
}

/// Tell of the entries stored by now, or in doubt. `told` hears at once how
/// many the channel keeps, again when a grain settled some of those, unless it
/// did not read the last number yet, and is let go of once none of them is
/// left.
#[derive(Message)]
#[message(name = "_teatro.channel.watch", reply = ())]
pub struct Watch<S: Silo> {
    pub(crate) told: ReplySender<S>,
}

impl<S: Silo> fmt::Debug for Watch<S> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Watch").finish_non_exhaustive()
    }
}

/// How what the runner was asked to do went. `answer` hears the [`Todo`].
#[derive(Message)]
#[message(name = "_teatro.channel.turn", reply = ())]
pub struct Turn<S: Silo> {
    pub(crate) heard: Vec<Heard>,
    pub(crate) answer: ReplySender<S>,
}

impl<S: Silo> fmt::Debug for Turn<S> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Turn")
            .field("heard", &self.heard)
            .finish_non_exhaustive()
    }
}

/// What the runner does next.
#[derive(Debug, Default)]
pub(crate) struct Todo {
    pub(crate) orders: Vec<Order>,
    /// When it comes back, unless something is heard or it is poked before.
    pub(crate) wake_at: Option<Duration>,
}

/// What the runner is to do, as the [`Step`](super::machine::Step) of the same
/// name says.
#[derive(Debug)]
pub(crate) enum Order {
    Identify(u64),
    List(u64, Lines),
    Append(u64, Vec<Unsettled>),
    Read(Ticket, Read),
    Forget(Ticket, RangeInclusive<u64>),
    Find(Deletion),
    Attempt(Ticket, Attempt<Vec<u8>>),
}

/// How an [`Order`] went; `None` when no answer came in time.
#[derive(Debug)]
pub(crate) enum Heard {
    Identified(u64, Option<Identity>),
    Listed(u64, Option<LinePage>),
    Appended(u64, Option<Option<u64>>),
    Read(Ticket, Option<Vec<Logged>>),
    Forgotten(Ticket, bool),
    Found(Deletion, Option<Vec<Logged>>),
    Attempted(Ticket, Vec<(u64, Fingerprint)>, Option<Progress>),
}

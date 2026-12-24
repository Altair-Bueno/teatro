//! What a [`Reminders`](super::Reminders) grain is told and asked.

use alloc::vec::Vec;
use core::fmt;
use core::hash::Hash;
use core::time::Duration;

use teatro::CallError;
use teatro::GrainInterface;
use teatro::InterfaceId;
use teatro::Message;
use teatro::Outcome;
use teatro::SameAs;
use teatro::runtime::Acknowledgement;
use teatro::runtime::Fingerprint;
use teatro::system::Header;
use teatro::system::Kind;
use teatro::system::ReminderName;
use teatro::system::Schedule;

#[cfg(doc)]
use super::ReminderFront;
use crate::config::FiringConfig;
use crate::config::Pacing;

/// The reminder grain of one grain of interface `I`, delivering requests
/// `Q`: it keeps every reminder of that grain, which [`ReminderFront`] hands it
/// from whichever silo, so that a reminder is one reminder across the cluster.
///
/// A reminder grain is keyed by its grain's key and placed where that grain
/// may live too, though not always on the same silo: wherever the directory
/// says, first on the silo that asks for it. So its silo hosts `I`, and knows
/// the messages its reminders deliver.
#[teatro::interface(
    name = "_teatro.reminders",
    version = 1,
    key = I::Key,
    placement = SameAs<I>,
    params = &[InterfaceId::of::<I>()],
)]
pub trait RemindersApi<I: GrainInterface, Q: 'static = <I as GrainInterface>::Request> {
    #[accepts]
    #[silo_only]
    fn arm(_: Arm<Q>);
    #[accepts]
    fn arm_encoded(_: ArmEncoded);
    #[accepts]
    fn disarm(_: Disarm);
    #[accepts]
    fn due(_: Due);
    #[accepts]
    #[outcome(Delivery, acknowledged)]
    fn fired(_: Fired);
}

/// The reminder grain did not keep the reminder: the silo's clock wakes as
/// many grains as it may, or the request came encoded and this silo cannot
/// decode it. Also, in a store that outlives the silo, a start on a silo
/// whose binding does not know the time since the Unix epoch, or of a
/// request its codec cannot encode. The grain keeps the reminders it had.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
pub struct NotArmed;

/// Start or replace the reminder `name`: deliver `request` to the reminder
/// grain's grain on `schedule`, later deliveries spaced as `pacing` says.
/// A reminder grain on the silo that started the reminder takes it as it is;
/// one on another silo takes it as an [`ArmEncoded`].
pub struct Arm<Q> {
    /// The reminder.
    pub name: ReminderName,
    /// When to deliver the message.
    pub schedule: Schedule,
    /// How long after it came due the message is still worth delivering, as
    /// [`Message::TTL`]; `None` for ever.
    pub ttl: Option<Duration>,
    /// How later deliveries are spaced.
    pub pacing: Pacing,
    /// How each delivery is made, and made again.
    pub firings: FiringConfig,
    /// Request delivered to the grain.
    pub request: Q,
}

impl<Q> fmt::Debug for Arm<Q> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Arm")
            .field("name", &self.name)
            .field("schedule", &self.schedule)
            .field("ttl", &self.ttl)
            .field("pacing", &self.pacing)
            .field("firings", &self.firings)
            .finish_non_exhaustive()
    }
}

impl<Q: 'static> Message for Arm<Q> {
    const NAME: &'static str = "_teatro.reminders.arm";
    type Reply = Result<(), NotArmed>;
}

/// [`Arm`], crossing to the silo that holds the reminder grain: its request
/// travels as the message whose fingerprint is `message`, encoded as
/// `payload`, and that silo decodes it with its route of the grain's
/// interface.
#[derive(Debug, Clone, PartialEq, Eq)]
#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
pub struct ArmEncoded {
    /// The reminder.
    pub name: ReminderName,
    /// When to deliver the message.
    pub schedule: Schedule,
    /// How long after it came due the message is still worth delivering, as
    /// [`Message::TTL`]; `None` for ever.
    pub ttl: Option<Duration>,
    /// How later deliveries are spaced.
    pub pacing: Pacing,
    /// How each delivery is made, and made again.
    pub firings: FiringConfig,
    /// Fingerprint of the message delivered, as [`Fingerprint::get`] gives
    /// it.
    pub message: u64,
    /// The message, encoded with the cluster's codec.
    pub payload: Vec<u8>,
}

impl Message for ArmEncoded {
    const NAME: &'static str = "_teatro.reminders.arm_encoded";
    type Reply = Result<(), NotArmed>;
}

/// Stop the reminder `name`, if it is running.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
pub struct Disarm {
    /// The reminder.
    pub name: ReminderName,
}

impl Message for Disarm {
    const NAME: &'static str = "_teatro.reminders.disarm";
    type Reply = ();
}

/// Deliver the reminders that are due: what the silo's clock sends a reminder
/// grain when its earliest reminder comes due. It carries nothing: the grain
/// looks at its own table, so a `Due` with nothing due, sent twice, late or
/// by another silo's clock, delivers nothing.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
pub struct Due;

impl Message for Due {
    const NAME: &'static str = "_teatro.reminders.due";
    type Reply = ();
}

/// Whether `message` is [`Due`], which a clock that hears nothing of it sends
/// again.
pub(crate) fn is_due(message: Fingerprint) -> bool {
    message == Fingerprint::message::<Due>()
}

/// Whether `header` is that of a firing's outcome, which its reminder grain
/// does without: it fires again.
pub(crate) fn is_fired(header: &Header) -> bool {
    matches!(header.kind, Kind::Outcome | Kind::NoOutcome(_))
        && header.message == Fingerprint::message::<Fired>()
}

/// The message a reminder delivers, whichever it is, as the call whose outcome
/// is [`Fired`]. Nothing sends it: the reminder's grain takes the request the
/// reminder was started with.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Delivery;

impl Message for Delivery {
    const NAME: &'static str = "_teatro.reminders.delivery";
    type Reply = Acknowledgement;
}

/// One firing of a reminder: what travels with it, and comes back in its
/// [`Fired`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
pub struct Firing {
    /// The reminder.
    pub name: ReminderName,
    /// Which start of the reminder it belongs to, as the reminder grain
    /// numbered it.
    pub armed: u64,
    /// The firing, numbered by the reminder grain as it sent it.
    pub number: u64,
}

/// The outcome of a reminder's firing, which comes back to the reminder grain
/// that sent it: what became of it at the reminder's grain, whatever its turn
/// replied.
///
/// A `Fired` of an earlier start of the reminder, or of a reminder that is
/// gone, changes nothing, so one that comes late, twice, or after the reminder
/// was stopped or started again is harmless.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Fired {
    /// The firing.
    pub firing: Firing,
    /// How the turn that took it ended. [`CallError::Refused`] when none
    /// did, nor will; [`CallError::NoReply`] when nobody knows: it may still
    /// run.
    pub outcome: Result<Acknowledgement, CallError>,
}

impl Message for Fired {
    const NAME: &'static str = "_teatro.reminders.fired";
    type Reply = ();
}

impl Outcome<Delivery> for Fired {
    type Context = Firing;
}

impl From<(Firing, Result<Acknowledgement, CallError>)> for Fired {
    fn from((firing, outcome): (Firing, Result<Acknowledgement, CallError>)) -> Self {
        Self { firing, outcome }
    }
}

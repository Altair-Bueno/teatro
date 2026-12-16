use core::fmt;
use core::future::Future;
use core::marker::PhantomData;
use core::time::Duration;

use teatro_core::Accepts;
use teatro_core::Activation;
use teatro_core::GrainId;
use teatro_core::GrainInterface;
use teatro_core::InterfaceId;
use teatro_core::Message;
use teatro_core::SiloOnly;
use teatro_core::Undelivered;
use teatro_core::runtime::Fingerprint;
use xxhash_rust::const_xxh64::xxh64;

/// The name of a reminder, unique per grain: a 64-bit hash of its text,
/// computed at compile time, so it is fixed-size and can be stored and read
/// back after a restart.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
#[cfg_attr(feature = "serde", serde(transparent))]
pub struct ReminderName(u64);

impl ReminderName {
    /// The reminder called `name`.
    #[must_use]
    pub const fn new(name: &str) -> Self {
        Self(xxh64(name.as_bytes(), 0))
    }

    /// The raw hash, as stored.
    #[must_use]
    pub const fn get(self) -> u64 {
        self.0
    }
}

impl From<u64> for ReminderName {
    fn from(hash: u64) -> Self {
        Self(hash)
    }
}

/// Durable reminders that deliver messages to grains of interface `I`,
/// reactivating them if needed and surviving silo restarts. Messages are
/// stored encoded in buffers of type `B`.
///
/// One reminder is keyed by its target grain and a name. Grains register
/// reminders on themselves through [`LocalRemind`] and [`LocalForget`]; the
/// context encodes the message with the silo's codec. The grain behind this
/// interface is a client of storage shared by the cluster, so a reminder
/// still fires after the silo that registered it is gone.
pub struct ReminderApi<I, B>(PhantomData<fn() -> (I, B)>);

impl<I, B> fmt::Debug for ReminderApi<I, B> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("ReminderApi")
    }
}

impl<I: GrainInterface, B: 'static> GrainInterface for ReminderApi<I, B> {
    const NAME: &'static str = "teatro.reminder";
    const VERSION: u16 = 1;
    const PARAMS: &'static [InterfaceId] = &[InterfaceId::of::<I>()];
    type Key = (GrainId<I>, ReminderName);
    type Request = ReminderRequest<B>;
    type Placement = SiloOnly;
}

/// Mailbox of [`ReminderApi`].
#[derive(Debug)]
pub enum ReminderRequest<B> {
    /// See [`Register`].
    Register(Register<B>),
    /// See [`Unregister`].
    Unregister(Unregister),
}

/// Register or replace the reminder: deliver the encoded message after
/// `due`, then every `period`. When it fires, the message is decoded with
/// the target interface's [`DecodeRequest`](teatro_core::runtime::DecodeRequest).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Register<B> {
    /// Delay before the first delivery.
    pub due: Duration,
    /// Interval between later deliveries.
    pub period: Duration,
    /// Message delivered to the target grain.
    pub message: Fingerprint,
    /// Its encoding.
    pub payload: B,
}

impl<B: 'static> Message for Register<B> {
    const NAME: &'static str = "teatro.reminder.register";
    type Reply = ();
}

impl<B> From<Register<B>> for ReminderRequest<B> {
    fn from(msg: Register<B>) -> Self {
        Self::Register(msg)
    }
}

impl<I: GrainInterface, B: 'static> Accepts<Register<B>> for ReminderApi<I, B> {}

/// Remove the reminder, if it exists.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Unregister;

impl Message for Unregister {
    const NAME: &'static str = "teatro.reminder.unregister";
    type Reply = ();
}

impl<B> From<Unregister> for ReminderRequest<B> {
    fn from(msg: Unregister) -> Self {
        Self::Unregister(msg)
    }
}

impl<I: GrainInterface, B: 'static> Accepts<Unregister> for ReminderApi<I, B> {}

/// Capability: register a durable reminder that delivers message `M` to the
/// running grain.
///
/// The context encodes `M` for [`ReminderApi`], so a silo whose codec cannot
/// encode `M` cannot host a grain that asks for this, as with remote sends.
pub trait LocalRemind<M: Message>: Activation<Interface: Accepts<M>> {
    /// Deliver `msg` to this grain after `due`, then every `period`,
    /// replacing any reminder with the same name.
    fn remind(
        &mut self,
        name: ReminderName,
        due: Duration,
        period: Duration,
        msg: M,
    ) -> impl Future<Output = Result<(), Undelivered<M>>>;
}

/// [`LocalRemind`] for work-stealing executors.
pub trait Remind<M: Message>: Activation<Interface: Accepts<M>> {
    /// Deliver `msg` to this grain after `due`, then every `period`,
    /// replacing any reminder with the same name.
    fn remind(
        &mut self,
        name: ReminderName,
        due: Duration,
        period: Duration,
        msg: M,
    ) -> impl Future<Output = Result<(), Undelivered<M>>> + Send;
}

/// Capability: remove a reminder of the running grain.
pub trait LocalForget: Activation {
    /// Remove the reminder called `name`, if it exists.
    fn forget(&mut self, name: ReminderName) -> impl Future<Output = Result<(), Undelivered<()>>>;
}

/// [`LocalForget`] for work-stealing executors.
pub trait Forget: Activation {
    /// Remove the reminder called `name`, if it exists.
    fn forget(
        &mut self,
        name: ReminderName,
    ) -> impl Future<Output = Result<(), Undelivered<()>>> + Send;
}

#[cfg(test)]
mod tests {
    use super::ReminderName;

    /// Names are stored with their reminders: changing how they are hashed
    /// orphans every reminder registered before the change.
    #[test]
    fn reminder_names_are_stable_across_releases() {
        const WAKE: ReminderName = ReminderName::new("wake");
        assert_eq!(WAKE.get(), 3_232_808_315_644_247_772);
    }
}

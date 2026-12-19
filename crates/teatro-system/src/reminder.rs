use core::fmt;
use core::future::Future;
use core::marker::PhantomData;
use core::time::Duration;

use teatro_core::Accepts;
use teatro_core::Activation;
use teatro_core::GrainId;
use teatro_core::GrainInterface;
use teatro_core::InterfaceId;
use teatro_core::Interfaces;
use teatro_core::Message;
use teatro_core::NoReply;
use teatro_core::SiloOnly;
use teatro_core::Undelivered;
use teatro_core::runtime::Embed;
use teatro_core::runtime::Fingerprint;
use teatro_core::runtime::Pick;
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

/// When a reminder fires.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
pub enum Schedule {
    /// Once, after this long.
    Once(Duration),
    /// Again and again, this long apart, the first time one period from now.
    ///
    /// A backend whose schedules are coarser than the period refuses the
    /// reminder instead of firing it at another pace.
    Every(Duration),
}

/// Durable reminders that deliver messages to grains of interface `I`,
/// reactivating them if needed and surviving silo restarts. Messages are
/// stored encoded in buffers of type `B`.
///
/// One reminder is keyed by its target grain and a name. Grains register
/// reminders on themselves through [`LocalRemind`], or [`LocalSetReminder`]
/// for messages of any of their interfaces, and [`LocalForget`]; the
/// context encodes the message with the silo's codec. The grain behind this
/// interface is a client of storage shared by the cluster, so a reminder
/// still fires after the silo that registered it is gone.
///
/// A message is delivered at least once: it is sent again until the target
/// answers it, so a grain may see one twice. Firings that come due while
/// nobody can deliver them may collapse into a single late one.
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

/// Register or replace the reminder: deliver the encoded message on
/// `schedule`. When it fires, whoever delivers it decodes it again, so that
/// silo must know the message.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Register<B> {
    /// When to deliver the message.
    pub schedule: Schedule,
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
/// A silo without a network has no codec to encode with and hands every
/// message back.
pub trait LocalRemind<M: Message>: Activation<Interface: Accepts<M>> {
    /// Deliver `msg` to this grain on `schedule`, replacing any reminder
    /// with the same name.
    fn remind(
        &mut self,
        name: ReminderName,
        schedule: Schedule,
        msg: M,
    ) -> impl Future<Output = Result<(), Undelivered<M>>>;
}

/// [`LocalRemind`] for work-stealing executors.
pub trait Remind<M: Message>: Activation<Interface: Accepts<M>> {
    /// Deliver `msg` to this grain on `schedule`, replacing any reminder
    /// with the same name.
    fn remind(
        &mut self,
        name: ReminderName,
        schedule: Schedule,
        msg: M,
    ) -> impl Future<Output = Result<(), Undelivered<M>>> + Send;
}

/// Capability: register durable reminders that deliver messages of grain
/// `G`'s own interfaces to the running activation, including those of
/// interfaces only `G` implements, which no other grain can send.
///
/// The context encodes the message with the silo's codec, through
/// [`EncodeMail`](teatro_core::runtime::EncodeMail) of `G`'s interfaces,
/// and any silo routing `G` decodes it when the reminder fires. A private
/// message is stored only if `#[message(name)]` names it, so that it keeps
/// its fingerprint when its module moves; the reminder of any other is
/// refused.
pub trait LocalSetReminder<G: Interfaces>: Activation<Interface = G::Interface> {
    /// Deliver `msg` to this grain on `schedule`, replacing any reminder
    /// with the same name.
    fn remind<M, N>(
        &mut self,
        name: ReminderName,
        schedule: Schedule,
        msg: M,
    ) -> impl Future<Output = Result<(), NoReply>>
    where
        G::Implements: Pick<M, N>,
        G::Mailbox: Embed<<G::Implements as Pick<M, N>>::Request, N>;
}

/// [`LocalSetReminder`] for work-stealing executors.
pub trait SetReminder<G: Interfaces>: Activation<Interface = G::Interface> {
    /// Deliver `msg` to this grain on `schedule`, replacing any reminder
    /// with the same name.
    fn remind<M, N>(
        &mut self,
        name: ReminderName,
        schedule: Schedule,
        msg: M,
    ) -> impl Future<Output = Result<(), NoReply>> + Send
    where
        G::Implements: Pick<M, N>,
        G::Mailbox: Embed<<G::Implements as Pick<M, N>>::Request, N>;
}

/// Capability: remove a reminder of the running grain.
pub trait LocalForget: Activation {
    /// Remove the reminder called `name`, if it exists. A delivery already
    /// on its way may still arrive.
    fn forget(&mut self, name: ReminderName) -> impl Future<Output = Result<(), Undelivered<()>>>;
}

/// [`LocalForget`] for work-stealing executors.
pub trait Forget: Activation {
    /// Remove the reminder called `name`, if it exists. A delivery already
    /// on its way may still arrive.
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

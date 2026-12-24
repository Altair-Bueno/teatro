use alloc::boxed::Box;
use core::fmt;
use core::future::Future;
use core::num::NonZeroUsize;
use core::pin::Pin;
use core::task::Context;
use core::task::Poll;
use core::time::Duration;

use teatro::GrainInterface;
use teatro::runtime::Mailboxes;
#[cfg(feature = "tracing")]
use teatro::system::TraceContext;

use crate::channel::Through;
use crate::cluster::Cluster;
use crate::cluster::Network;
use crate::cluster::PeerOf;
use crate::cluster::Undeliverable;
use crate::config::SiloConfig;
use crate::host::Host;

/// A future the silo hands to its binding to run on the current thread.
pub type LocalTask = Pin<Box<dyn Future<Output = ()>>>;

/// A future the silo hands to its binding to run on any thread.
pub type SendTask = Pin<Box<dyn Future<Output = ()> + Send>>;

/// The executor-specific primitives a silo runs on: channels, time and
/// spawning. Implemented once per executor by crates such as `teatro-tokio`
/// or `teatro-embassy`.
///
/// The silo shares no mutable state outside grains, so a binding provides no
/// locks: channels are its only means of synchronisation. `now` and `sleep`
/// may be called from any thread that awaits a reply, including threads
/// outside the binding's executor.
pub trait Binding: 'static {
    /// Channels carrying requests to grains and replies to callers.
    type Channels: Channels;
    /// Future returned by [`sleep`](Self::sleep).
    type Sleep: Future<Output = ()>;

    /// Time elapsed on a monotonic clock since an arbitrary origin, used for
    /// time to live and timeouts.
    fn now(&self) -> Duration;

    /// Wait for `duration`.
    fn sleep(&self, duration: Duration) -> Self::Sleep;

    /// Wait until [`now`](Self::now) reaches `until`, or not at all once it
    /// did. By default it reads the clock and [sleeps](Self::sleep) for what
    /// is left. A binding whose timers take an instant overrides it, as every
    /// awaited call sleeps this way.
    fn sleep_until(&self, until: Duration) -> Self::Sleep {
        self.sleep(until.saturating_sub(self.now()))
    }

    /// The time since the Unix epoch, for what is kept longer than the silo
    /// runs, such as the deadlines of reminders in a store that outlives it.
    /// `None`, the default, when the binding does not know it: the silo then
    /// refuses such reminders.
    ///
    /// It advances as [`now`](Self::now) does, from one reading of the wall
    /// clock, so that a wall clock set while the silo runs moves no deadline.
    /// A binding that wraps another passes it on.
    fn since_epoch(&self) -> Option<Duration> {
        None
    }
}

/// Run activations of grains implementing
/// [`LocalDispatch`](teatro::runtime::LocalDispatch) on the current thread.
pub trait SpawnLocal: Binding {
    /// Run `task` to completion, detached.
    ///
    /// # Errors
    ///
    /// Hands `task` back when the executor cannot take it, such as a full
    /// task queue.
    fn spawn_local(&self, task: LocalTask) -> Result<(), LocalTask>;

    /// [`spawn_local`](Self::spawn_local), waiting while the executor has no
    /// room for `task`.
    ///
    /// The silo's [`Spawner`](crate::Spawner) starts no other task
    /// meanwhile, and the tasks running may be waiting for one it holds. So
    /// room must come without any of them having to end: a binding that
    /// queues tasks frees its queue as the executor picks them up. One that
    /// can only run a fixed number of tasks at once runs a
    /// [`LocalDriver`](crate::LocalDriver) in one of them instead, which has
    /// no such limit.
    ///
    /// # Errors
    ///
    /// Hands `task` back when the executor will never take it, such as once
    /// it is gone. The spawner then drops it.
    fn offer_local(&self, task: LocalTask) -> impl Future<Output = Result<(), LocalTask>>;
}

/// Run activations of grains implementing
/// [`Dispatch`](teatro::runtime::Dispatch) on any thread.
pub trait Spawn: Binding {
    /// Run `task` to completion, detached.
    ///
    /// # Errors
    ///
    /// Hands `task` back when the executor cannot take it.
    fn spawn(&self, task: SendTask) -> Result<(), SendTask>;

    /// [`spawn`](Self::spawn), waiting while the executor has no room for
    /// `task`, as [`SpawnLocal::offer_local`] does.
    ///
    /// # Errors
    ///
    /// Hands `task` back when the executor will never take it, such as once
    /// it is gone.
    fn offer(&self, task: SendTask) -> impl Future<Output = Result<(), SendTask>> + Send;
}

/// How many of something are allowed: values a channel queues before
/// refusing more, frames in flight, attempts at a delivery.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
pub enum Capacity {
    /// At most this many.
    Bounded(NonZeroUsize),
    /// No limit but the memory of the silo.
    Unbounded,
}

impl Capacity {
    /// Room for a single value, as a reply needs.
    pub const ONE: Self = Self::Bounded(NonZeroUsize::MIN);

    /// `Bounded(n)`, or `Unbounded` for zero.
    #[must_use]
    pub const fn from_const(n: usize) -> Self {
        match NonZeroUsize::new(n) {
            Some(n) => Self::Bounded(n),
            None => Self::Unbounded,
        }
    }

    /// The bound, or `None` when there is none.
    #[must_use]
    pub const fn limit(self) -> Option<usize> {
        match self {
            Self::Bounded(n) => Some(n.get()),
            Self::Unbounded => None,
        }
    }
}

/// Multi-producer, single-consumer channels whose senders can wait for
/// room.
pub trait Channels: 'static {
    /// Sending half; cloning it adds a producer.
    type Sender<T: 'static>: Clone;
    /// Receiving half.
    type Receiver<T: 'static>;
    /// Room for one value, reserved in a channel by
    /// [`reserve`](Self::reserve).
    type Permit<'a, T: 'static>
    where
        Self: 'a;

    /// A new channel queueing up to `capacity` values. A binding whose
    /// channels have a size of their own may queue fewer, but one asked for
    /// up to three values must hold as many as asked, and one asked for more
    /// at least three, which the silo's clock relies on.
    fn channel<T: 'static>(capacity: Capacity) -> (Self::Sender<T>, Self::Receiver<T>);

    /// Queue `value` without waiting.
    ///
    /// # Errors
    ///
    /// Hands `value` back when the channel is full or its receiver is gone.
    fn try_send<T: 'static>(sender: &Self::Sender<T>, value: T) -> Result<(), T>;

    /// Wait until the channel has room, and reserve it: `None` once the
    /// receiver is gone or closed. Dropping the future or the permit gives the
    /// room back. The future has its task woken only while it lives, so
    /// whoever polls it by hand keeps it and polls the same one again.
    fn reserve<T: 'static>(
        sender: &Self::Sender<T>,
    ) -> impl Future<Output = Option<Self::Permit<'_, T>>>;

    /// Reserve room in the channel without waiting: `None` when it is full,
    /// or once the receiver is gone or closed. Dropping the permit gives
    /// the room back.
    fn try_reserve<T: 'static>(sender: &Self::Sender<T>) -> Option<Self::Permit<'_, T>>;

    /// Queue `value` in the room `permit` reserved.
    fn send<T: 'static>(permit: Self::Permit<'_, T>, value: T);

    /// Refuse further values while still handing out those already queued.
    fn close<T: 'static>(receiver: &mut Self::Receiver<T>);

    /// How many more values `sender` can queue right now: `None` once the
    /// receiver is gone, `Some(0)` when the channel is full.
    fn room<T: 'static>(sender: &Self::Sender<T>) -> Option<usize>;

    /// Take the next value if one is queued.
    fn try_recv<T: 'static>(receiver: &mut Self::Receiver<T>) -> Option<T>;

    /// Poll for the next value: `Ready(None)` once every sender is gone.
    fn poll_recv<T: 'static>(
        receiver: &mut Self::Receiver<T>,
        cx: &mut Context<'_>,
    ) -> Poll<Option<T>>;

    /// Wait for the next value: `None` once every sender is gone.
    fn recv<T: 'static>(receiver: &mut Self::Receiver<T>) -> Recv<'_, Self, T> {
        Recv { receiver }
    }
}

/// Future of [`Channels::recv`].
pub struct Recv<'a, C: Channels + ?Sized, T: 'static> {
    receiver: &'a mut C::Receiver<T>,
}

impl<C: Channels + ?Sized, T: 'static> fmt::Debug for Recv<'_, C, T> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("Recv")
    }
}

impl<C: Channels + ?Sized, T: 'static> Future for Recv<'_, C, T> {
    type Output = Option<T>;

    fn poll(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<T>> {
        C::poll_recv(self.receiver, cx)
    }
}

/// [`Channels`] whose ends move between threads, for silos hosting grains
/// that implement [`Dispatch`](teatro::runtime::Dispatch).
pub trait SendChannels: Channels {
    /// [`reserve`](Channels::reserve), as a future that moves between
    /// threads.
    fn reserve_send<T: Send + 'static>(
        sender: &Self::Sender<T>,
    ) -> impl Future<Output = Option<Self::Permit<'_, T>>> + Send;
}

/// A deployment: the grains and capabilities one silo hosts, declared as a
/// type so that a grain asking for a capability the silo lacks fails to
/// register at compile time.
///
/// Silos live for the whole program, so the engine takes them as
/// `&'static`: leak a `Box`, or use a `static` cell on targets without a
/// heap allocator for boxes.
pub trait Silo: Sized + 'static {
    /// Primitives the silo runs on.
    type Binding: Binding;
    /// What its frames carry across links: [`Standalone`](crate::Standalone)
    /// for a silo without peers.
    type Cluster: Cluster;

    /// The silo's binding.
    fn binding(&self) -> &Self::Binding;

    /// The silo's settings.
    fn config(&self) -> &SiloConfig;

    /// The silo's part in its cluster, or `None` for a silo without peers,
    /// whose messages to grains it does not host are handed back.
    fn network(&self) -> Option<&Network<Self>> {
        None
    }

    /// Hear of a message the silo gave up: a frame its network drops, as it
    /// was forwarded too often, no grain here serves or could take it, it
    /// could not be decoded, or no link would carry it on; a frame a link
    /// took but could not carry, which it reports through
    /// [`Client::undelivered`](crate::Client::undelivered); and every
    /// message the silo itself gives up, such as a topic item offered as
    /// often as [`delivery_attempts`](crate::SiloConfig::delivery_attempts)
    /// allows, or a reminder that its reminder grain gives up. Every silo calls
    /// it, one without a network too.
    ///
    /// It hears nothing of a single firing of a reminder that was lost, nor of
    /// a lost [acknowledgement] of one. A one-shot reminder fires again until
    /// it is given up, which is told once, by the silo of its reminder grain; a
    /// periodic one goes on with its next firing, so nobody tells of the lost
    /// one. Two losses of a firing are told all the same: a frame of one that
    /// could not be decoded, as nothing else says why the reminder does not get
    /// through, and one that a link reports through `Client::undelivered`,
    /// which cannot tell it from another message.
    ///
    /// [acknowledgement]: teatro::system::Wanted::Acknowledgement
    ///
    /// It runs in whatever task or turn gave the message up, so it must not
    /// block: hand any work to a grain or a task. A panic in it ends the
    /// process, as [a grain's does](crate::Boot::start).
    ///
    /// A whole queue may be given up in one go, one call after the other with
    /// no other task running in between, as when a grain cannot be loaded. A
    /// hook that hands its work on through a bounded channel then needs room
    /// for the whole burst, or has to count what it could not pass on: what a
    /// full channel refuses it is heard of no more. On embassy, the unbounded
    /// channels are bounded too.
    ///
    /// When a [`call_into`](teatro::CallInto) is answered on this silo, its
    /// outcome is not given up for want of room for a task to carry it: it
    /// waits, however many do, until the binding has room. Only on a binding
    /// that bounds its unbounded channels, such as embassy's, or on a silo
    /// without a network that hosts no [spawner](teatro::system::SpawnApi),
    /// may it come here for that reason: when neither a pinned grain here nor
    /// the ingress of a silo in a cluster takes it either. An outcome for a
    /// grain on another silo, on its way there or back from it, may also come
    /// here while neither the binding nor the spawner's mailbox has room, as
    /// the silo's ingress needs a task of its own for it.
    ///
    /// By default, it does nothing.
    fn undelivered(&'static self, lost: &Undeliverable<PeerOf<Self>>) {
        let _ = lost;
    }

    /// The distributed trace `span` is part of, for the messages sent from it
    /// to carry. `None` when nobody keeps such traces.
    ///
    /// By default, `None`; with the `opentelemetry` feature, the
    /// OpenTelemetry trace of the span, as
    /// [`trace::opentelemetry::context`](crate::trace::opentelemetry::context)
    /// finds it.
    #[cfg(feature = "tracing")]
    fn trace_context(&self, span: &tracing::Span) -> Option<TraceContext> {
        #[cfg(feature = "opentelemetry")]
        return crate::trace::opentelemetry::context(span);
        #[cfg(not(feature = "opentelemetry"))]
        {
            let _ = span;
            None
        }
    }

    /// Make `span`, just created, part of the distributed trace of the span
    /// `sender`, whose message it is about: as its child, or linked to it.
    ///
    /// Asked whenever `sender` is no parent of `span` already: it is on
    /// another silo, or does not wait for what it sent.
    ///
    /// By default, does nothing; with the `opentelemetry` feature, makes
    /// `span` a child of `sender` in OpenTelemetry, as
    /// [`trace::opentelemetry::adopt`](crate::trace::opentelemetry::adopt)
    /// does. Such a child is no parent for the `tracing` subscriber, which
    /// keeps parents open while their children live.
    #[cfg(feature = "tracing")]
    fn continue_trace(&self, span: &tracing::Span, sender: TraceContext) {
        #[cfg(feature = "opentelemetry")]
        crate::trace::opentelemetry::adopt(span, sender);
        #[cfg(not(feature = "opentelemetry"))]
        {
            let _ = (span, sender);
        }
    }
}

/// The silo hosts, or knows how to reach, grains of interface `I`.
///
/// Grain contexts implement messaging and capability traits for `I` only
/// when their silo implements `Route<I>`.
pub trait Route<I: GrainInterface>: Silo {
    /// What the mailboxes of grains of `I` carry on this silo: the
    /// interface's requests, or, where the silo hosts a grain that
    /// implements other interfaces too, the grain's mailbox.
    type Mail: From<I::Request> + 'static;

    /// The interfaces whose messages [`Mail`](Self::Mail) carries, as an
    /// `Also` list: `I`, or every interface of the grain hosted here.
    /// Requests from other silos are decoded with them.
    type Implements: Mailboxes;

    /// A request of one of [`Implements`](Self::Implements), as mail.
    fn mail(request: <Self::Implements as Mailboxes>::Mail) -> Self::Mail;

    /// The request in `mail`, as one of [`Implements`](Self::Implements):
    /// the inverse of [`mail`](Self::mail).
    fn unmail(mail: Self::Mail) -> <Self::Implements as Mailboxes>::Mail;

    /// Where requests for grains of `I` go.
    fn host(&self) -> &Host<I, Self, Self::Mail>;

    /// The persistent channel that one-way messages for grains of `I` go
    /// through, by default none: see [`channel`](crate::local::channel). The
    /// answer is the same for as long as the silo runs.
    fn channel(&self) -> Option<Through<'_, I, Self>> {
        None
    }
}

/// Implements [`Route`] for a silo, one interface per field that holds its
/// [`Host`]. `as Grain` names the grain hosted there when it implements
/// other interfaces too, with `Interfaces`. `SetReminderApi<Api, _>` routes a
/// field holding the [`ReminderHosts`](crate::ReminderHosts) of `Api`, whose
/// reminders hold what the silo's route of `Api` carries: it routes their
/// `SetReminderApi`, `RemindersApi` and the reminder grains' `StoreApi`, next
/// to the silo's `ClockApi` routed on its own line. `SetReminderApi<Api>` and
/// `SetReminderApi<Api, Mail>` route reminders that deliver the requests of
/// `Api`, or `Mail`, the same way. A [`ReminderHosts<Api, Self>`](crate::ReminderHosts) field holds what
/// `SetReminderApi<Api, _>` routes; one routed `SetReminderApi<Api>` for a
/// grain routed `as Grain` names the requests, `ReminderHosts<Api, Self, <Api
/// as GrainInterface>::Request>`. The macro matches `SetReminderApi` by that
/// name, and a reminder route under any other routes each through paths such as
/// `device_reminders.front`.
///
/// ```ignore
/// routes!(Node {
///     CounterApi => counters,
///     SpawnApi<SendTask> => spawner,
///     DeviceApi => devices as Device,
///     ClockApi<Shared> => clock,
///     SetReminderApi<DeviceApi, _> => device_reminders,
/// });
/// routes!(impl<B: Binding> Kit<B> {
///     CounterApi => counters,
/// });
/// ```
///
/// A field holding a [`Stored`](crate::Stored) is routed in one line, as
/// `stored LampApi = Lamp => lamps`, which routes `LampApi` and
/// `StoreApi<Lamp>`, or `stored LampApi as Lamp => lamps` for a grain
/// deriving `Interfaces`, routed `as Lamp` as below; one holding a
/// [`TopicHosts`](crate::TopicHosts), as
/// `topic Chatter => chatter`, which routes its publisher, streams, store
/// and fanout. A path such as `lamps.grains` routes a single host of a
/// bundle. The names `stored` and `topic` are only read where a route would
/// otherwise be two types side by side.
///
/// An interface routed `through` a field, as `through outbox: OrderApi =>
/// orders`, has its one-way messages go through the [persistent
/// channel](crate::local::channel) whose `Host<ChannelApi<Self>, Self>` that
/// field holds: they are stored before the sender hears that they were taken.
/// It comes before the other forms of one interface too, as in `through outbox:
/// OrderApi => orders as Order` and `through outbox: stored OrderApi = Order =>
/// orders`. The name `through` is only read where it, too, would otherwise be a
/// type side by side with another. The channel needs no route of its own.
///
/// A silo hosts a grain through a route whose mail is the grain's mailbox,
/// so a grain deriving `Interfaces`, such as one that implements a private
/// interface, is routed `as Grain`: the silo then decodes every message
/// the grain may have stored for itself, such as a reminder's. A field
/// holding such a host names its mail: `Host<LampApi, Self, Mail<LampApi,
/// Self>>`.
///
/// A silo that only reaches such grains, through `host_remote`, can route the
/// interface alone, `LampApi => lamps`, and need not know the grain's type.
/// The messages of an attempt
/// ([`Client::attempt_local`](crate::Client::attempt_local)), those of
/// private interfaces too, travel on as stored to the silo that holds the
/// grain, which decodes them. `as Grain` changes one thing for it: while the
/// directory says that only draining silos host the grain, an attempt of
/// private messages alone then waits here for the next host, for the response
/// timeout at most, rather than resolve to `None` at once. The reminders of
/// such grains need nothing of it: only a silo that hosts a grain keeps and
/// fires its reminders, and one that only reaches it hands starts and stops on.
///
/// ```
/// use teatro::system::{SpawnApi, StoreApi};
/// use teatro_silo::{Boot, Host, HostConfig, LocalTask, Mail, Silo, SiloConfig, Standalone, local};
/// use teatro_tokio::TokioLocal;
///
/// #[teatro::interface(name = "doc.lamp", version = 1, key = u8, placement = teatro::Anywhere)]
/// trait LampApi {}
///
/// #[teatro::interface(private)]
/// trait LampReminders {
///     #[message(name = "doc.lamp.dim")]
///     fn dim();
/// }
///
/// #[derive(Default, teatro::LocalDispatch, teatro::Interfaces)]
/// #[interfaces(LampReminders)]
/// struct Lamp;
///
/// impl teatro::Grain for Lamp {
///     type Interface = LampApi;
///     type Error = teatro::NoReply;
/// }
///
/// impl teatro::Virtual for Lamp {}
///
/// impl<C> teatro::LocalHandle<Dim, C> for Lamp {
///     async fn handle(&mut self, _: Dim, _: &mut C) -> Result<(), teatro::NoReply> {
///         Ok(())
///     }
/// }
///
/// struct Node {
///     binding: TokioLocal,
///     config: SiloConfig,
///     spawner: Host<SpawnApi<LocalTask>, Self>,
///     lamps: Host<LampApi, Self, Mail<LampApi, Self>>,
///     lamp_store: Host<StoreApi<Lamp>, Self>,
/// }
///
/// impl Silo for Node {
///     type Binding = TokioLocal;
///     type Cluster = Standalone;
///
///     fn binding(&self) -> &TokioLocal {
///         &self.binding
///     }
///
///     fn config(&self) -> &SiloConfig {
///         &self.config
///     }
/// }
///
/// teatro_silo::routes!(Node {
///     SpawnApi<LocalTask> => spawner,
///     LampApi => lamps as Lamp,
///     StoreApi<Lamp> => lamp_store,
/// });
///
/// fn lamps(boot: &mut Boot<Node>) {
///     let _ = local::host_virtual::<Lamp, Node>(boot, HostConfig::default());
/// }
/// ```
///
/// Routed without `as Lamp`, the silo cannot host the grain:
///
/// ```compile_fail,E0271
/// use teatro::system::{SpawnApi, StoreApi};
/// use teatro_silo::{Boot, Host, HostConfig, LocalTask, Silo, SiloConfig, Standalone, local};
/// use teatro_tokio::TokioLocal;
///
/// #[teatro::interface(name = "doc.lamp", version = 1, key = u8, placement = teatro::Anywhere)]
/// trait LampApi {}
///
/// #[teatro::interface(private)]
/// trait LampReminders {
///     #[message(name = "doc.lamp.dim")]
///     fn dim();
/// }
///
/// #[derive(Default, teatro::LocalDispatch, teatro::Interfaces)]
/// #[interfaces(LampReminders)]
/// struct Lamp;
///
/// impl teatro::Grain for Lamp {
///     type Interface = LampApi;
///     type Error = teatro::NoReply;
/// }
///
/// impl teatro::Virtual for Lamp {}
///
/// impl<C> teatro::LocalHandle<Dim, C> for Lamp {
///     async fn handle(&mut self, _: Dim, _: &mut C) -> Result<(), teatro::NoReply> {
///         Ok(())
///     }
/// }
///
/// struct Node {
///     binding: TokioLocal,
///     config: SiloConfig,
///     spawner: Host<SpawnApi<LocalTask>, Self>,
///     lamps: Host<LampApi, Self>,
///     lamp_store: Host<StoreApi<Lamp>, Self>,
/// }
///
/// impl Silo for Node {
///     type Binding = TokioLocal;
///     type Cluster = Standalone;
///
///     fn binding(&self) -> &TokioLocal {
///         &self.binding
///     }
///
///     fn config(&self) -> &SiloConfig {
///         &self.config
///     }
/// }
///
/// teatro_silo::routes!(Node {
///     SpawnApi<LocalTask> => spawner,
///     LampApi => lamps,
///     StoreApi<Lamp> => lamp_store,
/// });
///
/// fn lamps(boot: &mut Boot<Node>) {
///     let _ = local::host_virtual::<Lamp, Node>(boot, HostConfig::default());
/// }
/// ```
///
/// Such a grain hosted with its store is routed `stored LampApi as Lamp`. Its
/// [`Stored`](crate::Stored) field follows the route, so it is written as for
/// any other grain:
///
/// ```
/// use teatro::system::SpawnApi;
/// use teatro_silo::{Boot, Host, LocalTask, MemoryStores, Silo, SiloConfig, Standalone, Stored};
/// use teatro_silo::{StoredConfig, local};
/// use teatro_tokio::TokioLocal;
///
/// #[teatro::interface(name = "doc.lamp", version = 1, key = u8, placement = teatro::Anywhere)]
/// trait LampApi {}
///
/// #[teatro::interface(private)]
/// trait LampReminders {
///     #[message(name = "doc.lamp.dim")]
///     fn dim();
/// }
///
/// #[derive(Default, Clone, teatro::LocalDispatch, teatro::Interfaces)]
/// #[interfaces(LampReminders)]
/// struct Lamp;
///
/// impl teatro::Grain for Lamp {
///     type Interface = LampApi;
///     type Error = teatro::NoReply;
/// }
///
/// impl teatro::Virtual for Lamp {}
///
/// impl<C> teatro::LocalHandle<Dim, C> for Lamp {
///     async fn handle(&mut self, _: Dim, _: &mut C) -> Result<(), teatro::NoReply> {
///         Ok(())
///     }
/// }
///
/// struct Node {
///     binding: TokioLocal,
///     config: SiloConfig,
///     spawner: Host<SpawnApi<LocalTask>, Self>,
///     lamps: Stored<Lamp, Self>,
/// }
///
/// impl Silo for Node {
///     type Binding = TokioLocal;
///     type Cluster = Standalone;
///
///     fn binding(&self) -> &TokioLocal {
///         &self.binding
///     }
///
///     fn config(&self) -> &SiloConfig {
///         &self.config
///     }
/// }
///
/// teatro_silo::routes!(Node {
///     SpawnApi<LocalTask> => spawner,
///     stored LampApi as Lamp => lamps,
/// });
///
/// fn lamps(boot: &mut Boot<Node>) -> Stored<Lamp, Node> {
///     local::host_stored(boot, StoredConfig::default(), MemoryStores)
/// }
/// ```
#[macro_export]
macro_rules! routes {
    (@each [$($generics:tt)*] $silo:ty; $(,)?) => {};
    (@each [$($generics:tt)*] $silo:ty; SetReminderApi<$target:ty, _> => $field:ident $(. $part:ident)* $(, $($rest:tt)*)?) => {
        $crate::routes!(
            @each [$($generics)*] $silo;
            $crate::reexport::SetReminderApi<$target, <$silo as $crate::Route<$target>>::Mail> => $field $(. $part)* . front,
            $crate::RemindersApi<$target, <$silo as $crate::Route<$target>>::Mail> => $field $(. $part)* . reminders . grains,
            $crate::reexport::StoreApi<$crate::Reminders<$target, <$silo as $crate::Route<$target>>::Mail>> => $field $(. $part)* . reminders . store,
            $crate::reexport::ScanApi<$crate::Reminders<$target, <$silo as $crate::Route<$target>>::Mail>> => $field $(. $part)* . scanner,
            $crate::LookoutApi<$target, <$silo as $crate::Route<$target>>::Mail> => $field $(. $part)* . lookout,
            $($($rest)*)?
        );
    };
    (@each [$($generics:tt)*] $silo:ty; SetReminderApi<$target:ty $(, $mail:ty)?> => $field:ident $(. $part:ident)* $(, $($rest:tt)*)?) => {
        $crate::routes!(
            @each [$($generics)*] $silo;
            $crate::reexport::SetReminderApi<$target $(, $mail)?> => $field $(. $part)* . front,
            $crate::RemindersApi<$target $(, $mail)?> => $field $(. $part)* . reminders . grains,
            $crate::reexport::StoreApi<$crate::Reminders<$target $(, $mail)?>> => $field $(. $part)* . reminders . store,
            $crate::reexport::ScanApi<$crate::Reminders<$target $(, $mail)?>> => $field $(. $part)* . scanner,
            $crate::LookoutApi<$target $(, $mail)?> => $field $(. $part)* . lookout,
            $($($rest)*)?
        );
    };
    (@each [$($generics:tt)*] $silo:ty; $interface:ty => $field:ident $(. $part:ident)* as $grain:ty $(, $($rest:tt)*)?) => {
        $crate::routes!(@route [$($generics)*] $silo; [] $interface => $field $(. $part)* as $grain);
        $crate::routes!(@each [$($generics)*] $silo; $($($rest)*)?);
    };
    (@each [$($generics:tt)*] $silo:ty; $interface:ty => $field:ident $(. $part:ident)* $(, $($rest:tt)*)?) => {
        $crate::routes!(@route [$($generics)*] $silo; [] $interface => $field $(. $part)*);
        $crate::routes!(@each [$($generics)*] $silo; $($($rest)*)?);
    };
    (@each [$($generics:tt)*] $silo:ty; through $channel:ident $(. $of:ident)*: $interface:ty => $field:ident $(. $part:ident)* as $grain:ty $(, $($rest:tt)*)?) => {
        $crate::routes!(@route [$($generics)*] $silo; [$channel $(. $of)*] $interface => $field $(. $part)* as $grain);
        $crate::routes!(@each [$($generics)*] $silo; $($($rest)*)?);
    };
    (@each [$($generics:tt)*] $silo:ty; through $channel:ident $(. $of:ident)*: $interface:ty => $field:ident $(. $part:ident)* $(, $($rest:tt)*)?) => {
        $crate::routes!(@route [$($generics)*] $silo; [$channel $(. $of)*] $interface => $field $(. $part)*);
        $crate::routes!(@each [$($generics)*] $silo; $($($rest)*)?);
    };
    (@each [$($generics:tt)*] $silo:ty; through $channel:ident $(. $of:ident)*: stored $interface:ty = $grain:ty => $field:ident $(. $part:ident)* $(, $($rest:tt)*)?) => {
        $crate::routes!(
            @each [$($generics)*] $silo;
            through $channel $(. $of)*: $interface => $field $(. $part)* . grains,
            $crate::reexport::StoreApi<$grain> => $field $(. $part)* . store,
            $($($rest)*)?
        );
    };
    (@each [$($generics:tt)*] $silo:ty; through $channel:ident $(. $of:ident)*: stored $interface:ty as $grain:ty => $field:ident $(. $part:ident)* $(, $($rest:tt)*)?) => {
        $crate::routes!(
            @each [$($generics)*] $silo;
            through $channel $(. $of)*: $interface => $field $(. $part)* . grains as $grain,
            $crate::reexport::StoreApi<$grain> => $field $(. $part)* . store,
            $($($rest)*)?
        );
    };
    (@route [$($generics:tt)*] $silo:ty; [$($channel:ident $(. $of:ident)*)?] $interface:ty => $field:ident $(. $part:ident)* as $grain:ty) => {
        impl<$($generics)*> $crate::Route<$interface> for $silo {
            type Mail = <$grain as $crate::reexport::Interfaces>::Mailbox;
            type Implements = <$grain as $crate::reexport::Interfaces>::Implements;

            fn mail(request: Self::Mail) -> Self::Mail {
                request
            }

            fn unmail(mail: Self::Mail) -> Self::Mail {
                mail
            }

            fn host(&self) -> &$crate::Host<$interface, Self, Self::Mail> {
                &self.$field $(. $part)*
            }
            $(
                fn channel(&self) -> ::core::option::Option<$crate::Through<'_, $interface, Self>> {
                    ::core::option::Option::Some(self.$channel $(. $of)*.through())
                }
            )?
        }
    };
    (@route [$($generics:tt)*] $silo:ty; [$($channel:ident $(. $of:ident)*)?] $interface:ty => $field:ident $(. $part:ident)*) => {
        impl<$($generics)*> $crate::Route<$interface> for $silo {
            type Mail = <$interface as $crate::reexport::GrainInterface>::Request;
            type Implements = $crate::reexport::Also<$interface, ::core::convert::Infallible>;

            fn mail(
                request: $crate::reexport::Also<Self::Mail, ::core::convert::Infallible>,
            ) -> Self::Mail {
                match request {
                    $crate::reexport::Also::Here(request) => request,
                    $crate::reexport::Also::There(never) => match never {},
                }
            }

            fn unmail(
                mail: Self::Mail,
            ) -> $crate::reexport::Also<Self::Mail, ::core::convert::Infallible> {
                $crate::reexport::Also::Here(mail)
            }

            fn host(&self) -> &$crate::Host<$interface, Self, Self::Mail> {
                &self.$field $(. $part)*
            }
            $(
                fn channel(&self) -> ::core::option::Option<$crate::Through<'_, $interface, Self>> {
                    ::core::option::Option::Some(self.$channel $(. $of)*.through())
                }
            )?
        }
    };
    (@each [$($generics:tt)*] $silo:ty; stored $interface:ty = $grain:ty => $field:ident $(. $part:ident)* $(, $($rest:tt)*)?) => {
        $crate::routes!(
            @each [$($generics)*] $silo;
            $interface => $field $(. $part)* . grains,
            $crate::reexport::StoreApi<$grain> => $field $(. $part)* . store,
            $($($rest)*)?
        );
    };
    (@each [$($generics:tt)*] $silo:ty; stored $interface:ty as $grain:ty => $field:ident $(. $part:ident)* $(, $($rest:tt)*)?) => {
        $crate::routes!(
            @each [$($generics)*] $silo;
            $interface => $field $(. $part)* . grains as $grain,
            $crate::reexport::StoreApi<$grain> => $field $(. $part)* . store,
            $($($rest)*)?
        );
    };
    (@each [$($generics:tt)*] $silo:ty; topic $topic:ty => $field:ident $(. $part:ident)* $(, $($rest:tt)*)?) => {
        $crate::routes!(
            @each [$($generics)*] $silo;
            $crate::reexport::TopicApi<$topic> => $field $(. $part)* . publisher,
            $crate::reexport::StreamApi<$topic> => $field $(. $part)* . streams . grains,
            $crate::reexport::StoreApi<$crate::Stream<$topic>> => $field $(. $part)* . streams . store,
            $crate::FanoutApi<$topic> => $field $(. $part)* . fanout,
            $($($rest)*)?
        );
    };
    (impl<$($param:ident $(: $bound:path)?),* $(,)?> $silo:ty { $($routes:tt)* }) => {
        $crate::routes!(@each [$($param $(: $bound)?),*] $silo; $($routes)*);
    };
    ($silo:ty { $($routes:tt)* }) => {
        $crate::routes!(@each [] $silo; $($routes)*);
    };
}

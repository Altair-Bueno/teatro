//! Declare a silo, say what it serves, and call its grains.
//!
//! You have a grain and want to run it. A silo is a struct of your own that
//! has one field for each kind of grain it hosts. You implement [`Silo`] for
//! it, list its fields in [`routes!`](crate::routes), fill them with the
//! functions of [`host`](crate::host), start it with a
//! [`Boot`](crate::lifecycle::Boot), and call its grains with a [`Client`].
//! The [crate page](crate) shows all of it in one program.
//!
//! # Declaring a silo
//!
//! This silo hosts lamps and their store. Its spawner starts the lamps when
//! they are first called:
//!
//! ```
//! # use teatro::LocalDispatch;
//! # use teatro::grain::{Grain, Virtual};
//! # use teatro::messaging::NoReply;
//! # use teatro::placement::Anywhere;
//! use teatro::system::spawn::SpawnApi;
//! use teatro_silo::Standalone;
//! use teatro_silo::binding::LocalTask;
//! use teatro_silo::host::{Host, Stored};
//! use teatro_silo::silo::{Silo, SiloConfig};
//! use teatro_tokio::TokioLocal;
//! #
//! # #[teatro::interface(name = "doc.lamp", version = 1, key = u8, placement = Anywhere)]
//! # pub trait LampApi {}
//! # #[derive(Clone, Default, LocalDispatch)]
//! # pub struct Lamp;
//! # impl Grain for Lamp { type Interface = LampApi; type Error = NoReply; }
//! # impl Virtual for Lamp {}
//!
//! struct Node {
//!     binding: TokioLocal,
//!     config: SiloConfig,
//!     spawner: Host<SpawnApi<LocalTask>, Self>,
//!     lamps: Stored<Lamp, Self>,
//! }
//!
//! impl Silo for Node {
//!     type Binding = TokioLocal;
//!     type Flavor = teatro_silo::binding::Local;
//!     type Cluster = Standalone;
//!
//!     fn binding(&self) -> &TokioLocal {
//!         &self.binding
//!     }
//!
//!     fn config(&self) -> &SiloConfig {
//!         &self.config
//!     }
//! }
//!
//! teatro_silo::routes!(Node {
//!     SpawnApi<LocalTask> => spawner,
//!     stored LampApi = Lamp => lamps,
//! });
//! ```
//!
//! A silo whose grains move between threads also names each of them in
//! [`tasks!`](crate::tasks), which makes their tasks.
//!
//! [`silo!`](crate::silo!) writes all of this, and the start, from a list of the
//! grains. It is the shorter way to a silo, alone or [in a
//! cluster](crate::silo!#a-cluster):
//!
//! ```ignore
//! teatro_silo::silo! {
//!     struct Node on TokioLocal {
//!         lamps: stored LampApi => Lamp in MemoryStores,
//!     }
//! }
//! ```
//!
//! A grain can send to an interface, or use a capability, only on a silo that
//! has a [`Route`] for it. If one is missing, the silo cannot host the grain:
//! the program does not compile. [`Cx`] is what the silo gives each turn to
//! send with.
//!
//! teatro takes a silo as `&'static`: leak a `Box`, or use a `static` cell
//! where there is no heap. It keeps its memory also once it was
//! [stopped](crate::lifecycle#stopping-a-silo).
//!
//! # Calling grains from outside
//!
//! Code that is no grain, such as `main` or a web server, uses a [`Client`].
//! It reaches a grain by reference, with `client.grain`, and the method of a
//! message waits for the answer: see [`messaging`](teatro::messaging). On a
//! shared silo the future of such a call is `Send`, so a web server on several
//! threads can await it in its handlers. Code generic over the silo needs the
//! client's own `request`, `request_into` or `request_blocking` for that: see
//! below the example.
//!
//! ```
//! # use teatro::LocalDispatch;
//! # use teatro::grain::{Grain, LocalHandle, LocalQuery, Virtual};
//! # use teatro::messaging::NoReply;
//! # use teatro::placement::Anywhere;
//! # use teatro::system::spawn::SpawnApi;
//! # use teatro_silo::Standalone;
//! # use teatro_silo::binding::LocalTask;
//! # use teatro_silo::host::{Host, Stored};
//! # use teatro_silo::silo::{Silo, SiloConfig};
//! # use teatro_tokio::TokioLocal;
//! use teatro::messaging::CallError;
//! use teatro_silo::silo::Client;
//! #
//! # #[teatro::interface(name = "doc.lamp", version = 1, key = u8, placement = Anywhere)]
//! # pub trait LampApi {
//! #     fn switch(on: bool);
//! #     #[query]
//! #     fn lit() -> bool;
//! # }
//! # #[derive(Clone, Default, LocalDispatch)]
//! # pub struct Lamp(bool);
//! # impl Grain for Lamp { type Interface = LampApi; type Error = NoReply; }
//! # impl Virtual for Lamp {}
//! # impl<C> LocalHandle<Switch, C> for Lamp {
//! #     async fn handle(&mut self, Switch { on }: Switch, _: &mut C) -> Result<(), NoReply> {
//! #         self.0 = on;
//! #         Ok(())
//! #     }
//! # }
//! # impl<C> LocalQuery<Lit, C> for Lamp {
//! #     async fn query(&self, _: Lit, _: &mut C) -> Result<bool, NoReply> {
//! #         Ok(self.0)
//! #     }
//! # }
//! # struct Node {
//! #     binding: TokioLocal,
//! #     config: SiloConfig,
//! #     spawner: Host<SpawnApi<LocalTask>, Self>,
//! #     lamps: Stored<Lamp, Self>,
//! # }
//! # impl Silo for Node {
//! #     type Binding = TokioLocal;
//! #     type Flavor = teatro_silo::binding::Local;
//! #     type Cluster = Standalone;
//! #     fn binding(&self) -> &TokioLocal { &self.binding }
//! #     fn config(&self) -> &SiloConfig { &self.config }
//! # }
//! # teatro_silo::routes!(Node {
//! #     SpawnApi<LocalTask> => spawner,
//! #     stored LampApi = Lamp => lamps,
//! # });
//!
//! async fn is_lit(node: &'static Node, key: u8) -> Result<bool, CallError> {
//!     Client::new(node).grain::<LampApi>(key).lit().await
//! }
//! ```
//!
//! The client also has methods of its own, which take a
//! [`GrainId`](teatro::grain::GrainId) and a message. `Client::post_local`
//! sends one way, and `Client::request_local` sends a request and gives back an
//! [`Awaiting`], whose `reply` waits for the answer. `Client::post` and
//! `Client::request` do the same with futures that may move between threads.
//! `Client::request_into` sends a request whose outcome goes to a grain, and
//! `Client::request_blocking` runs work in the pool for blocking work, both
//! also from code generic over the silo.
//! The `deliver_*` methods are for grains on this silo only, and go past the
//! grain's persistent channel. What the errors mean is on the page of
//! [`messaging`](teatro::messaging#what-a-failure-means).
//!
//! # Grains with several interfaces
//!
//! A grain that derives [`Interfaces`](teatro::Interfaces) is routed `as` its
//! type. The silo can then decode every message the grain may have stored for
//! itself, such as a reminder's:
//!
//! ```
//! # use teatro::LocalDispatch;
//! # use teatro::grain::{Grain, LocalHandle, Virtual};
//! # use teatro::messaging::NoReply;
//! # use teatro::placement::Anywhere;
//! # use teatro::system::spawn::SpawnApi;
//! # use teatro_silo::Standalone;
//! # use teatro_silo::binding::LocalTask;
//! # use teatro_silo::silo::{Silo, SiloConfig};
//! # use teatro_tokio::TokioLocal;
//! use teatro_silo::host::{Host, Stored, StoredConfig};
//! use teatro_silo::lifecycle::Boot;
//! use teatro_silo::local;
//! use teatro_silo::store::MemoryStores;
//! #
//! # #[teatro::interface(name = "doc.lamp", version = 1, key = u8, placement = Anywhere)]
//! # trait LampApi {}
//!
//! #[teatro::interface(private)]
//! trait LampReminders {
//!     #[message(name = "doc.lamp.dim")]
//!     fn dim();
//! }
//!
//! #[derive(Clone, Default, LocalDispatch, teatro::Interfaces)]
//! #[interfaces(LampReminders)]
//! struct Lamp;
//! #
//! # impl Grain for Lamp { type Interface = LampApi; type Error = NoReply; }
//! # impl Virtual for Lamp {}
//! # impl<C> LocalHandle<Dim, C> for Lamp {
//! #     async fn handle(&mut self, _: Dim, _: &mut C) -> Result<(), NoReply> {
//! #         Ok(())
//! #     }
//! # }
//!
//! struct Node {
//!     spawner: Host<SpawnApi<LocalTask>, Self>,
//!     lamps: Stored<Lamp, Self>,
//! #     binding: TokioLocal,
//! #     config: SiloConfig,
//! }
//! #
//! # impl Silo for Node {
//! #     type Binding = TokioLocal;
//! #     type Flavor = teatro_silo::binding::Local;
//! #     type Cluster = Standalone;
//! #     fn binding(&self) -> &TokioLocal { &self.binding }
//! #     fn config(&self) -> &SiloConfig { &self.config }
//! # }
//!
//! teatro_silo::routes!(Node {
//!     SpawnApi<LocalTask> => spawner,
//!     stored LampApi as Lamp => lamps,
//! });
//!
//! fn lamps(boot: &mut Boot<Node>) -> Stored<Lamp, Node> {
//!     local::host_stored(boot, StoredConfig::default(), MemoryStores)
//! }
//! ```
//!
//! A [`Stored`](crate::host::Stored) field is written the same for every
//! grain. A [`Host`] field names what its mailboxes carry,
//! `Host<LampApi, Self, Mail<LampApi, Self>>`, and its route is
//! `LampApi => lamps as Lamp`. Without `as Lamp`, the silo cannot host the
//! grain:
//!
//! ```compile_fail,E0271
//! # use teatro::LocalDispatch;
//! # use teatro::grain::{Grain, LocalHandle, Virtual};
//! # use teatro::messaging::NoReply;
//! # use teatro::placement::Anywhere;
//! # use teatro::system::spawn::SpawnApi;
//! # use teatro::system::store::StoreApi;
//! # use teatro_silo::Standalone;
//! # use teatro_silo::binding::LocalTask;
//! # use teatro_silo::host::{Host, HostConfig};
//! # use teatro_silo::lifecycle::Boot;
//! # use teatro_silo::local;
//! # use teatro_silo::silo::{Silo, SiloConfig};
//! # use teatro_tokio::TokioLocal;
//! #
//! # #[teatro::interface(name = "doc.lamp", version = 1, key = u8, placement = Anywhere)]
//! # trait LampApi {}
//! # #[teatro::interface(private)]
//! # trait LampReminders {
//! #     #[message(name = "doc.lamp.dim")]
//! #     fn dim();
//! # }
//! # #[derive(Default, LocalDispatch, teatro::Interfaces)]
//! # #[interfaces(LampReminders)]
//! # struct Lamp;
//! # impl Grain for Lamp { type Interface = LampApi; type Error = NoReply; }
//! # impl Virtual for Lamp {}
//! # impl<C> LocalHandle<Dim, C> for Lamp {
//! #     async fn handle(&mut self, _: Dim, _: &mut C) -> Result<(), NoReply> {
//! #         Ok(())
//! #     }
//! # }
//! # struct Node {
//! #     binding: TokioLocal,
//! #     config: SiloConfig,
//! #     spawner: Host<SpawnApi<LocalTask>, Self>,
//! #     lamps: Host<LampApi, Self>,
//! #     lamp_store: Host<StoreApi<Lamp>, Self>,
//! # }
//! # impl Silo for Node {
//! #     type Binding = TokioLocal;
//! #     type Flavor = teatro_silo::binding::Local;
//! #     type Cluster = Standalone;
//! #     fn binding(&self) -> &TokioLocal { &self.binding }
//! #     fn config(&self) -> &SiloConfig { &self.config }
//! # }
//! teatro_silo::routes!(Node {
//!     SpawnApi<LocalTask> => spawner,
//!     LampApi => lamps,
//!     StoreApi<Lamp> => lamp_store,
//! });
//!
//! fn lamps(boot: &mut Boot<Node>) {
//!     let _ = local::host_virtual::<Lamp, Node>(boot, HostConfig::default());
//! }
//! ```
//!
//! A silo that only reaches such grains on other silos, with
//! [`host_remote`](crate::shared::host_remote), can route the interface alone
//! and need not know the grain's type. The messages of an attempt
//! ([`Client::attempt_local`]) travel on as they were stored, and the silo that
//! holds the grain decodes them. `as Lamp` changes one thing there. While the
//! directory says that only draining silos host the grain, an attempt of
//! private messages alone waits for the next host, for the response timeout at
//! most. Without `as Lamp` it resolves to `None` at once. Reminders need
//! nothing of it: only a silo that hosts a grain keeps and fires its reminders,
//! and one that only reaches it hands starts and stops on.
//!
//! # Turns
//!
//! The rules of every runtime are in [`teatro::runtime`]. This is how a silo
//! follows them:
//!
//! - A virtual grain is loaded from its store when first addressed. It starts
//!   from [`Default`] only when the store answers that it was never stored.
//!   When the load gets no reply, all that is queued for the grain is answered
//!   [`Refused`].
//! - Queries run side by side. Another request runs alone, and the grain is
//!   saved after it, whatever its outcome. The reply leaves only once the save
//!   succeeded.
//! - A turn that succeeds may
//!   [choose](teatro::persistence#choosing-what-a-turn-stores) to skip its
//!   save: it replies at once and keeps the entity tag. Or it may defer it: it
//!   replies at once and is saved later, within the bounds of its
//!   [`HostConfig`](crate::host::HostConfig), by the next turn that saves, or
//!   before the activation ends. A long run of overlapping queries delays a
//!   save that is due until it ends.
//! - A save that fails or conflicts ends the activation, so the next request
//!   loads the stored value again.
//! - An expired request is answered [`Refused`] without running.
//! - A call given up before any turn of it started comes back as
//!   [`Undelivered`], or resolves to [`Refused`]. Once a turn of it started, or
//!   may have, it resolves to [`NoReply`].
//! - Waiting for a reply ends with [`NoReply`] once
//!   [`response_timeout`](SiloConfig::response_timeout) passed since the call
//!   was made.
//!
//! # Delivery
//!
//! A message waits while the grain's mailbox is full, until the response
//! timeout or the message's time to live. A call gets that timeout once, for
//! this wait and its reply together. A message is handed back [`Undelivered`]
//! when, for example:
//!
//! - no grain serves it here,
//! - its placement forbids it,
//! - no activation could be started for it,
//! - its mailbox stayed full,
//! - each activation it was offered to had ended before it arrived, as often as
//!   [`resolve_attempts`](SiloConfig::resolve_attempts) allows or until its
//!   deadline,
//! - the silo holding the grain stayed unreachable, fenced or draining until
//!   the time ran out, or
//! - a link never confirmed taking it, and it may then still arrive, which
//!   [`Undelivered::error`](teatro::messaging::Undelivered::error) tells.
//!
//! That method also tells a mailbox that stayed full from the other reasons,
//! as [`Refusal::Full`](teatro::Refusal::Full), and so does the
//! [`Loss`](crate::Loss) of what was given up later, as
//! [`Loss::Full`](crate::Loss::Full). Either names what kept the message back
//! last: a grain that was full and is then fenced did not refuse it for want of
//! room.
//!
//! A message to a virtual grain first asks for the grain's activation and then
//! waits for room in its mailbox, so a busy activation slows only its own
//! senders. An idle activation closes its mailbox, handles what was queued and
//! ends. A sender that finds the mailbox closed asks again, and the new
//! activation waits for the old one to end before it loads the grain.
//!
//! Messages, replies and virtual grains must be `Send`, on one thread too.
//!
//! # Hearing of lost messages
//!
//! Sending gives back an error when the message cannot be handed on, and a
//! call that fails resolves to one. What the silo gives up later goes to
//! [`Silo::undelivered`], which does nothing by default. Every silo calls it,
//! one without a network too. It hears of:
//!
//! - a frame its network drops: it was forwarded too often, no grain here
//!   serves or could take it, it could not be decoded, or no link would carry
//!   it on,
//! - a frame that a link took but could not carry, which the link reports with
//!   [`Client::undelivered`],
//! - a message the silo itself gives up, such as a topic item offered as often
//!   as [`delivery_attempts`](SiloConfig::delivery_attempts) allows, or a
//!   reminder that its reminder grain gives up,
//! - what a grain that passes messages on to something outside the cluster
//!   could not pass on, which it tells with
//!   [`given_up`](crate::topic::given_up).
//!
//! It does not hear of a single firing of a reminder that was lost, nor of a
//! lost [acknowledgement](teatro::system::Wanted::Acknowledgement) of one. A
//! one-shot reminder fires again until it is given up, which the silo of its
//! reminder grain tells once. A periodic one goes on with its next firing. Two
//! losses of a firing are told all the same: a frame that could not be
//! decoded, and one that a link reports.
//!
//! When you implement it:
//!
//! - Do not block. It runs in the task or turn that gave the message up, so
//!   hand any work to a grain or a task.
//! - Do not panic: that ends the process, as [a grain's panic
//!   does](crate::lifecycle#when-a-grain-panics).
//! - Expect bursts. A whole queue may be given up at once, with no other task
//!   running in between, as when a grain cannot be loaded. If you pass the
//!   messages on through a bounded channel, give it room for the burst or count
//!   what it refuses. On embassy, unbounded channels are bounded too.
//!
//! The outcome of a [`call_into`](teatro::messaging::LocalCallInto) answered on this
//! silo waits until the binding has room for a task to carry it. It is given up
//! for want of room only when neither a pinned grain here nor the ingress of a
//! silo in a cluster takes it either, and only on a binding that bounds its
//! unbounded channels, such as embassy's, or on a silo without a network and
//! without a [spawner](teatro::system::spawn::SpawnApi). An outcome on its way
//! to or from a grain on another silo may also be given up while neither the
//! binding nor the spawner's mailbox has room.
//!
//! What a silo that stops may lose, and who is told, is on the page of
//! [`lifecycle`](crate::lifecycle#what-is-promised).
//!
//! [`Refused`]: teatro::messaging::CallError::Refused
//! [`NoReply`]: teatro::messaging::CallError::NoReply
//! [`Undelivered`]: teatro::messaging::Undelivered

use teatro::GrainInterface;
use teatro::runtime::Mailboxes;
#[cfg(feature = "tracing")]
use teatro::system::TraceContext;

use crate::binding::Binding;
use crate::binding::Flavor;
use crate::channel::Through;
use crate::cluster::Cluster;
use crate::cluster::CodecOf;
use crate::cluster::GrainLinks;
use crate::cluster::Network;
use crate::cluster::PeerOf;
use crate::cluster::Undeliverable;
pub use crate::config::SiloConfig;
pub use crate::context::Answering;
pub use crate::context::Awaiting;
pub use crate::context::Client;
pub use crate::context::Cx;
pub use crate::context::Declined;
pub use crate::context::Pending;
pub use crate::context::Responder;
use crate::host::Host;
pub use crate::host::answer::Replying;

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
    /// Whether its tasks stay on their thread, [`Local`](crate::binding::Local),
    /// or may move between threads, [`Shared`](crate::binding::Shared).
    ///
    /// Name the one whose tasks its [spawner](teatro::system::spawn::SpawnApi)
    /// takes: `Local` with a route for `SpawnApi<LocalTask>`, `Shared` with one
    /// for `SpawnApi<SendTask>`. If they do not match, its contexts and clients
    /// do not implement [`LocalCallInto`](teatro::messaging::LocalCallInto),
    /// and it cannot join a cluster or host topics with subscribers or
    /// reminders: the compiler asks for the other flavour, or for a route to
    /// the other spawner. A silo without a spawner names the flavour of its
    /// grains.
    type Flavor: Flavor;
    /// What its frames carry across links: [`Standalone`](crate::Standalone)
    /// for a silo without peers, with a codec if it has a
    /// [persistent channel](crate::channel).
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

    /// What encodes the messages that the silo keeps in its
    /// [persistent channel](crate::channel): by default the codec of its
    /// [network](Self::network).
    ///
    /// A silo without a network that has such a channel overrides this, or it
    /// does not start: [`NotStarted::NoCodec`](crate::NotStarted::NoCodec). One
    /// with a network returns that network's codec, as other silos decode what
    /// the channel keeps.
    fn codec(&self) -> Option<&CodecOf<Self>> {
        self.network().map(|network| &network.codec)
    }

    /// Hears of a message the silo gave up. By default, it does nothing.
    ///
    /// It must not block, and a panic in it ends the process. What it hears of,
    /// and what not, is under [hearing of lost
    /// messages](mod@crate::silo#hearing-of-lost-messages).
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
#[diagnostic::on_unimplemented(
    message = "the silo `{Self}` hosts no grain of `{I}`",
    label = "needs a silo that hosts `{I}`",
    note = "give the silo a field for `{I}` in `silo!`, or a line in `routes!`"
)]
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

    /// The host of the link that finds grains of `I` by their names, by default
    /// none: they are then found through the directory. See
    /// [`cluster`](crate::cluster#finding-grains-by-name). The answer is the
    /// same for as long as the silo runs.
    fn grain_link(&self) -> Option<&GrainLinks<Self>> {
        None
    }
}

/// Implements [`Route`] for each interface a silo serves, one line per field.
///
/// The [`silo`](mod@crate::silo) page shows it in use. A line is one of:
///
/// | Line                                    | The field holds                                    |
/// | --------------------------------------- | -------------------------------------------------- |
/// | `Api => field`                          | the [`Host`] of `Api`                              |
/// | `Api => field as Grain`                 | the same, for a grain deriving `Interfaces`        |
/// | `stored Api = Grain => field`           | the [`Stored`](crate::Stored) of `Grain`           |
/// | `stored Api as Grain => field`          | the same, for a grain deriving `Interfaces`        |
/// | `topic T => field`                      | the [`TopicHosts`](crate::TopicHosts) of `T`       |
/// | `sourced T => field`                    | the [`SourcedHosts`](crate::topic::SourcedHosts) of `T` |
/// | `SetReminderApi<Api, _> => field`       | the [`ReminderHosts<Api, Self>`](crate::ReminderHosts) |
/// | `through ch: ` before a line of the first four forms | what that form says                   |
/// | `over link: ` before those, or before `through` | what that form says                        |
///
/// - A field may be a path, such as `lamps.grains` for one host of a bundle.
/// - `stored` also routes `StoreApi<Grain>`. `topic` routes the publisher,
///   streams, their store and the fanout, and `sourced` only the publisher.
/// - `through` sends the interface's one-way messages through the [persistent
///   channel](crate::local::channel) whose `Host<ChannelApi<Self>, Self>` the
///   field `ch` holds: they are stored before the sender hears that they were
///   taken. The channel needs no route of its own.
/// - `over` makes the field `link` the interface's
///   [`Route::grain_link`](crate::silo::Route::grain_link).
/// - `SetReminderApi<Api, _>` routes `SetReminderApi`, `RemindersApi`, and the
///   store, scanner and lookout of the reminders. The silo's `ClockApi` needs a
///   line of its own. These reminders hold what the silo's route of `Api`
///   carries. With `SetReminderApi<Api>` they hold the requests of `Api`, and
///   with `SetReminderApi<Api, Mail>` they hold `Mail`. For a grain routed `as
///   Grain`, the field of `SetReminderApi<Api>` is a `ReminderHosts<Api, Self,
///   <Api as GrainInterface>::Request>`.
/// - The macro knows `SetReminderApi` by that name only. Under another name,
///   route each part by its path, such as `device_reminders.front`.
/// - `stored`, `topic`, `sourced`, `through` and `over` are read as such only
///   where a line would otherwise have two types side by side.
///
/// For a silo with generics, write `impl<B: Binding> Kit<B> { .. }` in place of
/// `Node { .. }`.
#[macro_export]
macro_rules! routes {
    (@each [$($generics:tt)*] $silo:ty; [] [] $(,)?) => {};
    (@each [$($generics:tt)*] $silo:ty; [] [] SetReminderApi<$target:ty, _> => $field:ident $(. $part:ident)* $(, $($rest:tt)*)?) => {
        $crate::routes!(
            @each [$($generics)*] $silo; [] []
            $crate::reexport::SetReminderApi<$target, <$silo as $crate::Route<$target>>::Mail> => $field $(. $part)* . front,
            $crate::RemindersApi<$target, <$silo as $crate::Route<$target>>::Mail> => $field $(. $part)* . reminders . grains,
            $crate::reexport::StoreApi<$crate::Reminders<$target, <$silo as $crate::Route<$target>>::Mail>> => $field $(. $part)* . reminders . store,
            $crate::reexport::ScanApi<$crate::Reminders<$target, <$silo as $crate::Route<$target>>::Mail>> => $field $(. $part)* . scanner,
            $crate::LookoutApi<$target, <$silo as $crate::Route<$target>>::Mail> => $field $(. $part)* . lookout,
            $($($rest)*)?
        );
    };
    (@each [$($generics:tt)*] $silo:ty; [] [] SetReminderApi<$target:ty $(, $mail:ty)?> => $field:ident $(. $part:ident)* $(, $($rest:tt)*)?) => {
        $crate::routes!(
            @each [$($generics)*] $silo; [] []
            $crate::reexport::SetReminderApi<$target $(, $mail)?> => $field $(. $part)* . front,
            $crate::RemindersApi<$target $(, $mail)?> => $field $(. $part)* . reminders . grains,
            $crate::reexport::StoreApi<$crate::Reminders<$target $(, $mail)?>> => $field $(. $part)* . reminders . store,
            $crate::reexport::ScanApi<$crate::Reminders<$target $(, $mail)?>> => $field $(. $part)* . scanner,
            $crate::LookoutApi<$target $(, $mail)?> => $field $(. $part)* . lookout,
            $($($rest)*)?
        );
    };
    (@each [$($generics:tt)*] $silo:ty; [] [] over $link:ident $(. $at:ident)*: $($rest:tt)*) => {
        $crate::routes!(@each [$($generics)*] $silo; [$link $(. $at)*] [] $($rest)*);
    };
    (@each [$($generics:tt)*] $silo:ty; [$($link:tt)*] [] through $channel:ident $(. $of:ident)*: $($rest:tt)*) => {
        $crate::routes!(@each [$($generics)*] $silo; [$($link)*] [$channel $(. $of)*] $($rest)*);
    };
    (@each [$($generics:tt)*] $silo:ty; [$($link:tt)*] [$($channel:tt)*] $interface:ty => $field:ident $(. $part:ident)* as $grain:ty $(, $($rest:tt)*)?) => {
        $crate::routes!(@route [$($generics)*] $silo; [$($link)*] [$($channel)*] $interface => $field $(. $part)* as $grain);
        $crate::routes!(@each [$($generics)*] $silo; [] [] $($($rest)*)?);
    };
    (@each [$($generics:tt)*] $silo:ty; [$($link:tt)*] [$($channel:tt)*] $interface:ty => $field:ident $(. $part:ident)* $(, $($rest:tt)*)?) => {
        $crate::routes!(@route [$($generics)*] $silo; [$($link)*] [$($channel)*] $interface => $field $(. $part)*);
        $crate::routes!(@each [$($generics)*] $silo; [] [] $($($rest)*)?);
    };
    (@route [$($generics:tt)*] $silo:ty; [$($link:ident $(. $at:ident)*)?] [$($channel:ident $(. $of:ident)*)?] $interface:ty => $field:ident $(. $part:ident)* as $grain:ty) => {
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
                fn grain_link(&self) -> ::core::option::Option<&$crate::cluster::GrainLinks<Self>> {
                    ::core::option::Option::Some($crate::cluster::over::<$interface, _>(&self.$link $(. $at)*))
                }
            )?
            $(
                fn channel(&self) -> ::core::option::Option<$crate::Through<'_, $interface, Self>> {
                    ::core::option::Option::Some(self.$channel $(. $of)*.through())
                }
            )?
        }
    };
    (@route [$($generics:tt)*] $silo:ty; [$($link:ident $(. $at:ident)*)?] [$($channel:ident $(. $of:ident)*)?] $interface:ty => $field:ident $(. $part:ident)*) => {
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
                fn grain_link(&self) -> ::core::option::Option<&$crate::cluster::GrainLinks<Self>> {
                    ::core::option::Option::Some($crate::cluster::over::<$interface, _>(&self.$link $(. $at)*))
                }
            )?
            $(
                fn channel(&self) -> ::core::option::Option<$crate::Through<'_, $interface, Self>> {
                    ::core::option::Option::Some(self.$channel $(. $of)*.through())
                }
            )?
        }
    };
    (@each [$($generics:tt)*] $silo:ty; [$($link:tt)*] [$($channel:tt)*] stored $interface:ty = $grain:ty => $field:ident $(. $part:ident)* $(, $($rest:tt)*)?) => {
        $crate::routes!(
            @each [$($generics)*] $silo; [$($link)*] [$($channel)*]
            $interface => $field $(. $part)* . grains,
            $crate::reexport::StoreApi<$grain> => $field $(. $part)* . store,
            $($($rest)*)?
        );
    };
    (@each [$($generics:tt)*] $silo:ty; [$($link:tt)*] [$($channel:tt)*] stored $interface:ty as $grain:ty => $field:ident $(. $part:ident)* $(, $($rest:tt)*)?) => {
        $crate::routes!(
            @each [$($generics)*] $silo; [$($link)*] [$($channel)*]
            $interface => $field $(. $part)* . grains as $grain,
            $crate::reexport::StoreApi<$grain> => $field $(. $part)* . store,
            $($($rest)*)?
        );
    };
    (@each [$($generics:tt)*] $silo:ty; [] [] topic $topic:ty => $field:ident $(. $part:ident)* $(, $($rest:tt)*)?) => {
        $crate::routes!(
            @each [$($generics)*] $silo; [] []
            $crate::reexport::TopicApi<$topic> => $field $(. $part)* . publisher,
            $crate::reexport::StreamApi<$topic> => $field $(. $part)* . streams . grains,
            $crate::reexport::StoreApi<$crate::Stream<$topic>> => $field $(. $part)* . streams . store,
            $crate::FanoutApi<$topic> => $field $(. $part)* . fanout,
            $($($rest)*)?
        );
    };
    (@each [$($generics:tt)*] $silo:ty; [] [] sourced $topic:ty => $field:ident $(. $part:ident)* $(, $($rest:tt)*)?) => {
        $crate::routes!(
            @each [$($generics)*] $silo; [] []
            $crate::reexport::TopicApi<$topic> => $field $(. $part)* . publisher,
            $($($rest)*)?
        );
    };
    (impl<$($param:ident $(: $bound:path)?),* $(,)?> $silo:ty { $($routes:tt)* }) => {
        $crate::routes!(@each [$($param $(: $bound)?),*] $silo; [] [] $($routes)*);
    };
    ($silo:ty { $($routes:tt)* }) => {
        $crate::routes!(@each [] $silo; [] [] $($routes)*);
    };
}

/// Says how a silo of several threads makes the tasks of its grains, one word
/// and one grain for each.
///
/// Write it beside [`routes!`](crate::routes) for a silo written by hand that
/// hosts grains with the functions of [`shared`](crate::shared), or with the
/// [parts](crate::part) for [`Shared`](crate::binding::Shared). It implements
/// [`MakesTask`](crate::part::MakesTask) for each grain in the list.
/// [`silo!`](crate::silo!) writes these implementations itself. A silo of one
/// thread needs none.
///
/// Leave out the grains of this crate, such as its spawner, its clock and
/// [`MemoryStore`](crate::MemoryStore): they have their implementation, and
/// a second one does not compile. For the same reason a `pinned` or `pool`
/// field of [`silo!`](crate::silo!) cannot name one of them: make it a `hosted`
/// field. Leave out too what a library hosts with
/// [`shared::pin_all_by`](crate::shared::pin_all_by).
///
/// For a silo with generics, and for the stores of the parts
/// [`Stored`](crate::part::Stored), [`Topic`](crate::part::Topic),
/// [`Sourced`](crate::part::Sourced) and [`Reminders`](crate::part::Reminders),
/// write the implementation by hand. A
/// silo generic over a store cannot do so for `PinnedJob<P::Grain, Self>`, as
/// that might be a grain of this crate: it names the grain, as in
/// `P: Stores<Lamp, Grain = LampStore>`, or hosts the store with
/// [`part::Stored`](crate::part::Stored).
///
/// The word is `virtual`, `stateless`, `pinned` or `pool`, by how the grain is
/// hosted. `cluster` stands before the [`Backend`](crate::cluster::Backend)
/// that [`shared::join`](crate::shared::join) takes instead, as in
/// `cluster NatsCluster<Postcard>`, for the grains that are its links and its
/// directory.
///
/// ```
/// # use teatro::grain::{Grain, LocalHandle};
/// # use teatro::messaging::NoReply;
/// # use teatro::placement::{Anywhere, Worker};
/// # use teatro::system::SpawnApi;
/// # use teatro_silo::Standalone;
/// # use teatro_silo::binding::SendTask;
/// # use teatro_silo::host::Host;
/// # use teatro_silo::silo::{Silo, SiloConfig};
/// # use teatro_tokio::Tokio;
/// #
/// # #[teatro::interface(name = "doc.hello", version = 1, key = u8, placement = Worker)]
/// # pub trait HelloApi {
/// #     fn greet();
/// # }
/// # #[derive(Default, teatro::LocalDispatch)]
/// # pub struct Hello;
/// # impl Grain for Hello { type Interface = HelloApi; type Error = NoReply; }
/// # impl teatro::grain::Stateless for Hello {}
/// # impl<C> LocalHandle<Greet, C> for Hello {
/// #     async fn handle(&mut self, _: Greet, _: &mut C) -> Result<(), NoReply> { Ok(()) }
/// # }
/// # #[teatro::interface(name = "doc.sum", version = 1, key = u8, placement = Anywhere)]
/// # pub trait SumApi {
/// #     fn add(number: u32);
/// # }
/// # #[derive(teatro::LocalDispatch)]
/// # pub struct Sum(u32);
/// # impl Grain for Sum { type Interface = SumApi; type Error = NoReply; }
/// # impl teatro::grain::Pinned for Sum {}
/// # impl<C> LocalHandle<Add, C> for Sum {
/// #     async fn handle(&mut self, Add { number }: Add, _: &mut C) -> Result<(), NoReply> {
/// #         self.0 += number;
/// #         Ok(())
/// #     }
/// # }
/// struct Node {
///     spawner: Host<SpawnApi<SendTask>, Self>,
///     hello: Host<HelloApi, Self>,
///     sum: Host<SumApi, Self>,
/// #     binding: Tokio,
/// #     config: SiloConfig,
/// }
/// #
/// # impl Silo for Node {
/// #     type Binding = Tokio;
/// #     type Flavor = teatro_silo::binding::Shared;
/// #     type Cluster = Standalone;
/// #     fn binding(&self) -> &Tokio { &self.binding }
/// #     fn config(&self) -> &SiloConfig { &self.config }
/// # }
///
/// teatro_silo::routes!(Node {
///     SpawnApi<SendTask> => spawner,
///     HelloApi => hello,
///     SumApi => sum,
/// });
///
/// teatro_silo::tasks!(Node { stateless Hello, pinned Sum });
/// ```
#[macro_export]
macro_rules! tasks {
    (@entry virtual $silo:ty, $grain:ty) => {
        $crate::tasks!(@make $silo, $crate::part::VirtualJob<$grain, $silo>);
    };
    (@entry stateless $silo:ty, $grain:ty) => {
        $crate::tasks!(@make $silo, $crate::part::StatelessJob<$grain, $silo>);
    };
    (@entry pinned $silo:ty, $grain:ty) => {
        $crate::tasks!(@make $silo, $crate::part::PinnedJob<$grain, $silo>);
    };
    (@entry pool $silo:ty, $grain:ty) => {
        $crate::tasks!(@make $silo, $crate::part::PoolJob<$grain, $silo>);
    };
    (@entry cluster $silo:ty, $backend:ty) => {
        $crate::tasks!(@make $silo, $crate::part::LinksJob<$backend, $silo>);
        $crate::tasks!(@make $silo, $crate::part::DirectoryJob<$backend, $silo>);
    };
    (@entry $word:ident $silo:ty, $hosted:ty) => {
        ::core::compile_error!(::core::concat!(
            "`",
            ::core::stringify!($word),
            "` before `",
            ::core::stringify!($hosted),
            "` says nothing: write `virtual`, `stateless`, `pinned` or `pool` before a grain, ",
            "or `cluster` before a backend",
        ));
    };
    (@make $silo:ty, $job:ty) => {
        impl $crate::part::MakesTask<$job, $crate::binding::Shared> for $silo {
            fn task(job: $job) -> $crate::binding::SendTask {
                $crate::reexport::Box::pin(job.run())
            }
        }
    };
    ($silo:ty { $($word:ident $hosted:ty),* $(,)? }) => {
        $($crate::tasks!(@entry $word $silo, $hosted);)*
    };
}

#[cfg(test)]
mod tests {
    use core::convert::Infallible;
    use core::ptr;
    use core::time::Duration;

    use teatro::GrainInterface;
    use teatro::runtime::Also;

    use super::Route;
    use super::Silo;
    use super::SiloConfig;
    use crate::channel::ChannelApi;
    use crate::cluster::GrainLinks;
    use crate::cluster::Standalone;
    use crate::host::Host;
    use crate::host::Mail;
    use crate::host::Stored;
    use crate::still::Still;

    macro_rules! interfaces {
        ($($name:literal $api:ident $(of $grain:ident)?;)*) => {$(
            #[teatro::interface(name = $name, version = 1, key = u8, placement = teatro::Anywhere)]
            trait $api {}

            $(
                #[derive(Default, Clone, teatro::LocalDispatch, teatro::Interfaces)]
                #[interfaces]
                struct $grain;

                impl teatro::Grain for $grain {
                    type Interface = $api;
                    type Error = teatro::NoReply;
                }

                impl teatro::Virtual for $grain {}
            )?
        )*};
    }

    interfaces! {
        "test.plain" PlainApi;
        "test.named" NamedApi of Named;
        "test.kept" KeptApi of Kept;
        "test.both" BothApi of Both;
        "test.channelled" ChannelledApi;
        "test.word" WordApi;
        "test.hand" HandApi;
    }

    #[expect(non_camel_case_types, reason = "a type named as the prefix is")]
    type over = WordApi;

    struct Links {
        by_name: GrainLinks<Node>,
    }

    struct Node {
        config: SiloConfig,
        links: Links,
        outbox: Host<ChannelApi<Self>, Self>,
        plain: Host<PlainApi, Self>,
        named: Host<NamedApi, Self, Mail<NamedApi, Self>>,
        kept: Stored<Kept, Self>,
        both: Stored<Both, Self>,
        channelled: Host<ChannelledApi, Self>,
        word: Host<WordApi, Self>,
        hand: Host<HandApi, Self>,
    }

    impl Silo for Node {
        type Binding = Still;
        type Flavor = crate::binding::Local;
        type Cluster = Standalone;

        fn binding(&self) -> &Still {
            &Still(Duration::ZERO)
        }

        fn config(&self) -> &SiloConfig {
            &self.config
        }
    }

    crate::routes!(Node {
        over links.by_name: PlainApi => plain,
        over links.by_name: NamedApi => named as Named,
        over links.by_name: stored KeptApi = Kept => kept,
        over links.by_name: through outbox: stored BothApi as Both => both,
        through outbox: ChannelledApi => channelled,
        over => word,
    });

    impl Route<HandApi> for Node {
        type Mail = <HandApi as GrainInterface>::Request;
        type Implements = Also<HandApi, Infallible>;

        fn mail(request: Also<Self::Mail, Infallible>) -> Self::Mail {
            match request {
                Also::Here(request) => request,
                Also::There(never) => match never {},
            }
        }

        fn unmail(mail: Self::Mail) -> Also<Self::Mail, Infallible> {
            Also::Here(mail)
        }

        fn host(&self) -> &Host<HandApi, Self> {
            &self.hand
        }

        fn grain_link(&self) -> Option<&GrainLinks<Self>> {
            Some(&self.links.by_name)
        }
    }

    fn node() -> Node {
        Node {
            config: SiloConfig::default(),
            links: Links {
                by_name: Host::nothing(),
            },
            outbox: Host::nothing(),
            plain: Host::nothing(),
            named: Host::nothing(),
            kept: Stored {
                grains: Host::nothing(),
                store: Host::nothing(),
            },
            both: Stored {
                grains: Host::nothing(),
                store: Host::nothing(),
            },
            channelled: Host::nothing(),
            word: Host::nothing(),
            hand: Host::nothing(),
        }
    }

    /// Whether `node` routes `I` over its grain link, and through its channel.
    fn routed<I: GrainInterface>(node: &Node) -> (bool, bool)
    where
        Node: Route<I>,
    {
        let link = Route::<I>::grain_link(node);
        assert!(link.is_none_or(|link| ptr::eq(link, &raw const node.links.by_name)));
        (link.is_some(), Route::<I>::channel(node).is_some())
    }

    #[test]
    fn a_route_over_a_grain_link_answers_its_host() {
        let node = node();
        assert_eq!(routed::<PlainApi>(&node), (true, false));
        assert_eq!(routed::<NamedApi>(&node), (true, false));
        assert_eq!(routed::<KeptApi>(&node), (true, false));
        assert_eq!(routed::<HandApi>(&node), (true, false));
    }

    #[test]
    fn a_route_can_have_a_grain_link_and_a_channel() {
        assert_eq!(routed::<BothApi>(&node()), (true, true));
    }

    #[test]
    fn other_routes_have_no_grain_link() {
        let node = node();
        assert_eq!(routed::<ChannelledApi>(&node), (false, true));
        assert_eq!(routed::<WordApi>(&node), (false, false));
        assert_eq!(
            routed::<teatro::system::StoreApi<Kept>>(&node),
            (false, false)
        );
    }

    /// A silo in a cluster names its codec once, for its network.
    #[test]
    fn a_silo_keeps_messages_in_the_codec_of_its_network() {
        let silo = crate::activator::model::node();
        assert!(silo.codec().is_some());
        assert_eq!(silo.codec(), silo.network().map(|network| &network.codec));
    }
}

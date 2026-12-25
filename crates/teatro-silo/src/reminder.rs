//! Hosting reminders: what a silo adds so that its grains can set them.
//!
//! How a grain starts and stops reminders, how often they fire and what its
//! backends must do is on [`teatro::system::reminder`]. This page is about the
//! silo.
//!
//! # Host reminders
//!
//! In [`silo!`](crate::silo!), they take a field for the clock and one for each
//! interface with reminders, filled with a [`part::Clock`](crate::part::Clock)
//! and a [`part::Reminders`](crate::part::Reminders):
//!
//! ```ignore
//! clock: clock,
//! alarms: reminders LampApi in MemoryStores,
//! ```
//!
//! They stand for what follows, which you write for a silo of your own.
//!
//! A silo hosts its [clock](crate::clock), or [one of your
//! own](crate::clock#a-clock-of-your-own) that its drains ask through
//! [`drain_clock`](crate::local::drain_clock), and for each grain interface
//! with reminders the hosts that [`local::host_reminders`](crate::local::host_reminders)
//! or [`shared::host_reminders`](crate::shared::host_reminders) returns.
//! [`routes!`](crate::routes) takes one line for each.
//!
//! ```
//! use core::time::Duration;
//!
//! use teatro::grain::{Grain, LocalHandle, Virtual};
//! use teatro::interface;
//! use teatro::messaging::NoReply;
//! use teatro::placement::Anywhere;
//! use teatro::system::reminder::{LocalSetReminder, ReminderName, Schedule, SetReminderApi};
//! use teatro::system::spawn::SpawnApi;
//! use teatro::{Interfaces, LocalDispatch};
//! use teatro_silo::lifecycle::Boot;
//! use teatro_silo::silo::Client;
//! use teatro_silo::clock::ClockApi;
//! use teatro_silo::clock::ClockConfig;
//! use teatro_silo::lifecycle::DrainConfig;
//! use teatro_silo::host::Host;
//! use teatro_silo::host::HostConfig;
//! use teatro_silo::binding::Local;
//! use teatro_silo::binding::LocalTask;
//! use teatro_silo::store::MemoryStores;
//! use teatro_silo::reminder::ReminderHosts;
//! use teatro_silo::reminder::RemindersConfig;
//! use teatro_silo::silo::Silo;
//! use teatro_silo::silo::SiloConfig;
//! use teatro_silo::cluster::Standalone;
//! use teatro_silo::host::Stored;
//! use teatro_silo::host::StoredConfig;
//! use teatro_silo::local;
//! use teatro_tokio::TokioLocal;
//!
//! #[interface(
//!     name = "doc.pot",
//!     version = 1,
//!     key = u8,
//!     placement = Anywhere,
//!     derive(Debug, Clone),
//!     mailbox(derive(Debug, Clone)),
//! )]
//! pub trait PotApi {
//!     fn plant();
//!     fn water();
//! }
//!
//! #[derive(Clone, Default, LocalDispatch, Interfaces)]
//! #[interfaces]
//! pub struct Pot {
//!     watered: u32,
//! }
//!
//! impl Grain for Pot {
//!     type Interface = PotApi;
//!     type Error = NoReply;
//! }
//!
//! impl Virtual for Pot {}
//!
//! impl<C: LocalSetReminder<Self>> LocalHandle<Plant, C> for Pot {
//!     async fn handle(&mut self, _: Plant, cx: &mut C) -> Result<(), NoReply> {
//!         let hourly = Schedule::every(Duration::from_hours(1));
//!         cx.remind(ReminderName::new("watering"), hourly, Water).await?;
//!         Ok(())
//!     }
//! }
//!
//! impl<C> LocalHandle<Water, C> for Pot {
//!     async fn handle(&mut self, _: Water, _: &mut C) -> Result<(), NoReply> {
//!         self.watered += 1;
//!         Ok(())
//!     }
//! }
//!
//! struct Node {
//!     binding: TokioLocal,
//!     config: SiloConfig,
//!     spawner: Host<SpawnApi<LocalTask>, Self>,
//!     clock: Host<ClockApi<Local>, Self>,
//!     reminders: ReminderHosts<PotApi, Self>,
//!     pots: Stored<Pot, Self, <Pot as Interfaces>::Mailbox>,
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
//!     ClockApi<Local> => clock,
//!     SetReminderApi<PotApi, _> => reminders,
//!     stored PotApi as Pot => pots,
//! });
//!
//! fn main() -> Result<(), Box<dyn core::error::Error>> {
//!     tokio::runtime::Builder::new_current_thread()
//!         .enable_time()
//!         .build()?
//!         .block_on(run())
//! }
//!
//! async fn run() -> Result<(), Box<dyn core::error::Error>> {
//!     let binding = TokioLocal::current()?;
//!     let mut boot = Boot::new();
//!     let node: &'static Node = Box::leak(Box::new(Node {
//!         spawner: local::spawner(&mut boot, HostConfig::default()),
//!         clock: local::clock(&mut boot, ClockConfig::default()),
//!         reminders: local::host_reminders(&mut boot, RemindersConfig::default(), MemoryStores),
//!         pots: local::host_stored(&mut boot, StoredConfig::default(), MemoryStores),
//!         config: SiloConfig::default(),
//!         binding: binding.clone(),
//!     }));
//!     binding
//!         .run_until(async {
//!             let running = boot.start(node)?;
//!             Client::new(node).grain::<PotApi>(1_u8).plant().await?;
//!             // The reminder ends with the only silo, whose store it is in.
//!             assert_eq!(running.drain(DrainConfig::default()).await.unwoken, 1);
//!             Ok(())
//!         })
//!         .await
//! }
//! ```
//!
//! `SetReminderApi<PotApi, _>` delivers whatever the silo's route of `PotApi`
//! carries. Without the `_` only the requests of `PotApi` itself are delivered.
//! A silo that never starts reminders can hold
//! [`ReminderHosts::nothing`](crate::reminder::ReminderHosts::nothing).
//!
//! # Choose a store
//!
//! The store given to `host_reminders` has no default, because it decides what
//! survives. See [`Stores::outlives_silo`](crate::store::Stores::outlives_silo).
//!
//! A store that **ends with the silo**, such as
//! [`MemoryStores`](crate::store::MemoryStores), is enough for a single silo. Its
//! deadlines are on the binding's monotonic clock. In a cluster each silo then
//! has its own tables, and a reminder grain
//! [starts empty](crate::store#what-moves-with-a-grain) on the next one. A stop
//! taken there misses the reminder, which still fires from the first silo, and
//! a start there makes it fire from both.
//!
//! A cluster that needs every stop to win passes a store that **all silos
//! share**, such as the `NatsStore` of `teatro-nats`. Such a store:
//!
//! - Holds deadlines as time since the Unix epoch
//!   ([`Binding::since_epoch`](crate::binding::Binding::since_epoch)), so wall
//!   clocks matter. A silo ahead fires early by that much. If it is ahead by a
//!   message's TTL or more, it gives up a one-shot that is not due yet. A silo
//!   behind may deliver an expired message, late by as much as it is behind.
//! - Needs a binding that tells that time. Without it every start gets no reply
//!   and is traced as an error. Stops are still taken, and nothing of a loaded
//!   table fires.
//! - Holds bytes. A silo with a network keeps each request encoded; a start
//!   whose request it cannot encode gets no reply. A silo without a network
//!   keeps it as it is, which a store that encodes grains, such as that of
//!   `teatro-turso`, refuses to save: such a silo cannot keep reminders there.
//!
//! # Delivery
//!
//! Firings are **at least once**, and firings of different reminders keep no
//! order. A firing is a one-way message whose outcome comes back to the
//! reminder grain. [`FiringConfig`] sets how it is repeated.
//! The reminder grain never waits for the target grain or for room in its
//! mailbox.
//!
//! - A one-shot stays in the table until a turn of its grain handled it. A
//!   firing that could not leave is sent again after `retry_every`. One that
//!   certainly did not run, or whose turn failed, is sent again too, after a
//!   wait that doubles up to `retry_max`. One whose outcome did not come within
//!   `ack_wait`, as when nobody can tell whether it arrived, counts as lost
//!   then and is sent again, although it may still run. It is given up after
//!   `attempts`, if limited, or once the message expired. While a firing is on
//!   its way its outcome decides: the reminder is given up only if that is a
//!   failure or `ack_wait` passed. The silo then hears it through
//!   [`Silo::undelivered`](crate::silo::Silo::undelivered), as
//!   [`Refused`](crate::Loss::Refused) if no firing can have run, else as
//!   [`Lost`](crate::Loss::Lost). It is reported before the table is saved
//!   without it, so after a failed save or a crash it is reported again.
//! - A periodic reminder moves to its next deadline as it fires, and sends
//!   nothing while a firing is on its way. A firing that could not leave is
//!   sent again after `retry_every`, until the next period is due. One that was
//!   lost or failed is not repeated. One whose fate nobody knows holds later
//!   firings back for `ack_wait`. [`Pacing`] spaces the deliveries.
//! - A grain on the same silo whose mailbox is full whenever the reminder grain
//!   looks may wait long. Its firing is not dropped unless `attempts` or the
//!   message's TTL says so. On another silo, a firing that finds no room for a
//!   response timeout counts as lost. The silo that dropped it hears of it
//!   through [`Silo::undelivered`](crate::silo::Silo::undelivered), although
//!   the reminder goes on.
//! - A [TTL](teatro::Message::TTL) counts from when the reminder was due by its
//!   schedule; a periodic firing counts from the latest period it stands for. A
//!   firing leaves with the time left as its deadline. A periodic reminder
//!   skips a period whose message expired, which only a trace tells of. A TTL
//!   of zero delivers nothing.
//! - A stop or a new start wins over a firing on its way. That firing may still
//!   arrive, but is not repeated.
//! - A silo that cannot decode the message neither fires it nor counts an
//!   attempt. It traces an error and looks again after `retry_every`. It still
//!   gives up and reports a reminder that reached its limit or expired.
//!
//! A drain may cause a second delivery, even a clean one: if no silo can take
//! the reminder grain and a turn ends after it retired, nobody hears the
//! outcome, and a durable store delivers the one-shot again later. Nothing
//! reports that.
//!
//! # When the table is saved
//!
//! The reminder grain saves its whole table before it answers a stop or the end
//! of a one-shot. In a store that outlives the silo it also saves before it
//! answers a start, and before it sends a firing of a one-shot with an
//! `attempts` limit or a TTL.
//!
//! In a store that ends with the silo, a start defers its save. A save the
//! store then refuses or does not answer loses the reminders started since the
//! last save, although their starts were answered; a reminder started again
//! falls back to the one it replaced. A stop and the end of a one-shot are
//! always saved at once.
//!
//! A periodic firing defers its save as
//! [`RemindersConfig::reminders`](crate::reminder::RemindersConfig::reminders) allows,
//! by default up to one minute. With a durable store, a crash before that save
//! repeats the firings since the last save once, collapsed into one late
//! firing.
//!
//! An empty table is cleared, so a grain without reminders leaves no stored
//! value, no clock entry and, once idle, no activation or claim.
//!
//! # Where the reminder grain lives
//!
//! It lives on silos where the target grain may live too. A silo that only
//! reaches the grain, with [`host_remote`](crate::local::host_remote), starts and
//! stops its reminders but never holds them. A start for a grain no silo can
//! host is answered with no reply. By default a silo that starts a reminder
//! claims its reminder grain for itself, if it may host it and no silo holds it
//! yet, rather than asking the directory where to place it
//! ([`prefer_own_silo`](crate::host::HostConfig::prefer_own_silo)).
//!
//! # Drains and crashes
//!
//! At a drain, with a store that outlives the silo,
//! [the silo's clock](crate::clock#drain) tells each reminder grain it wakes
//! that it is due, on the silo where it lives next. The reminders go on there,
//! a firing that fell due during the move late by at most the move. A silo
//! whose clock is full, or that lacks the time since the Unix epoch, leaves the
//! grain unanswered, so the draining silo asks again. A fenced silo's clock
//! waits out the fence.
//!
//! With a store that ends with the silo they are lost: no other silo is told,
//! and the drain counts the grain as
//! [unwoken](crate::lifecycle#unwoken-grains).
//!
//! No clock wakes a reminder grain whose silo crashed or stays cut off from the
//! directory, or one that no silo could host for a whole response timeout
//! during a drain. With a shared store, the [`Lookout`] finds it.
//! A silo that cannot host the grain never looks.
//!
//! # How late a reminder fires
//!
//! After a crash of its silo, a reminder in a shared store fires at most
//! [`lease`](crate::cluster::ClusterConfig::lease) plus
//! [`renew_every`](crate::cluster::ClusterConfig::renew_every), then one
//! [`ScanConfig::every`](crate::reminder::ScanConfig::every) and the time one look
//! takes, after the crash or its deadline, whichever is later. A look waits up
//! to [`patience`](crate::reminder::ScanConfig::patience) for each page with grains to
//! wake; one that lasts longer than `every` skips the looks due meanwhile. A
//! look that meets a full mailbox or clock, or a failing store, adds another
//! `every` each time. If the silo hangs instead of ending, another silo may go
//! on asking it for its [`location_ttl`](crate::host::HostConfig::location_ttl). A silo started
//! again under the same [name](crate::cluster::ClusterConfig::name), or without a
//! network, waits for no lease and fires as it starts. A periodic reminder
//! fires once for all the periods it missed. A one-shot that expired meanwhile
//! is given up.
//!
//! A silo whose clock is full as it starts asks its lookout again until the
//! clock takes it. Meanwhile each look may be up to
//! [`retry_max`](crate::reminder::ScanConfig::retry_max) late, and no drain waits for
//! this. The task that asks is one the silo starts as it boots, so a silo whose
//! executor has no room for it does not start.

pub use crate::config::FiringConfig;
pub use crate::config::Pacing;
pub use crate::config::RemindersConfig;
pub use crate::config::ScanConfig;
#[doc(hidden)]
pub use crate::lookout::Look;
pub use crate::lookout::Lookout;
#[doc(hidden)]
pub use crate::lookout::LookoutApi;
#[doc(hidden)]
pub use crate::lookout::Paged;
#[doc(hidden)]
pub use crate::lookout::Rest;
#[doc(hidden)]
pub use crate::lookout::Woken;
#[doc(hidden)]
pub use crate::reminders::Arm;
#[doc(hidden)]
pub use crate::reminders::ArmEncoded;
#[doc(hidden)]
pub use crate::reminders::Delivery;
#[doc(hidden)]
pub use crate::reminders::Disarm;
#[doc(hidden)]
pub use crate::reminders::Due;
#[doc(hidden)]
pub use crate::reminders::Fired;
#[doc(hidden)]
pub use crate::reminders::Firing;
#[doc(hidden)]
pub use crate::reminders::NotArmed;
pub use crate::reminders::ReminderFront;
pub use crate::reminders::ReminderHosts;
pub use crate::reminders::Reminders;
pub use crate::reminders::RemindersApi;
pub use crate::reminders::RemindersRef;

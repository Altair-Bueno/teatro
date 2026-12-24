//! The executor-agnostic silo engine of teatro.
//!
//! A silo hosts grains: it starts their activations, runs their turns and
//! routes the messages they send. This crate implements the rules every
//! runtime follows, as laid down in [`teatro::runtime`], and leaves
//! channels, timers and task spawning to a [`Binding`] for each executor.
//!
//! # Declaring a silo
//!
//! A silo is a type implementing [`Silo`] that holds one [`Host`] for each
//! interface it serves, and implements [`Route`] for each. A grain context
//! ([`Cx`]) offers a capability or messaging trait only for interfaces its
//! silo routes, so a silo that lacks a capability a grain asks for cannot
//! register that grain.
//!
//! Grains are registered with [`local`] functions for grains implementing
//! [`LocalDispatch`](teatro::runtime::LocalDispatch), and [`shared`] ones for
//! grains implementing [`Dispatch`](teatro::runtime::Dispatch).
//!
//! # Turns
//!
//! - A virtual grain is loaded from its store when first addressed. It is
//!   activated from [`Default`] only when the store answers that it was never
//!   stored; when the load produces no reply, everything queued for it is
//!   answered with [`CallError::Refused`](teatro::CallError::Refused).
//! - Read requests run alongside each other; a write request runs alone, and
//!   the grain is saved after it, whatever its outcome. Its reply leaves only
//!   once the save succeeded. A turn that succeeds may choose another
//!   [`Persistence`](teatro::Persistence) through [`Persist`](teatro::Persist):
//!   a skipped turn replies at once and keeps its entity tag; a deferred one
//!   replies at once and is saved later, within the bounds its host sets, by
//!   the next turn that saves, or before the activation ends. A failed or
//!   conflicting save ends the activation, so the next request reloads the
//!   stored value.
//! - A long run of overlapping read turns delays a due save of deferred turns
//!   until it ends.
//! - Expired requests are answered with
//!   [`CallError::Refused`](teatro::CallError::Refused) without running.
//!   Awaited replies resolve to
//!   [`CallError::NoReply`](teatro::CallError::NoReply) once the silo's
//!   response timeout passed since the call was made.
//! - A call given up before any turn of it started is refused: it comes back as
//!   [`Undelivered`](teatro::Undelivered), or resolves to
//!   [`CallError::Refused`](teatro::CallError::Refused). Once a turn of it
//!   started, or may have, it got no reply.
//!
//! # Delivery
//!
//! Every send, call and engine message waits while the target's mailbox is
//! full, until the silo's response timeout or the message's time to live. A
//! call gets that timeout once, for this wait and its reply together.
//! A message is handed back [`Undelivered`](teatro::Undelivered) only when
//! no grain serves it here, its placement forbids it, no activation could
//! be started for it, its mailbox stayed full, or each activation it was
//! offered to had ended before it arrived, as often as
//! [`SiloConfig::resolve_attempts`] allows or until its deadline.
//!
//! Messages to a virtual grain first ask the [`ActivatorApi`] of its
//! interface for the mailbox of its activation, then wait for room in that
//! mailbox, so a busy activation only slows its own senders. An idle
//! activation closes its mailbox, handles what was already queued and
//! ends; a sender finding the mailbox closed asks again, and the new
//! activation waits for the old one to end before loading its grain.
//!
//! Messages, replies and virtual grains must be `Send`, so that the same
//! queues serve both kinds of executor.
//!
//! # Features
//!
//! - `tracing` instruments the engine with spans and events of the `tracing`
//!   crate.
//! - `opentelemetry` implements the trace hooks of [`Silo`] with OpenTelemetry,
//!   so that the spans of different silos form one trace. It implies `tracing`
//!   and needs `std`, so it is not for embedded targets.
//!
//! # What is promised
//!
//! Nothing is lost or repeated in silence, as far as the way a silo stops
//! serving allows.
//!
//! A [drain](Running::drain) that returns clean ([`Drained::is_clean`]) lost
//! no message and failed none within its deadline, but for the limits below:
//! callers saw a pause. It waited for the activations, the requests of other
//! silos, what pinned and stateless grains had accepted, and the one-way
//! messages and [`CallInto`](teatro::CallInto) outcomes on their way to other
//! silos. Only a clean drain says that the process may stop without losing
//! more. That goes for each of several drains that ran at once, except for
//! reminders: a grain that lost them is told only to the drains that wait
//! for the silo's [clock](Clock) right then, so look at the
//! [`unwoken`](Drained::unwoken) of all of them.
//!
//! One that is not clean tells what is left:
//!
//! - [`cut_short`](Drained::cut_short): something was given up or is still
//!   under way. [`Silo::undelivered`] hears of the one-way messages given up
//!   while they waited for a retiring grain, and not of what may still be
//!   delivered while the process runs. Turns that outlast the window are fenced
//!   and their silo keeps their claims until its lease lapses, so no other silo
//!   runs those grains meanwhile.
//! - [`unfinished`](Drained::unfinished): the one-way messages, calls whose
//!   outcome becomes a message included, that pinned and stateless grains
//!   accepted and did not finish. The silo is not told of them, and they are
//!   lost if the process stops first.
//! - [`unsaved`](Drained::unsaved): activations that lost deferred turns,
//!   although their callers saw them succeed. Nor is it told of these.
//! - [`unwoken`](Drained::unwoken): grains whose [reminders](Reminders) are
//!   lost with a store that ends with this silo, whichever silo hosts them
//!   next; a store that outlives it keeps those no silo could take until a silo
//!   that hosts them [looks through it](Lookout), and leaves the drain clean.
//!
//! No drain covers a message that the silo itself sends to a pinned or
//! stateless grain of its own after the drain's last look, or that such a grain
//! sends to another silo once the drain found nothing on its way there. Peers
//! add none by then, as the silo [declines](Running::drain) their one-way
//! messages and outcomes for those grains. Where channels are bounded, as on
//! embassy, a drain may not know either of a burst of peers' one-way messages
//! or of the silo's own outcomes that was lost. Where no other silo can stand
//! in, senders see more than a pause: a standalone silo hands messages back,
//! and senders to grains that cannot leave their silo wait until their
//! deadline. A reminder's firing, and what the clock tells a reminder grain, is
//! given up sooner, once no silo can host its grain: the reminder stays in its
//! table and fires again. And a message that a link took and could not deliver,
//! with nobody having told of a drain, may fail before its deadline once the
//! drained silo left.
//!
//! A [fence](Fencer::fence) does as much as it can: queued messages go to the
//! grain's next activation, but one may fail at its deadline or the response
//! timeout, and a write turn saved only after the claims lapsed gets no reply,
//! though it may be stored. What a fenced silo still holds is lost if it stops
//! for good. A silo that does not learn of its fence in time, as when its
//! process stalled, goes on serving. A store that checks the entity tag then
//! keeps the saves that callers heard succeed: it refuses the late save once
//! the next activation saved and has not cleared the grain since. A late save
//! before that is taken, and the next activation reads what it had loaded until
//! its own save or clear conflicts, which fails that turn and reloads the
//! grain. A conflict loses the turns either activation deferred. One case stays
//! open: a late save that expects nothing stored, and lands after a clear that
//! succeeded, undoes it, as a cleared grain has no tag, like one never stored.
//! [`ClusterConfig::fence_margin`] must outlast slow turns, reads included.
//!
//! A crash, which a panic in any grain is too, hands nothing over: what the
//! silo had queued and the turns it deferred are lost. A message runs at most
//! once, unless its sender asked for it to be sent again.
//!
//! Whoever sent a message can learn that it was not delivered, by the error of
//! its call or from [`Silo::undelivered`], except for what a crash took and
//! what is said above.
//!
//! A virtual grain has one activation at a time in the cluster, while turns
//! end before their silo's claims lapse. One that runs longer, having
//! outlasted a drain's window or a fence's margin, or in a process that
//! stalled, runs beside the next activation. So may a grain whose silo's lease
//! someone revokes in the directory while its process runs, or whose silo
//! another replaces under its [`ClusterConfig::name`] while the old process
//! still runs.
//!
//! # Shutdown
//!
//! [`Boot::start`] hands back a [`Running`] silo, whose
//! [`drain`](Running::drain) retires every virtual activation the way an
//! idle timeout does: each handles what was already queued, saves its
//! deferred turns and ends. Meanwhile its activators start nothing new. In
//! a cluster, messages to virtual grains, including those that the last
//! queued turns send, go to the silo holding each grain once known; those
//! for an activation still retiring are taken in and sent on, in order,
//! once it ended, when they can cross to another silo; the senders of
//! others, such as outcomes, wait for it to end and are told where the
//! grain lives next. While the only silos that may have hosted a grain
//! drain, its senders on every silo ask again for a host until their
//! message's deadline, also once those silos left the directory: a silo
//! that starts hosting the grain meanwhile, such as the same one restarted,
//! gets the message. A message first sent after they left fails at once, as
//! for any grain no silo hosts. A standalone silo hands messages back
//! undelivered. Pinned
//! and stateless grains keep running, so stores stay reachable for the
//! last saves. Once the drain returns clean, what it took in has left the
//! silo, so stop the executor; [`Drained`] tells what stopping after any
//! other drain loses.
//!
//! What becomes of a virtual grain's state depends on its store. Silos that
//! share the store, such as those opening one NATS key-value bucket, hand
//! state over: a grain activated on another silo loads what it saved. A
//! store of each silo's own, such as [`MemoryStores`] or a database file of
//! one silo, does not: the grain starts from `Default` on the other silo and
//! its stored value waits on the old one. This holds after a drain, a fence,
//! a crash and an idle retirement, since a retired activation releases its
//! claim and the next message may activate the grain on another silo. Grains
//! that cannot leave their silo, placed [`NextTo`](teatro::NextTo) a
//! capability or hosted on one silo only, are not affected. Teatro does not
//! work around this: the store you pick sets what moves.
#![no_std]
#![expect(
    clippy::redundant_pub_crate,
    reason = "rustc's unreachable_pub asks for pub(crate) on crate-internal items"
)]

extern crate alloc;

mod activation;
#[doc(hidden)]
pub mod activator;
mod attempt;
mod backlog;
pub mod binding;
pub mod channel;
pub mod clock;
pub mod cluster;
mod config;
mod context;
mod crash;
mod delivery;
mod driver;
mod flavor;
mod growing;
mod held_back;
pub mod host;
mod lookout;
#[doc(hidden)]
pub mod pace;
mod placement;
#[doc(hidden)]
pub mod reexport {
    pub use teatro::GrainInterface;
    pub use teatro::Interfaces;
    pub use teatro::runtime::Also;
    pub use teatro::system::ScanApi;
    pub use teatro::system::SetReminderApi;
    pub use teatro::system::StoreApi;
    pub use teatro::system::StreamApi;
    pub use teatro::system::TopicApi;
}
pub mod reminder;
mod reminders;
mod schedule;
pub mod seed;
mod spawner;
#[cfg(test)]
mod still;
pub mod store;
mod stored;
pub mod topic;
#[cfg(feature = "tracing")]
pub mod trace;
mod tuple;

pub use activation::local;
pub use activation::shared;
#[doc(hidden)]
pub use activator::Activator;
#[doc(hidden)]
pub use activator::ActivatorApi;
#[doc(hidden)]
pub use activator::Drain;
#[doc(hidden)]
pub use activator::Evict;
#[doc(hidden)]
pub use activator::Fence;
#[doc(hidden)]
pub use activator::Handing;
#[doc(hidden)]
pub use activator::Offer;
#[doc(hidden)]
pub use activator::Overdue;
#[doc(hidden)]
pub use activator::Parked;
#[doc(hidden)]
pub use activator::Question;
#[doc(hidden)]
pub use activator::Relocated;
#[doc(hidden)]
pub use activator::Resolve;
#[doc(hidden)]
pub use activator::Retired;
#[doc(hidden)]
pub use activator::Settled;
#[doc(hidden)]
pub use activator::Settlement;
#[doc(hidden)]
pub use binding::Binding;
#[doc(hidden)]
pub use binding::Channels;
#[doc(hidden)]
pub use binding::Fatal;
#[doc(hidden)]
pub use binding::Flavor;
#[doc(hidden)]
pub use binding::Local;
#[doc(hidden)]
pub use binding::LocalDriver;
#[doc(hidden)]
pub use binding::LocalTask;
#[doc(hidden)]
pub use binding::LocalTasks;
#[doc(hidden)]
pub use binding::Recv;
#[doc(hidden)]
pub use binding::Refused;
#[doc(hidden)]
pub use binding::SendChannels;
#[doc(hidden)]
pub use binding::SendTask;
#[doc(hidden)]
pub use binding::Shared;
#[doc(hidden)]
pub use binding::Spawn;
#[doc(hidden)]
pub use binding::SpawnLocal;
#[doc(hidden)]
pub use binding::Spawner;
#[doc(hidden)]
pub use binding::fatal;
#[doc(hidden)]
pub use channel::Channel;
#[doc(hidden)]
pub use channel::ChannelApi;
#[doc(hidden)]
pub use channel::Delete;
#[doc(hidden)]
pub use channel::Keep;
#[doc(hidden)]
pub use channel::ReplayConfig;
#[doc(hidden)]
pub use channel::Through;
#[doc(hidden)]
pub use channel::Turn;
#[doc(hidden)]
pub use channel::Watch;
#[doc(hidden)]
pub use clock::Asking;
#[doc(hidden)]
pub use clock::Clock;
#[doc(hidden)]
pub use clock::ClockApi;
#[doc(hidden)]
pub use clock::ClockConfig;
#[doc(hidden)]
pub use clock::ClockFlavor;
#[doc(hidden)]
pub use clock::ClockFull;
#[doc(hidden)]
pub use clock::Ended;
#[doc(hidden)]
pub use clock::Flush;
#[doc(hidden)]
pub use clock::Flushed;
#[doc(hidden)]
pub use clock::Missed;
#[doc(hidden)]
pub use clock::Settle;
#[doc(hidden)]
pub use clock::Sleeping;
#[doc(hidden)]
pub use clock::Slots;
#[doc(hidden)]
pub use clock::Tick;
#[doc(hidden)]
pub use clock::Told;
#[doc(hidden)]
pub use clock::Wake;
#[doc(hidden)]
pub use clock::WakeAt;
#[doc(hidden)]
pub use cluster::Abandoned;
#[doc(hidden)]
pub use cluster::Answer;
#[doc(hidden)]
pub use cluster::Awaits;
#[doc(hidden)]
pub use cluster::Board;
#[doc(hidden)]
pub use cluster::BufferOf;
#[doc(hidden)]
pub use cluster::Callee;
#[doc(hidden)]
pub use cluster::Calls;
#[doc(hidden)]
pub use cluster::CallsApi;
#[doc(hidden)]
pub use cluster::Cluster;
#[doc(hidden)]
pub use cluster::ClusterConfig;
#[doc(hidden)]
pub use cluster::CodecOf;
#[doc(hidden)]
pub use cluster::Connects;
#[doc(hidden)]
pub use cluster::Decoder;
#[doc(hidden)]
pub use cluster::Directory;
#[doc(hidden)]
pub use cluster::Expect;
#[doc(hidden)]
pub use cluster::Forget;
#[doc(hidden)]
pub use cluster::FrameSize;
#[doc(hidden)]
pub use cluster::GivenBack;
#[doc(hidden)]
pub use cluster::Ingress;
#[doc(hidden)]
pub use cluster::Ingresses;
#[doc(hidden)]
pub use cluster::Joining;
#[doc(hidden)]
pub use cluster::Landed;
#[doc(hidden)]
pub use cluster::Links;
#[doc(hidden)]
pub use cluster::Load;
#[doc(hidden)]
pub use cluster::Network;
#[doc(hidden)]
pub use cluster::PeerOf;
#[doc(hidden)]
pub use cluster::Replies;
#[doc(hidden)]
pub use cluster::Seeks;
#[doc(hidden)]
pub use cluster::Sends;
#[doc(hidden)]
pub use cluster::Serves;
#[doc(hidden)]
pub use cluster::SharedRoute;
#[doc(hidden)]
pub use cluster::SharedSilo;
#[doc(hidden)]
pub use cluster::Sort;
#[doc(hidden)]
pub use cluster::Sound;
#[doc(hidden)]
pub use cluster::Standalone;
#[doc(hidden)]
pub use cluster::TimeOut;
#[doc(hidden)]
pub use cluster::Unencodable;
#[doc(hidden)]
pub use cluster::encode_growing;
#[doc(hidden)]
pub use cluster::pick_advertiser;
#[doc(hidden)]
pub use host::Append;
#[doc(hidden)]
pub use host::Ask;
#[doc(hidden)]
pub use host::Asker;
#[doc(hidden)]
pub use host::Asks;
#[doc(hidden)]
pub use host::Capacity;
#[doc(hidden)]
pub use host::DeadlineReceiver;
#[doc(hidden)]
pub use host::DeadlineSender;
#[doc(hidden)]
pub use host::Done;
#[doc(hidden)]
pub use host::Envelope;
#[doc(hidden)]
pub use host::Finished;
#[doc(hidden)]
pub use host::Host;
#[doc(hidden)]
pub use host::HostConfig;
#[doc(hidden)]
pub use host::HostRemote;
#[doc(hidden)]
pub use host::HostsStateless;
#[doc(hidden)]
pub use host::HostsVirtual;
#[doc(hidden)]
pub use host::Inbox;
#[doc(hidden)]
pub use host::Mail;
#[doc(hidden)]
pub use host::Mailbox;
#[doc(hidden)]
pub use host::Pins;
#[doc(hidden)]
pub use host::PinsAll;
#[doc(hidden)]
pub use host::Placed;
#[doc(hidden)]
pub use host::PoolConfig;
#[doc(hidden)]
pub use host::Pools;
#[doc(hidden)]
pub use host::Prepend;
#[doc(hidden)]
pub use host::Reply;
#[doc(hidden)]
pub use host::ReplyReceiver;
#[doc(hidden)]
pub use host::ReplySender;
#[doc(hidden)]
pub use host::Resolution;
#[doc(hidden)]
pub use host::Resolved;
#[doc(hidden)]
pub use host::Resolver;
#[doc(hidden)]
pub use host::Sight;
#[doc(hidden)]
pub use host::Standing;
#[doc(hidden)]
pub use host::StandingReceiver;
#[doc(hidden)]
pub use host::StandingSender;
#[doc(hidden)]
pub use host::Stop;
#[doc(hidden)]
pub use host::Stopper;
#[doc(hidden)]
pub use host::Stored;
#[doc(hidden)]
pub use host::StoredConfig;
#[doc(hidden)]
pub use host::Teller;
#[doc(hidden)]
pub use host::Viewer;
#[doc(hidden)]
pub use lifecycle::Boot;
#[doc(hidden)]
pub use lifecycle::DrainConfig;
#[doc(hidden)]
pub use lifecycle::Drained;
#[doc(hidden)]
pub use lifecycle::Fencer;
#[doc(hidden)]
pub use lifecycle::NotStarted;
#[doc(hidden)]
pub use lifecycle::Running;
#[doc(hidden)]
pub use reminder::Arm;
#[doc(hidden)]
pub use reminder::ArmEncoded;
#[doc(hidden)]
pub use reminder::Delivery;
#[doc(hidden)]
pub use reminder::Disarm;
#[doc(hidden)]
pub use reminder::Due;
#[doc(hidden)]
pub use reminder::Fired;
#[doc(hidden)]
pub use reminder::Firing;
#[doc(hidden)]
pub use reminder::FiringConfig;
#[doc(hidden)]
pub use reminder::Look;
#[doc(hidden)]
pub use reminder::Lookout;
#[doc(hidden)]
pub use reminder::LookoutApi;
#[doc(hidden)]
pub use reminder::NotArmed;
#[doc(hidden)]
pub use reminder::Pacing;
#[doc(hidden)]
pub use reminder::Paged;
#[doc(hidden)]
pub use reminder::ReminderFront;
#[doc(hidden)]
pub use reminder::ReminderHosts;
#[doc(hidden)]
pub use reminder::Reminders;
#[doc(hidden)]
pub use reminder::RemindersApi;
#[doc(hidden)]
pub use reminder::RemindersConfig;
#[doc(hidden)]
pub use reminder::Rest;
#[doc(hidden)]
pub use reminder::ScanConfig;
#[doc(hidden)]
pub use reminder::Woken;
#[doc(hidden)]
pub use seed::Domain;
#[doc(hidden)]
pub use seed::Draws;
#[doc(hidden)]
pub use seed::Seed;
#[doc(hidden)]
pub use silo::Awaiting;
#[doc(hidden)]
pub use silo::Client;
#[doc(hidden)]
pub use silo::Cx;
#[doc(hidden)]
pub use silo::Declined;
#[doc(hidden)]
pub use silo::LocalPending;
#[doc(hidden)]
pub use silo::Responder;
#[doc(hidden)]
pub use silo::Route;
#[doc(hidden)]
pub use silo::SendPending;
#[doc(hidden)]
pub use silo::Silo;
#[doc(hidden)]
pub use silo::SiloConfig;
#[doc(hidden)]
pub use store::MemoryScanner;
#[doc(hidden)]
pub use store::MemoryStore;
#[doc(hidden)]
pub use store::MemoryStores;
#[doc(hidden)]
pub use store::Scans;
#[doc(hidden)]
pub use store::Stores;
#[doc(hidden)]
pub use teatro::runtime::activated;
#[doc(hidden)]
pub use teatro::system::Loss;
#[doc(hidden)]
pub use teatro::system::Undeliverable;
#[doc(hidden)]
pub use topic::Enlists;
#[doc(hidden)]
pub use topic::Fanout;
#[doc(hidden)]
pub use topic::FanoutApi;
#[doc(hidden)]
pub use topic::Forwards;
#[doc(hidden)]
pub use topic::HandedOut;
#[doc(hidden)]
pub use topic::HandsOut;
#[doc(hidden)]
pub use topic::HostsTopic;
pub use topic::Publisher;
#[doc(hidden)]
pub use topic::Reaches;
#[doc(hidden)]
pub use topic::Sourced;
#[doc(hidden)]
pub use topic::SourcedBuilder;
#[doc(hidden)]
pub use topic::SourcedHosts;
#[doc(hidden)]
pub use topic::Spread;
#[doc(hidden)]
pub use topic::Stream;
#[doc(hidden)]
pub use topic::Subscribers;
#[doc(hidden)]
pub use topic::TopicBuilder;
#[doc(hidden)]
pub use topic::TopicConfig;
#[doc(hidden)]
pub use topic::TopicHosts;
#[doc(hidden)]
pub use topic::given_up;
pub mod lifecycle;
pub mod silo;

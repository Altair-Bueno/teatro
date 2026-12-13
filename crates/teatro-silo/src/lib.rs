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
//!   activated from [`Default`] only when the store answers that it was
//!   never stored; when the load produces no reply, everything queued for
//!   it is answered with [`NoReply`](teatro::NoReply).
//! - Read requests run alongside each other; a write request runs alone,
//!   and the grain is saved after it, whatever its outcome. Its reply leaves
//!   only once the save succeeded. A turn that succeeds may choose another
//!   [`Persistence`](teatro::Persistence) through
//!   [`Persist`](teatro::Persist): a skipped turn replies at once and keeps
//!   its entity tag; a deferred one replies at once and is saved later,
//!   within the bounds its host sets, by the next turn that saves, or
//!   before the activation ends. A failed or conflicting save ends the
//!   activation, so the next request reloads the stored value.
//! - A long run of overlapping read turns delays a due save of deferred
//!   turns until it ends.
//! - Expired requests are answered with [`NoReply`](teatro::NoReply)
//!   without running, and awaited replies resolve to it after the silo's
//!   response timeout.
//!
//! # Delivery
//!
//! Every send, call and engine message waits while the target's mailbox is
//! full, until the silo's response timeout or the message's time to live.
//! A message is handed back [`Undelivered`](teatro::Undelivered) only when
//! no grain serves it here, its placement forbids it, no activation could
//! be started for it, or its mailbox stayed full.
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
//! # Shutdown
//!
//! [`Boot::start`] hands back a [`Running`] silo, whose
//! [`drain`](Running::drain) retires every virtual activation the way an
//! idle timeout does: each handles what was already queued, saves its
//! deferred turns and ends. Meanwhile its activators start nothing new, so
//! messages to virtual grains, including those that the last queued turns
//! send, are handed back undelivered. Pinned and stateless grains keep
//! running, so stores stay reachable for the last saves. Stop the executor
//! once the drain returns.
#![no_std]
#![expect(
    clippy::redundant_pub_crate,
    reason = "rustc's unreachable_pub asks for pub(crate) on crate-internal items"
)]

extern crate alloc;

mod activation;
mod activator;
mod binding;
mod cluster;
mod config;
#[cfg(feature = "conformance")]
pub mod conformance;
mod context;
mod delivery;
mod driver;
mod host;
mod placement;
mod spawner;
mod topic;

pub use activation::{local, shared};
pub use activator::{
    Activator, ActivatorApi, ActivatorRequest, Drain, Evict, Fence, Relocated, Resolve, Retired,
    Settled, Settlement,
};
pub use binding::{
    Binding, Capacity, Channels, LocalTask, Route, SendChannels, SendTask, Silo, Spawn, SpawnLocal,
};
pub use cluster::{
    Answer, Awaits, BufferOf, Calls, CallsApi, CallsRequest, Cluster, CodecOf, Decoder, Directory,
    Expect, Exposed, Forget, Ingress, Ingresses, Joining, Links, Loss, Network, OnUndelivered,
    PeerOf, Replies, Sends, Standalone, Undeliverable, Unencodable,
};
pub use config::{
    ClusterConfig, ClusterConfigWith, ClusterSettings, HostConfig, HostConfigWith, HostSettings,
    SiloConfig, SiloConfigWith, SiloSettings,
};
pub use context::{Awaiting, Client, Cx, LocalPending, Responder, SendPending};
pub use driver::{LocalDriver, LocalTasks};
pub use host::{
    Boot, Done, Envelope, Fencer, Finished, Host, Inbox, Mailbox, Reply, ReplyReceiver,
    ReplySender, Resolution, Resolved, Resolver, Running, Stop, Stopper,
};
pub use placement::Placed;
pub use spawner::{Refused, Spawner};
pub use teatro::runtime::activated;
pub use topic::{
    Attach, Attachment, Detach, EncodeItem, Fanout, LocalStreamApi, LocalStreamRequest, Locals,
    Publisher, Stream, StreamApi, StreamRequest, Subscriber,
};

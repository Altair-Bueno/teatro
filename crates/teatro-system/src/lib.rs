//! System grain interfaces: everything an application needs from teatro,
//! expressed as grains.
//!
//! Each interface here is implemented by grains in runtime or backend
//! crates and placed wherever a deployment wants: a timer grain on every
//! silo, a store grain backed by flash on a device. Interfaces placed
//! [`SiloOnly`](teatro_core::SiloOnly) are capabilities: grains ask for them
//! through [`LocalOnSilo`](teatro_core::LocalOnSilo) and only run on silos
//! that host them.
//!
//! Some capabilities are reached through context traits of their own, such
//! as [`LocalRemind`] and [`LocalSubscriptions`]: the context encodes the
//! typed message for the system grain, so business code never handles bytes.
//!
//! Every message travels like any other: asynchronously, and failing only as
//! [`Undelivered`](teatro_core::Undelivered) or
//! [`NoReply`](teatro_core::NoReply).
#![no_std]

mod directory;
#[cfg(feature = "serde")]
mod fingerprint;
mod link;
mod reminder;
mod spawn;
mod store;
mod timer;
mod topic;

pub use directory::{
    Advertise, Claim, Claimed, DirectoryApi, DirectoryRequest, Eligible, Lapsed, Locate, Presence,
    Release, Silos,
};
pub use link::{
    Continuation, Frame, Header, IngressApi, IngressRequest, Kind, LinkApi, Loss, Receive, Refused,
    Transmit, Undeliverable,
};
pub use reminder::{
    Forget, LocalForget, LocalRemind, Register, Remind, ReminderApi, ReminderName, ReminderRequest,
    Unregister,
};
pub use spawn::{Spawn, SpawnApi};
pub use store::{Clear, Conflict, ETag, Load, Save, Saved, StoreApi, StoreRequest};
pub use timer::{Start, Stop, TimerApi, TimerRequest};
pub use topic::{
    Delivery, LocalSubscriptions, Publish, Subscribe, SubscriptionApi, SubscriptionRequest,
    Subscriptions, Topic, TopicApi, Unsubscribe,
};

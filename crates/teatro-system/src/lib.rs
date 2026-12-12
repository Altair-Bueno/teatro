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
//! Every message travels like any other: asynchronously, and failing only as
//! [`Undelivered`](teatro_core::Undelivered) or
//! [`NoReply`](teatro_core::NoReply).
#![no_std]

mod directory;
mod link;
mod reminder;
mod spawn;
mod store;
mod timer;
mod topic;

pub use directory::{DirectoryApi, Locate};
pub use link::{
    Continuation, Frame, Header, IngressApi, Kind, LinkApi, Receive, Refused, Transmit,
};
pub use reminder::{Register, ReminderApi, ReminderRequest, Unregister};
pub use spawn::{Spawn, SpawnApi};
pub use store::{Clear, Conflict, ETag, Load, Save, Saved, StoreApi, StoreRequest};
pub use timer::{Start, Stop, TimerApi, TimerRequest};
pub use topic::{Publish, Topic, TopicApi};

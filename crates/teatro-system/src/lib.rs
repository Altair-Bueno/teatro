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
//! as [`LocalSetReminder`] and [`LocalSubscriptions`]: the context encodes the
//! typed message for the system grain, so business code never handles bytes.
//!
//! Every message travels like any other: asynchronously, and failing only as
//! [`Undelivered`](teatro_core::Undelivered) or
//! [`NoReply`](teatro_core::NoReply).
#![no_std]

extern crate alloc;

mod attempt;
#[cfg(feature = "serde")]
mod call_error;
mod directory;
#[cfg(feature = "serde")]
mod fingerprint;
mod link;
mod log;
mod reminder;
mod scan;
mod spawn;
mod store;
mod timer;
mod topic;

pub use attempt::Attempt;
pub use attempt::Entry;
pub use attempt::Held;
pub use attempt::Progress;
pub use attempt::Unrunnable;
pub use directory::Advertise;
pub use directory::Claim;
pub use directory::ClaimNumber;
pub use directory::Claimed;
pub use directory::DirectoryApi;
pub use directory::Eligible;
pub use directory::Hosting;
pub use directory::Leave;
pub use directory::Locate;
pub use directory::Located;
pub use directory::Presence;
pub use directory::Release;
pub use directory::Renew;
pub use directory::Silos;
pub use directory::Superseded;
pub use directory::Term;
pub use link::Aftermath;
pub use link::Allow;
pub use link::CallId;
pub use link::Continuation;
pub use link::Fate;
pub use link::Frame;
pub use link::Header;
pub use link::IngressApi;
#[doc(hidden)]
pub use link::IngressApiRequest;
pub use link::Kind;
pub use link::LinkApi;
pub use link::Loss;
pub use link::Receive;
pub use link::Refused;
pub use link::Respond;
pub use link::Retry;
pub use link::TraceContext;
pub use link::Transmit;
pub use link::Undeliverable;
pub use link::Wanted;
pub use log::Append;
pub use log::ForgetEntries;
pub use log::Identify;
pub use log::Identity;
pub use log::Line;
pub use log::LinePage;
pub use log::Lines;
pub use log::LogApi;
pub use log::Logged;
pub use log::Read;
pub use log::Unsettled;
pub use log::Waiting;
pub use reminder::Forget;
pub use reminder::LocalForget;
pub use reminder::LocalSetReminder;
pub use reminder::Register;
pub use reminder::ReminderApi;
pub use reminder::ReminderName;
pub use reminder::Schedule;
pub use reminder::SetReminder;
pub use reminder::Unregister;
pub use scan::Scan;
pub use scan::ScanApi;
pub use scan::ScanCursor;
pub use scan::ScanPage;
pub use spawn::Spawn;
pub use spawn::SpawnApi;
pub use store::Clear;
pub use store::Conflict;
pub use store::ETag;
pub use store::Load;
pub use store::Save;
pub use store::Saved;
pub use store::StoreApi;
pub use timer::LocalSetTimer;
pub use timer::SetTimer;
pub use timer::Start;
pub use timer::Stop;
pub use timer::TimerApi;
pub use topic::Delist;
pub use topic::Delivery;
pub use topic::Enlist;
pub use topic::LocalSubscriptions;
pub use topic::Publish;
pub use topic::StreamApi;
pub use topic::Subscribe;
pub use topic::SubscriberType;
pub use topic::SubscribersApi;
pub use topic::Subscriptions;
pub use topic::Topic;
pub use topic::TopicApi;
pub use topic::Unsubscribe;

/// The largest encoded key, message or reply a silo sends unless configured
/// otherwise: the default of a cluster's frame limit, and of every check
/// that a value fits one.
pub const DEFAULT_FRAME_LIMIT: usize = 65_536;

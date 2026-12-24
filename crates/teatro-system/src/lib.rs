//! System grains: what teatro itself offers to grains, and asks of its
//! backends, as ordinary grain interfaces.
//!
//! Reminders, topics, stores, the directory, links and logs are all grains:
//! a silo serves them like any other, and picks what stands behind each. The
//! crate `teatro` re-exports this one as `teatro::system`.
//!
//! Grains use two of these modules when they need them, and whoever must find
//! stored grains without knowing their keys uses
//! [scanning](crate::store#scanning):
//!
//! - [`reminder`], to have a message delivered to a grain later or
//!   periodically.
//! - [`topic`], to publish items that many grains subscribe to.
//!
//! A grain's author writes a few lines, such as these to publish an item:
//!
//! ```
//! use teatro::messaging::{LocalMessenger, Undelivered};
//! use teatro::system::topic::{Publish, Topic, TopicApi};
//!
//! /// Temperatures, one stream per room.
//! pub struct Temperatures;
//!
//! impl Topic for Temperatures {
//!     const NAMESPACE: &'static str = "doc.temperatures";
//!     type Key = u8;
//!     type Item = i16;
//! }
//!
//! /// Publishes a reading for whoever subscribed to the room.
//! pub async fn report<C>(cx: &mut C, room: u8) -> Result<(), Undelivered<Publish<Temperatures>>>
//! where
//!     C: LocalMessenger<TopicApi<Temperatures>, Publish<Temperatures>>,
//! {
//!     cx.grain::<TopicApi<Temperatures>>(room).post(Publish(21)).await
//! }
//! ```
//!
//! The rest is for those who write a backend, and holds the rules it must
//! keep:
//!
//! - [`store`], to keep the state of virtual grains, and to scan it.
//! - [`directory`], to say which silo holds each grain.
//! - [`link`], to carry frames between silos.
//! - [`grain_link`], to carry frames to grains by their names.
//! - [`log`], to keep the messages of persistent channels.
//! - [`spawn`], to run tasks on a silo's executor.
//! - [`blocking`], to run work that holds its thread.
//!
//! The feature `serde` derives `Serialize` and `Deserialize` for the types
//! that may cross silos or be stored.
#![no_std]

extern crate alloc;

#[doc(hidden)]
pub mod attempt;
pub mod blocking;
#[cfg(feature = "serde")]
mod call_error;
pub mod directory;
#[cfg(feature = "serde")]
mod fingerprint;
pub mod grain_link;
pub mod link;
pub mod log;
pub mod reminder;
mod scan;
mod set_reminder;
pub mod spawn;
pub mod store;
pub mod topic;

#[doc(hidden)]
pub use attempt::ATTEMPT;
#[doc(hidden)]
pub use attempt::Attempt;
#[doc(hidden)]
pub use attempt::Entry;
#[doc(hidden)]
pub use attempt::Held;
#[doc(hidden)]
pub use attempt::Progress;
#[doc(hidden)]
pub use attempt::Unrunnable;
#[doc(hidden)]
pub use blocking::BlockingApi;
#[doc(hidden)]
pub use blocking::Work;
#[doc(hidden)]
pub use blocking::Worked;
#[doc(hidden)]
pub use directory::Advertise;
#[doc(hidden)]
pub use directory::Claim;
#[doc(hidden)]
pub use directory::ClaimNumber;
#[doc(hidden)]
pub use directory::Claimed;
#[doc(hidden)]
pub use directory::DirectoryApi;
#[doc(hidden)]
pub use directory::Eligible;
#[doc(hidden)]
pub use directory::Hosting;
#[doc(hidden)]
pub use directory::Leave;
#[doc(hidden)]
pub use directory::Locate;
#[doc(hidden)]
pub use directory::Located;
#[doc(hidden)]
pub use directory::Presence;
#[doc(hidden)]
pub use directory::Release;
#[doc(hidden)]
pub use directory::Renew;
#[doc(hidden)]
pub use directory::Sharing;
#[doc(hidden)]
pub use directory::Silos;
#[doc(hidden)]
pub use directory::Superseded;
#[doc(hidden)]
pub use directory::Term;
#[doc(hidden)]
pub use grain_link::Address;
#[doc(hidden)]
pub use grain_link::Cease;
#[doc(hidden)]
pub use grain_link::GrainLinkApi;
#[doc(hidden)]
pub use grain_link::Listen;
#[doc(hidden)]
pub use link::Aftermath;
#[doc(hidden)]
pub use link::Allow;
#[doc(hidden)]
pub use link::CallId;
#[doc(hidden)]
pub use link::Continuation;
#[doc(hidden)]
pub use link::DEFAULT_FRAME_LIMIT;
#[doc(hidden)]
pub use link::Fate;
#[doc(hidden)]
pub use link::Frame;
#[doc(hidden)]
pub use link::Header;
#[doc(hidden)]
pub use link::IngressApi;
#[doc(hidden)]
pub use link::IngressApiRequest;
#[doc(hidden)]
pub use link::Kind;
#[doc(hidden)]
pub use link::LinkApi;
#[doc(hidden)]
pub use link::Loss;
#[doc(hidden)]
pub use link::OneWayId;
#[doc(hidden)]
pub use link::ParseTraceContextError;
#[doc(hidden)]
pub use link::Receive;
#[doc(hidden)]
pub use link::Refused;
#[doc(hidden)]
pub use link::Respond;
#[doc(hidden)]
pub use link::Retry;
#[doc(hidden)]
pub use link::TraceContext;
#[doc(hidden)]
pub use link::Transmit;
#[doc(hidden)]
pub use link::Undeliverable;
#[doc(hidden)]
pub use link::Wanted;
#[doc(hidden)]
pub use log::Append;
#[doc(hidden)]
pub use log::ForgetEntries;
#[doc(hidden)]
pub use log::Identify;
#[doc(hidden)]
pub use log::Identity;
#[doc(hidden)]
pub use log::Line;
#[doc(hidden)]
pub use log::LinePage;
#[doc(hidden)]
pub use log::Lines;
#[doc(hidden)]
pub use log::LogApi;
#[doc(hidden)]
pub use log::Logged;
#[doc(hidden)]
pub use log::Read;
#[doc(hidden)]
pub use log::Unsettled;
#[doc(hidden)]
pub use log::Waiting;
#[doc(hidden)]
pub use reminder::LocalSetReminder;
#[doc(hidden)]
pub use reminder::ReminderName;
#[doc(hidden)]
pub use reminder::Schedule;
#[doc(hidden)]
pub use reminder::SetReminder;
#[doc(hidden)]
pub use reminder::SetReminderApi;
#[doc(hidden)]
pub use reminder::Start;
#[doc(hidden)]
pub use reminder::Stop;
#[doc(hidden)]
pub use spawn::Spawn;
#[doc(hidden)]
pub use spawn::SpawnApi;
#[doc(hidden)]
pub use store::Clear;
#[doc(hidden)]
pub use store::Conflict;
#[doc(hidden)]
pub use store::ETag;
#[doc(hidden)]
pub use store::Load;
#[doc(hidden)]
pub use store::Save;
#[doc(hidden)]
pub use store::Saved;
#[doc(hidden)]
pub use store::Scan;
#[doc(hidden)]
pub use store::ScanApi;
#[doc(hidden)]
pub use store::ScanCursor;
#[doc(hidden)]
pub use store::ScanPage;
#[doc(hidden)]
pub use store::StoreApi;
#[doc(hidden)]
pub use topic::Delist;
#[doc(hidden)]
pub use topic::Delivery;
#[doc(hidden)]
pub use topic::Enlist;
#[doc(hidden)]
pub use topic::LocalSubscriptions;
#[doc(hidden)]
pub use topic::Publish;
#[doc(hidden)]
pub use topic::Roster;
#[doc(hidden)]
pub use topic::StreamApi;
#[doc(hidden)]
pub use topic::Subscribe;
#[doc(hidden)]
pub use topic::SubscriberType;
#[doc(hidden)]
pub use topic::SubscribersApi;
#[doc(hidden)]
pub use topic::Subscriptions;
#[doc(hidden)]
pub use topic::Topic;
#[doc(hidden)]
pub use topic::TopicApi;
#[doc(hidden)]
pub use topic::Unsubscribe;

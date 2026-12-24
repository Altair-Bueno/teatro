//! Reading the time.
//!
//! A handler reads the clock of its silo through its context. This is no
//! message, so it costs a function call and does not wait.
//!
//! ```
//! # use teatro::LocalDispatch;
//! # use teatro::grain::{Grain, Virtual};
//! # use teatro::placement::Anywhere;
//! # #[teatro::interface(name = "doc.door", version = 1, key = u8, placement = Anywhere)]
//! # pub trait DoorApi {
//! #     fn open();
//! # }
//! # impl Grain for Door { type Interface = DoorApi; type Error = NoReply; }
//! # impl Virtual for Door {}
//! use std::time::SystemTime;
//!
//! use teatro::grain::LocalHandle;
//! use teatro::messaging::NoReply;
//! use teatro::time::Clock;
//!
//! #[derive(Default, LocalDispatch)]
//! pub struct Door {
//!     opened: Option<SystemTime>,
//! }
//!
//! impl<C: Clock<Instant = SystemTime>> LocalHandle<Open, C> for Door {
//!     async fn handle(&mut self, _: Open, cx: &mut C) -> Result<(), NoReply> {
//!         self.opened = Some(cx.now());
//!         Ok(())
//!     }
//! }
//! ```
//!
//! The silo picks the clock, by implementing [`Clock`] itself: the wall clock
//! in the cloud, for example, or a counter of ticks on a microcontroller that
//! does not know the time of day. A grain that needs a certain one says so in
//! its bound, as above, and cannot be hosted on a silo with another.
//!
//! To be woken later, set a reminder, with `teatro::system::reminder`.

/// Context: read the clock of the silo.
///
/// A silo that implements it offers it to its grains. See the
/// [module](crate::time) for an example.
pub trait Clock {
    /// A point in time on this clock. Bound it if your grain needs a certain
    /// type.
    type Instant: Copy + Ord;

    /// The time now.
    fn now(&self) -> Self::Instant;
}

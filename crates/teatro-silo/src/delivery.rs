//! Queueing requests into mailboxes, waiting for room while they are full,
//! as futures that stay on one thread or that may move between threads.

use core::marker::PhantomData;

mod grain;
mod hand_on;
mod leave;
mod link;
mod loss;
mod mailbox;
mod message;
mod persistent;
mod place;
mod times;
mod turn;
mod unrouted;

pub(crate) use grain::Refusal;
pub(crate) use link::Handed;
pub(crate) use loss::give_up;
pub(crate) use loss::give_up_queued;
pub(crate) use loss::given_up;
pub(crate) use loss::refuse;
pub(crate) use loss::refused;
pub(crate) use loss::report;
pub(crate) use loss::took;
pub(crate) use place::Place;
pub(crate) use place::give_back;
pub(crate) use times::Need;
pub(crate) use times::Patience;
pub(crate) use times::Times;
pub(crate) use times::Whereabouts;
pub(crate) use times::confirmed_by;
pub(crate) use times::until;
pub(crate) use times::wait_out;
pub(crate) use turn::Turn;
pub(crate) use turn::nudge;

/// Delivery whose futures stay on the current thread when `F` is
/// [`Local`](crate::flavor::Local), or may move between threads when it is [`Shared`](crate::flavor::Shared).
pub(crate) struct Delivery<F>(PhantomData<F>);

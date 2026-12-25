//! Work that holds its thread, such as hashing, or reading a file.
//!
//! Read this to write a grain or a binding that runs such work. To have some
//! run, call `blocking` of
//! [`LocalBlocking`](teatro_core::messaging::LocalBlocking), and host the pool
//! that teatro-silo makes with `local::blocking` or `shared::blocking`: a silo
//! hands the work to the pinned grain that serves [`BlockingApi`].
//!
//! # What such a grain must do
//!
//! - Run each [`Work`] once, and reply with the [`Worked`] it gives. Fail the
//!   turn when the work panicked and the executor caught that.
//! - Keep the turn until the work ended, so that a drain of the silo waits for
//!   it.
//! - Bound how much runs at once.

use alloc::boxed::Box;
use core::any::Any;
use core::fmt;

use teatro_core::Message;
use teatro_core::SiloOnly;

/// Runs work that holds its thread, away from the grains where the executor
/// can.
///
/// See [what such a grain must do](crate::blocking#what-such-a-grain-must-do).
#[teatro_macros::interface(
    crate = ::teatro_core,
    name = "_teatro.blocking",
    version = 1,
    key = (),
    placement = SiloOnly,
)]
pub trait BlockingApi {
    #[accepts]
    #[silo_only]
    fn run(_: Run);
}

/// Run the work, and reply with its value.
#[derive(Debug)]
pub struct Run(pub Work);

impl Message for Run {
    const NAME: &'static str = "_teatro.blocking.run";
    type Reply = Worked;
}

/// A closure that may hold its thread, to be run once on any thread.
pub struct Work(Box<dyn FnOnce() -> Worked + Send>);

impl Work {
    /// The work that `work` does.
    pub fn new<T, W>(work: W) -> Self
    where
        T: Send + 'static,
        W: FnOnce() -> T + Send + 'static,
    {
        Self(Box::new(move || Worked(Box::new(work()))))
    }

    /// Do the work on this thread, holding it until the work ended.
    #[must_use = "the value is what the work was for"]
    pub fn run(self) -> Worked {
        (self.0)()
    }
}

impl fmt::Debug for Work {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("Work")
    }
}

/// The value that some [`Work`] gave.
pub struct Worked(Box<dyn Any + Send>);

impl Worked {
    /// The value, if it is a `T`.
    ///
    /// # Errors
    ///
    /// Hands `self` back when the value is of another type.
    pub fn downcast<T: 'static>(self) -> Result<T, Self> {
        self.0.downcast().map(|value| *value).map_err(Self)
    }
}

impl fmt::Debug for Worked {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("Worked")
    }
}

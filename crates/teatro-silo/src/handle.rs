//! The engine's handles of a silo: one that keeps it, and one for what waits.

use core::fmt;
use core::ops::Deref;

use derive_where::derive_where;

use crate::binding::Silo;

/// A handle of a running silo, which it lends as `&S`.
///
/// What runs on a silo holds one. Clone it only to keep the silo in a new task
/// or value.
#[derive_where(Clone)]
pub struct Held<S: Silo>(&'static S);

impl<S: Silo> fmt::Debug for Held<S> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("Held")
    }
}

impl<S: Silo> Deref for Held<S> {
    type Target = S;

    fn deref(&self) -> &S {
        self.0
    }
}

impl<S: Silo> Held<S> {
    /// The handle of a silo that came in as a `&'static S`.
    #[doc(hidden)]
    #[must_use]
    pub const fn of(silo: &'static S) -> Self {
        Self(silo)
    }

    /// The silo, for what still takes a `&'static S`.
    #[doc(hidden)]
    #[must_use]
    pub const fn leaked(&self) -> &'static S {
        self.0
    }

    /// The handle for what may wait, unread or not yet polled.
    pub(crate) fn waiting(&self) -> Waiting<S> {
        Waiting(self.clone())
    }
}

/// A handle of a silo for what can wait in a queue, such as a job or the sink
/// of a message: to use the silo, [`hold`](Self::hold) it first.
#[derive_where(Clone)]
pub(crate) struct Waiting<S: Silo>(Held<S>);

impl<S: Silo> Waiting<S> {
    /// The silo, unless it is gone. What waited for it then ends.
    #[expect(clippy::unnecessary_wraps, reason = "a silo is never gone yet")]
    pub(crate) fn hold(&self) -> Option<Held<S>> {
        Some(self.0.clone())
    }
}

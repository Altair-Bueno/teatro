//! The engine's handles of a silo: one that keeps it, and one for what waits.

use core::fmt;
use core::ops::Deref;

use derive_where::derive_where;

use crate::binding::Binding;
use crate::binding::Handles;
use crate::binding::Silo;

/// What counts the handles of silo `S`.
type HandlesOf<S> = <<S as Silo>::Binding as Binding>::Handles;

/// A handle of a silo, which lends it as `&S`.
///
/// [`Running::handle`](crate::lifecycle::Running::handle) gives one to code
/// outside a grain, and [`Cx::silo_handle`](crate::silo::Cx::silo_handle) one to a
/// turn. What serves the silo from outside, such as a listener, takes one by
/// value, and a [`Client`](crate::silo::Client) is made from one.
///
/// Clone it only to keep the silo in a new task or value.
#[derive_where(Clone)]
pub struct SiloHandle<S: Silo>(<HandlesOf<S> as Handles>::Ref<S>);

impl<S: Silo> fmt::Debug for SiloHandle<S> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("SiloHandle")
    }
}

impl<S: Silo> Deref for SiloHandle<S> {
    type Target = S;

    fn deref(&self) -> &S {
        &self.0
    }
}

impl<S: Silo> SiloHandle<S> {
    /// The first handle of `silo`.
    pub(crate) fn share(silo: S) -> Self {
        Self(HandlesOf::<S>::share(silo))
    }

    /// The handle for what may wait, unread or not yet polled.
    pub(crate) fn waiting(&self) -> Waiting<S> {
        Waiting(HandlesOf::<S>::weaken(&self.0))
    }
}

/// A handle of a silo for what can wait in a queue, such as a job or the sink
/// of a message, which does not keep the silo: to use the silo,
/// [`hold`](Self::hold) it first.
#[derive_where(Clone)]
pub(crate) struct Waiting<S: Silo>(<HandlesOf<S> as Handles>::Weak<S>);

impl<S: Silo> Waiting<S> {
    /// The silo, unless it is gone. What waited for it then ends.
    pub(crate) fn hold(&self) -> Option<SiloHandle<S>> {
        HandlesOf::<S>::upgrade(&self.0).map(SiloHandle)
    }
}

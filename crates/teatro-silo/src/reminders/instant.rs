//! The clock a table is kept on.

use core::time::Duration;

use crate::binding::Binding;

/// An instant on the clock a reminder grain's table is kept on: the time
/// since the Unix epoch when its store outlives the silo, and the
/// binding's monotonic clock otherwise. The silo's clock sleeps on the
/// monotonic one, so the two are not to be mixed.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
#[cfg_attr(feature = "serde", serde(transparent))]
pub(crate) struct TableTime(Duration);

impl TableTime {
    /// Now, for a table whose store `outlives_silo` or not; `None` when
    /// it does and `binding` does not know the time since the epoch.
    pub(crate) fn now(binding: &impl Binding, outlives_silo: bool) -> Option<Self> {
        if outlives_silo {
            binding.since_epoch().map(Self)
        } else {
            Some(Self(binding.now()))
        }
    }

    pub(super) fn after(self, wait: Duration) -> Option<Self> {
        self.0.checked_add(wait).map(Self)
    }

    pub(crate) fn saturating_after(self, wait: Duration) -> Self {
        Self(self.0.saturating_add(wait))
    }

    pub(super) fn before(self, wait: Duration) -> Self {
        Self(self.0.saturating_sub(wait))
    }

    /// How long after `earlier` this is; zero when it is not after it.
    pub(super) fn since(self, earlier: Self) -> Duration {
        self.0.saturating_sub(earlier.0)
    }

    pub(super) fn nanos(self) -> u64 {
        u64::try_from(self.0.as_nanos()).unwrap_or(u64::MAX)
    }

    /// The instant `since_start` after the start of a test's clock.
    #[cfg(test)]
    pub(crate) const fn at(since_start: Duration) -> Self {
        Self(since_start)
    }
}

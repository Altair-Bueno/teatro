#![expect(
    clippy::redundant_pub_crate,
    reason = "rustc's unreachable_pub asks for pub(crate) on crate-internal items"
)]

use embassy_sync::blocking_mutex::raw::NoopRawMutex;
use embassy_sync::channel::Channel;

/// A value that several parties change, each in its turn: the only value of a
/// channel of one, which lends it out.
pub(crate) struct Lent<V>(Channel<NoopRawMutex, V, 1>);

impl<V> Lent<V> {
    pub(crate) fn new(value: V) -> Self {
        let channel = Channel::new();
        let _empty_until_now = channel.try_send(value);
        Self(channel)
    }

    /// Changes the value.
    ///
    /// Cloning, waking and dropping a waker run foreign code, which may come
    /// back here, so `change` does none of these: it hands out the wakers it
    /// takes, for after the value is back. `None` when it did come back here.
    pub(crate) fn with<R>(&self, change: impl FnOnce(&mut V) -> R) -> Option<R> {
        let mut value = self.0.try_receive().ok()?;
        let changed = change(&mut value);
        let _just_taken_from_there = self.0.try_send(value);
        Some(changed)
    }
}

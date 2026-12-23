use alloc::vec::Vec;

/// Identity of a persistent channel: of its log, not of the silo that reads
/// it.
///
/// A log keeps it for as long as its positions go on. One created anew, or
/// restored from a backup, takes a new one, as its positions would otherwise
/// count as [`Settled`] and its messages be dropped.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
pub struct ChannelId([u8; 16]);

impl ChannelId {
    /// The channel known by `bytes`, drawn at random when its log was
    /// created.
    #[must_use]
    pub const fn from_bytes(bytes: [u8; 16]) -> Self {
        Self(bytes)
    }

    /// What [`from_bytes`](Self::from_bytes) made this from.
    #[must_use]
    pub const fn to_bytes(self) -> [u8; 16] {
        self.0
    }
}

/// Which messages of persistent channels a grain settled: for each channel,
/// the highest position whose turn is part of the grain's state.
///
/// A [`Virtual`](crate::Virtual) grain that takes messages from persistent
/// channels keeps one in its state and hands it out in
/// [`Virtual::settled`](crate::Virtual::settled). The runtime keeps it up to
/// date, so whatever saves the grain saves both together, and each message
/// takes effect once: one that comes again is recognised, and one whose turn
/// was not saved runs again from the state before it.
///
/// It grows by one position for each channel that ever sent to the grain, and
/// allocates nothing before the first. In a grain stored before it had one,
/// the field needs a default, such as `#[serde(default)]`, in a codec that can
/// tell that a field is missing.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
pub struct Settled(Vec<(ChannelId, u64)>);

impl Settled {
    /// Nothing settled yet.
    #[must_use]
    pub const fn new() -> Self {
        Self(Vec::new())
    }

    /// Whether no channel sent anything that was settled.
    #[must_use]
    pub const fn is_empty(&self) -> bool {
        self.0.is_empty()
    }

    /// The highest position of `channel` that is settled: so is every one
    /// before it.
    #[must_use]
    pub fn position(&self, channel: ChannelId) -> Option<u64> {
        self.0
            .iter()
            .find(|(settled, _)| *settled == channel)
            .map(|(_, position)| *position)
    }

    /// Settle every message of `channel` up to `position`, for runtimes. One
    /// that is settled already stays so.
    pub fn settle(&mut self, channel: ChannelId, position: u64) {
        match self.0.iter_mut().find(|(settled, _)| *settled == channel) {
            Some((_, settled)) => *settled = position.max(*settled),
            None => self.0.push((channel, position)),
        }
    }
}

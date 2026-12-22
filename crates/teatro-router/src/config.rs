use core::num::NonZeroU16;
use core::time::Duration;

use teatro::system::DEFAULT_FRAME_LIMIT;
use teatro_silo::Capacity;
use teatro_silo::FrameSize;

/// Settings of a border's router core: how its sessions are spread and
/// bounded, how long they last, and how long plugs may take.
#[derive(Debug, Clone, Copy, PartialEq, Eq, bon::Builder)]
pub struct RouterConfig {
    /// How many session shards the border silo pins, keyed `0..n`. A
    /// session goes to the shard [`shard_of`](crate::shard_of) its key.
    #[builder(default = NonZeroU16::MIN.saturating_add(3))]
    pub session_shards: NonZeroU16,
    /// Sessions one shard keeps. A shard that is full drops the sessions
    /// that closed or idled first, and refuses new ones if that frees none.
    #[builder(default = Capacity::from_const(4096))]
    pub sessions_per_shard: Capacity,
    /// Calls and one-way messages of one session admitted and not yet
    /// answered. Beyond it, the session's new ones are refused as busy.
    #[builder(default = Capacity::from_const(64))]
    pub pending_per_session: Capacity,
    /// Frames of one session held while its credentials are being
    /// authenticated. Beyond it, they are refused as busy.
    #[builder(default = Capacity::from_const(16))]
    pub admission_backlog: Capacity,
    /// Frames of one session held while the authorisation plug decides
    /// about one message. Beyond it, they are refused as busy.
    #[builder(default = Capacity::from_const(16))]
    pub decision_backlog: Capacity,
    /// The longest identity a subject may have, in bytes. A longer one is
    /// refused as unauthenticated.
    #[builder(default = 256)]
    pub max_identity_len: usize,
    /// How long a plug may take to answer. One that takes longer, or
    /// answers no reply, has refused.
    #[builder(default = Duration::from_secs(5))]
    pub plug_timeout: Duration,
    /// How long a session stays open after its subject's
    /// [`renew_after`](crate::Subject::renew_after) passed without a
    /// refresh. Then it closes: messages it admitted are still answered,
    /// new ones are refused.
    #[builder(default = Duration::ZERO)]
    pub refresh_grace: Duration,
    /// How long a session that admitted nothing stays known to its shard.
    /// Shards drop idle and closed sessions at most this often, on the
    /// first turn after the period passed.
    #[builder(default = Duration::from_mins(5))]
    pub session_idle: Duration,
    /// Whether a plug may answer [`Cache::Ask`](crate::Cache::Ask) and be
    /// asked about every message. When `false`, such an answer denies.
    #[builder(default = false)]
    pub per_message_decisions: bool,
    /// How large an encoded reply of a proxied call may be, and the size of
    /// the first buffer tried for it. A longer reply is answered as no
    /// reply.
    #[builder(default = FrameSize { first: 256, limit: DEFAULT_FRAME_LIMIT })]
    pub reply_size: FrameSize,
}

impl Default for RouterConfig {
    fn default() -> Self {
        Self::builder().build()
    }
}

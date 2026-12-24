use core::num::NonZeroU16;
use core::time::Duration;

use teatro::system::DEFAULT_FRAME_LIMIT;
use teatro_silo::Capacity;
use teatro_silo::FrameSize;

/// Settings of a border's router core: how its sessions are spread and
/// bounded, how long they last, and how long plugs may take.
#[derive(Debug, Clone, Copy, PartialEq, Eq, bon::Builder)]
pub struct RouterConfig {
    /// How many session shards the border silo pins, keyed `0..n`. Default 4. A
    /// session goes to the shard [`shard_of`](crate::front::shard_of) its key.
    #[builder(default = NonZeroU16::MIN.saturating_add(3))]
    pub session_shards: NonZeroU16,
    /// Authenticated sessions one shard keeps. Default 4096. One that closed or
    /// expired still counts until the messages it admitted are answered, so a
    /// shard never has more unanswered than this times
    /// [`pending_per_session`](Self::pending_per_session), plus
    /// [`decision_backlog`](Self::decision_backlog) per session where people
    /// confirm messages. When the shard is full, it drops the sessions that
    /// expired or idled, and refuses the new one if that frees no place.
    #[builder(default = Capacity::from_const(4096))]
    pub sessions_per_shard: Capacity,
    /// Sessions one shard authenticates at once, apart from
    /// [`sessions_per_shard`](Self::sessions_per_shard), so peers who never
    /// authenticate take none from those who did. Default 256. When all are
    /// taken, a new session takes the place of the oldest one, if that began at
    /// least [`authenticating_yields_after`](Self::authenticating_yields_after)
    /// ago. **There is no bound per source**: see [limits](crate::border#limits).
    #[builder(default = Capacity::from_const(256))]
    pub authenticating_per_shard: Capacity,
    /// How long a session may be authenticated before it has to yield its place
    /// to a new one when all are taken. Default 500 ms. Set it above what the
    /// authentication plug usually takes, or a rush pushes out peers about to
    /// be accepted. A session that yields has the frames it held refused as
    /// busy. While places are free, only [`plug_timeout`](Self::plug_timeout)
    /// ends an authentication.
    #[builder(default = Duration::from_millis(500))]
    pub authenticating_yields_after: Duration,
    /// Calls and one-way messages of one session admitted and not yet answered.
    /// Default 64. A message that a person confirmed is served beyond it, even
    /// if others took the room meanwhile. A session opened again under the key
    /// of one that ended starts with those that one has unanswered.
    #[builder(default = Capacity::from_const(64))]
    pub pending_per_session: Capacity,
    /// Frames of one session held while its credentials are authenticated, for
    /// the first time or [again](Self::reauthenticate_every). Default 64, as many
    /// as the one-way messages a silo outside sends at once
    /// ([`ClusterConfig::in_flight`](teatro_silo::ClusterConfig::in_flight)).
    /// `in_flight` does not bound calls: a peer that starts more on a new
    /// session has some refused.
    #[builder(default = Capacity::from_const(64))]
    pub admission_backlog: Capacity,
    /// Frames of one session held while the authorisation plug decides, about
    /// one message type or, under
    /// [`Decision::AskEach`](crate::authorize::Decision::AskEach), about each.
    /// Default 64, for the reason given at
    /// [`admission_backlog`](Self::admission_backlog).
    #[builder(default = Capacity::from_const(64))]
    pub decision_backlog: Capacity,
    /// The longest identity a subject may have, in bytes. Default 256. A longer
    /// one is refused as unauthenticated.
    #[builder(default = 256)]
    pub max_identity_len: usize,
    /// How long a plug may take to answer. Default 5 s. One that takes longer,
    /// or gives no reply, has refused. A question a person may be asked about
    /// has [longer](Self::person_timeout), but no longer than this once the silo
    /// drains.
    #[builder(default = Duration::from_secs(5))]
    pub plug_timeout: Duration,
    /// How long the authorisation plug may take when
    /// [`Context::interactive`](crate::authorize::Context::interactive) lets it
    /// ask a person. Default 30 s. Then the message is refused as
    /// [denied](crate::front::Refusal::Denied), or as
    /// [challenged](crate::front::Refusal::Challenged) if the session's
    /// credentials expired meanwhile. The silo's
    /// [`response_timeout`](teatro_silo::SiloConfig::response_timeout), 30 s too,
    /// also ends that question, so raise both. Expiry does not end the wait by
    /// itself: the router finds it out when the answer or another message
    /// comes.
    #[builder(default = Duration::from_secs(30))]
    pub person_timeout: Duration,
    /// How long a session stays open after its subject's
    /// [`renew_after`](crate::authenticate::Subject::renew_after) passed without a
    /// refresh. Default zero. One that has to
    /// [authenticate again](Self::reauthenticate_every) meanwhile closes at
    /// once.
    #[builder(default = Duration::ZERO)]
    pub refresh_grace: Duration,
    /// How long a session goes by one answer of the authentication plug.
    /// Default 5 minutes. With `None` only
    /// [`reauthenticate`](crate::border::reauthenticate) and the end of the
    /// credentials cut a peer off that keeps sending: see
    /// [cutting a peer off](crate::border#cutting-a-peer-off).
    #[builder(required, default = Some(Duration::from_mins(5)))]
    pub reauthenticate_every: Option<Duration>,
    /// How long a session that admitted nothing stays known to its shard.
    /// Default 5 minutes. Shards drop idle and closed sessions at most this
    /// often.
    #[builder(default = Duration::from_mins(5))]
    pub session_idle: Duration,
    /// The limit of an encoded reply of a proxied call, and the size of the
    /// first buffer tried for it. Default the frame limit, and 256 bytes. A
    /// longer reply is answered as no reply.
    #[builder(default = FrameSize { first: 256, limit: DEFAULT_FRAME_LIMIT })]
    pub reply_size: FrameSize,
}

impl Default for RouterConfig {
    fn default() -> Self {
        Self::builder().build()
    }
}

/// Settings of a [`LocalBorder`](crate::local::LocalBorder).
#[derive(Debug, Clone, PartialEq, Eq, bon::Builder)]
pub struct LocalBorderConfig {
    /// Frames of all peers together taken and not yet answered. Default 256.
    /// More are refused as busy. The plugs' timeout and the silo's response
    /// timeout give each place back.
    #[builder(default = Capacity::from_const(256))]
    pub open_frames: Capacity,
    /// How long each plug may take to answer about one frame. Default 5 s.
    #[builder(default = Duration::from_secs(5))]
    pub plug_timeout: Duration,
    /// The limit of an encoded reply, and the size of the first buffer tried
    /// for it. Default the frame limit, and 256 bytes. A longer reply is
    /// answered as no reply.
    #[builder(default = FrameSize { first: 256, limit: DEFAULT_FRAME_LIMIT })]
    pub reply_size: FrameSize,
}

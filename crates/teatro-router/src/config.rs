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
    /// session goes to the shard [`shard_of`](crate::front::shard_of) its key.
    #[builder(default = NonZeroU16::MIN.saturating_add(3))]
    pub session_shards: NonZeroU16,
    /// Authenticated sessions one shard keeps. One that closed or expired
    /// still counts until the messages it admitted are answered, so a shard
    /// never has more than `sessions_per_shard` times
    /// [`pending_per_session`](Self::pending_per_session) of them
    /// unanswered, or, where people confirm messages, times the sum of that and
    /// [`decision_backlog`](Self::decision_backlog). When a session is authenticated and the shard is full, the
    /// shard drops the sessions that expired or idled, and refuses the new
    /// one's frames as busy if that frees no place.
    #[builder(default = Capacity::from_const(4096))]
    pub sessions_per_shard: Capacity,
    /// Sessions one shard authenticates at once, apart from
    /// [`sessions_per_shard`](Self::sessions_per_shard), so that peers who
    /// never authenticate take no room from those who did. When that many
    /// are being authenticated, a new session takes the place of the one
    /// that began first, if that was at least
    /// [`authenticating_yields_after`](Self::authenticating_yields_after)
    /// ago, and is refused as busy otherwise.
    ///
    /// There is no bound per source, as only the border binding knows where
    /// a peer comes from. Peers who open sessions faster than about
    /// `authenticating_per_shard / authenticating_yields_after` on a shard,
    /// 512 a second by default, can keep others from authenticating there
    /// for as long as they keep it up. A binding that faces such peers has
    /// to limit each source itself.
    #[builder(default = Capacity::from_const(256))]
    pub authenticating_per_shard: Capacity,
    /// How long a session may be authenticated before it has to yield its
    /// place to a new one, when
    /// [`authenticating_per_shard`](Self::authenticating_per_shard) is
    /// reached; the frames it held are then refused as busy. While places
    /// are free, only [`plug_timeout`](Self::plug_timeout) ends it. Set it
    /// above what the authentication plug usually takes: below that, a rush
    /// of new sessions pushes out peers about to be accepted.
    #[builder(default = Duration::from_millis(500))]
    pub authenticating_yields_after: Duration,
    /// Calls and one-way messages of one session admitted and not yet
    /// answered. Beyond it, the session's new ones are refused as busy. A
    /// session opened again under the key of one that ended starts with those
    /// that one still has unanswered.
    ///
    /// No person is asked about a message beyond it, but one that a person
    /// confirmed is served even if others took the room meanwhile. So a session
    /// may have up to [`decision_backlog`](Self::decision_backlog) more
    /// unanswered.
    #[builder(default = Capacity::from_const(64))]
    pub pending_per_session: Capacity,
    /// Frames of one session held while its credentials are being
    /// authenticated, for the first time or
    /// [again](Self::reauthenticate_every). Beyond it, they are refused as busy. By default as many
    /// as the one-way messages a silo outside sends at once
    /// ([`ClusterConfig::in_flight`](teatro_silo::ClusterConfig::in_flight)), so
    /// that its first ones are not. `in_flight` does not bound calls: a peer
    /// that starts more than this at once on a new session has some refused.
    #[builder(default = Capacity::from_const(64))]
    pub admission_backlog: Capacity,
    /// Frames of one session held while the authorisation plug decides: those
    /// of one message type while it decides about the type, and those of all
    /// types that each wait for a decision about them alone, as
    /// [`Decision::AskEach`](crate::authorize::Decision::AskEach) asks, also when a
    /// person is asked about them. Beyond it,
    /// they are refused as busy. By default as
    /// many as [`admission_backlog`](Self::admission_backlog), for the same
    /// reason.
    #[builder(default = Capacity::from_const(64))]
    pub decision_backlog: Capacity,
    /// The longest identity a subject may have, in bytes. A longer one is
    /// refused as unauthenticated.
    #[builder(default = 256)]
    pub max_identity_len: usize,
    /// How long a plug may take to answer. One that takes longer, or
    /// answers no reply, has refused. Only a question that a person may be
    /// asked about has [longer](Self::person_timeout). Once the silo
    /// drains, that ends after this time at the latest, too.
    #[builder(default = Duration::from_secs(5))]
    pub plug_timeout: Duration,
    /// How long the authorisation plug may take to answer a question that it
    /// may ask a person about, as
    /// [`Context::interactive`](crate::authorize::Context::interactive) says. After
    /// that the message is refused as [denied](crate::front::Refusal::Denied), or as
    /// [challenged](crate::front::Refusal::Challenged) if the credentials of the
    /// session expired meanwhile. That they expired does not end the wait by
    /// itself: the router finds it out when the answer or another message
    /// comes.
    ///
    /// The silo's
    /// [`response_timeout`](teatro_silo::SiloConfig::response_timeout), 30
    /// seconds by default too, ends that question as it does any call, so a
    /// longer limit counts only if that is raised as well.
    #[builder(default = Duration::from_secs(30))]
    pub person_timeout: Duration,
    /// How long a session stays open after its subject's
    /// [`renew_after`](crate::authenticate::Subject::renew_after) passed without a
    /// refresh. Then it closes: messages it admitted are still answered,
    /// new ones are refused. A session that has to
    /// [authenticate again](Self::reauthenticate_every) meanwhile closes at
    /// once, as the plug refuses credentials that expired.
    #[builder(default = Duration::ZERO)]
    pub refresh_grace: Duration,
    /// How long a session goes by one answer of the authentication plug,
    /// counted from when the plug was asked. Its first frame after that
    /// brings the credentials the session authenticates again with, and
    /// waits for the plug as the first frame of a new session does. If the
    /// plug refuses them or does not answer, the session closes.
    ///
    /// So a peer whose rights an operator took away, in what the plugs of
    /// this silo read, keeps them no longer than this, even when nobody
    /// calls [`reauthenticate`](crate::border::reauthenticate) or that fails: no
    /// frame that reaches its shard later is admitted by what a plug said
    /// before. A frame that came sooner, and waits for the authorisation
    /// plug, is still admitted by its answer if no later frame has the
    /// session authenticate again first: up to
    /// [`plug_timeout`](Self::plug_timeout) later for each question, and up to
    /// [`person_timeout`](Self::person_timeout) later when a person is asked.
    /// That is why it is on by default. The cost is one question to
    /// the authentication plug per session and period, and one to the
    /// authorisation plug for each message type the session uses, both only
    /// while it sends. A plug that answers
    /// [`Decision::AskEach`](crate::authorize::Decision::AskEach) is asked about each
    /// message anyway. With `None` only [`reauthenticate`](crate::border::reauthenticate)
    /// and the end of the credentials cut a peer off that keeps sending.
    ///
    /// Set it well above what both plugs take to answer. Below that, a
    /// session that sends all the time is asked about again before its
    /// frames had their decision.
    #[builder(required, default = Some(Duration::from_mins(5)))]
    pub reauthenticate_every: Option<Duration>,
    /// How long a session that admitted nothing stays known to its shard.
    /// Shards drop idle and closed sessions at most this often, on the
    /// first turn after the period passed.
    #[builder(default = Duration::from_mins(5))]
    pub session_idle: Duration,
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

/// Settings of a [`LocalBorder`](crate::local::LocalBorder).
#[derive(Debug, Clone, PartialEq, Eq, bon::Builder)]
pub struct LocalBorderConfig {
    /// Frames of all peers together that were taken and are not answered yet.
    /// Beyond it, they are refused as busy. A frame holds its place while the
    /// two plugs are asked, each for at most
    /// [`plug_timeout`](Self::plug_timeout), and while the message is proxied,
    /// which the silo's
    /// [`response_timeout`](teatro_silo::SiloConfig::response_timeout) ends.
    /// So its place comes back.
    #[builder(default = Capacity::from_const(256))]
    pub open_frames: Capacity,
    /// How long the authentication plug, and then the authorisation plug, may
    /// take to answer about one frame, as
    /// [`RouterConfig::plug_timeout`](crate::border::RouterConfig::plug_timeout).
    #[builder(default = Duration::from_secs(5))]
    pub plug_timeout: Duration,
    /// How large an encoded reply may be, and the size of the first buffer
    /// tried for it. A longer reply is answered as no reply.
    #[builder(default = FrameSize { first: 256, limit: DEFAULT_FRAME_LIMIT })]
    pub reply_size: FrameSize,
}

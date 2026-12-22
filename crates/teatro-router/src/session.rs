use alloc::boxed::Box;
use alloc::sync::Arc;
use alloc::vec::Vec;
use core::convert::Infallible;
use core::fmt;
use core::future::Future;
use core::future::ready;
use core::num::NonZeroU16;
use core::pin::pin;
use core::time::Duration;

use futures_util::future::Either;
use futures_util::future::select;
use hashbrown::HashMap;
use hashbrown::HashSet;
use teatro::Activation as _;
use teatro::Dispatch;
use teatro::Grain;
use teatro::GrainId;
use teatro::Handle;
use teatro::Message;
use teatro::Pinned;
use teatro::runtime::Fingerprint;
use teatro::system::Frame;
use teatro::system::Kind;
use teatro_silo::Binding;
use teatro_silo::Capacity;
use teatro_silo::Channels;
use teatro_silo::Cx;
use teatro_silo::SendTask;
use teatro_silo::Silo;
use teatro_silo::Spawn;

use crate::authorize::Action;
use crate::authorize::AuthorizeApi;
use crate::authorize::Cache;
use crate::authorize::Context;
use crate::authorize::Decide;
use crate::authorize::Decision;
use crate::authorize::Resource;
use crate::config::RouterConfig;
use crate::exports::Answer;
use crate::exports::ChannelsOf;
use crate::exports::Exports;
use crate::exports::Reach;
use crate::exports::Refusal;
use crate::identity::Authenticate;
use crate::identity::AuthenticateApi;
use crate::identity::Credentials;
use crate::identity::Scheme;
use crate::identity::Subject;

/// The key a border binding chooses for a session: the link to the peer,
/// or a digest of the token for a binding without connections, such as
/// HTTP. Frames under one key share one subject and its grants.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct SessionKey(pub Vec<u8>);

/// The shard among `shards` that keeps the session `session`: the same for
/// every frame of it, and spread evenly over the shards.
#[must_use]
pub fn shard_of(session: &SessionKey, shards: NonZeroU16) -> u16 {
    let hash = session
        .0
        .iter()
        .fold(0xcbf2_9ce4_8422_2325_u64, |hash, byte| {
            (hash ^ u64::from(*byte)).wrapping_mul(0x0100_0000_01b3)
        });
    let shard = hash % u64::from(shards.get());
    u16::try_from(shard).unwrap_or_default()
}

/// A frame read from a peer outside the domain: keys and payloads encoded,
/// and the peer it names opaque, since the router never follows it.
pub type OutsideFrame = Frame<Vec<u8>, Vec<u8>>;

/// The sessions of peers outside the domain, spread over pinned shards the
/// border silo starts with [`sessions`](crate::sessions). A border binding
/// sends each frame it reads to the shard [`shard_of`] the session; every
/// answer comes back on the channel the frame came with.
///
/// `K` is the channels of the silo's binding. The interface is placed
/// [`SiloOnly`](teatro::SiloOnly): its shards are never advertised, and
/// only the bindings of their own silo reach them.
#[teatro::interface(
    name = "teatro.router.sessions",
    version = 1,
    key = u16,
    placement = teatro::SiloOnly,
)]
pub trait SessionsApi<K: Channels> {
    #[accepts]
    #[local]
    fn inbound(_: Inbound<K>);
    #[accepts]
    #[local]
    fn refresh(_: Refresh<K>);
    #[accepts]
    #[local]
    fn close(_: Close);
    #[accepts]
    #[local]
    fn authenticated(_: Authenticated);
    #[accepts]
    #[local]
    fn decided(_: Decided);
    #[accepts]
    #[local]
    fn settled(_: Settled);
}

/// A frame from a peer outside the domain, for its session. The session
/// opens with `credentials` when its shard does not know it yet; frames of
/// a session being opened wait until the authentication plug answered.
///
/// The router takes only calls and one-way messages without a
/// continuation; it refuses every other kind of frame, and never reads the
/// peer a frame names. What became of the frame comes back on `answer`,
/// once.
pub struct Inbound<K: Channels> {
    /// The session the frame belongs to.
    pub session: SessionKey,
    /// What the peer presented, to open the session if it is not open.
    pub credentials: Option<Credentials>,
    /// The frame.
    pub frame: OutsideFrame,
    /// Where its answer goes.
    pub answer: K::Sender<Answer>,
}

impl<K: Channels> fmt::Debug for Inbound<K> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Inbound")
            .field("session", &self.session)
            .field("frame", &self.frame)
            .finish_non_exhaustive()
    }
}

impl<K: Channels> Message for Inbound<K> {
    const NAME: &'static str = "teatro.router.sessions.inbound";
    type Reply = ();
}

/// Replace the subject of an open session with the one `credentials`
/// establish, which must have the same identity. Its decisions are
/// dropped, so narrower grants take effect for every frame admitted after
/// the answer, [`Answer::Taken`], comes back. A refused refresh leaves the
/// session as it was; a session takes one refresh at a time, and refuses
/// another meanwhile as busy.
pub struct Refresh<K: Channels> {
    /// The session.
    pub session: SessionKey,
    /// The fresh credentials.
    pub credentials: Credentials,
    /// Whether the fresh credentials also extend the session: `true` when
    /// the peer goes on under the same session key, as on a connection;
    /// `false` when its old credentials keep naming the session, as a token
    /// does over HTTP. Then the session keeps the earlier of the two
    /// expiries, so the old credentials never outlive their own, and is
    /// kept until then even when idle, so they cannot open it again with
    /// what they granted.
    pub extends: bool,
    /// Where the answer goes.
    pub answer: K::Sender<Answer>,
}

impl<K: Channels> fmt::Debug for Refresh<K> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Refresh")
            .field("session", &self.session)
            .finish_non_exhaustive()
    }
}

impl<K: Channels> Message for Refresh<K> {
    const NAME: &'static str = "teatro.router.sessions.refresh";
    type Reply = ();
}

/// Close a session, as when its peer disconnected: messages it admitted
/// are still answered, frames it held are refused.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Close {
    /// The session.
    pub session: SessionKey,
}

impl Message for Close {
    const NAME: &'static str = "teatro.router.sessions.close";
    type Reply = ();
}

/// What the authentication plug answered for a session; sent by the
/// shard's own task.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Authenticated {
    /// The session.
    pub session: SessionKey,
    /// Which request of the session this answers.
    pub ticket: u64,
    /// The subject, or `None` when the plug refused or did not answer.
    pub subject: Option<Subject>,
}

impl Message for Authenticated {
    const NAME: &'static str = "teatro.router.sessions.authenticated";
    type Reply = ();
}

/// What the authorisation plug decided for a session; sent by the shard's
/// own task.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Decided {
    /// The session.
    pub session: SessionKey,
    /// Which request of the session this answers.
    pub ticket: u64,
    /// The decision: [`Decision::Deny`] when the plug did not answer.
    pub decision: Decision,
}

impl Message for Decided {
    const NAME: &'static str = "teatro.router.sessions.decided";
    type Reply = ();
}

/// A message a session admitted was answered; sent by the shard's own
/// task.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Settled {
    /// The session.
    pub session: SessionKey,
    /// The id the shard minted for the message.
    pub call: u64,
}

impl Message for Settled {
    const NAME: &'static str = "teatro.router.sessions.settled";
    type Reply = ();
}

/// A silo that can be a border: it spawns `Send` tasks and reaches the
/// plugs and its own session shards from them. Every silo on a
/// work-stealing binding that routes [`AuthenticateApi`], [`AuthorizeApi`]
/// and [`SessionsApi`] has it.
pub trait Border:
    Silo<Binding: Spawn + Binding<Sleep: Send>>
    + Reach<AuthenticateApi, Authenticate>
    + Reach<AuthorizeApi, Decide>
    + Reach<SessionsApi<ChannelsOf<Self>>, Authenticated>
    + Reach<SessionsApi<ChannelsOf<Self>>, Decided>
    + Reach<SessionsApi<ChannelsOf<Self>>, Settled>
{
}

impl<S> Border for S where
    S: Silo<Binding: Spawn + Binding<Sleep: Send>>
        + Reach<AuthenticateApi, Authenticate>
        + Reach<AuthorizeApi, Decide>
        + Reach<SessionsApi<ChannelsOf<S>>, Authenticated>
        + Reach<SessionsApi<ChannelsOf<S>>, Decided>
        + Reach<SessionsApi<ChannelsOf<S>>, Settled>
{
}

/// One shard of a border's sessions: the pinned grain behind one key of
/// [`SessionsApi`].
#[derive(Dispatch)]
pub struct Sessions<S: Silo> {
    config: RouterConfig,
    exports: Arc<Exports<S>>,
}

impl<S: Silo> fmt::Debug for Sessions<S> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Sessions")
            .field("config", &self.config)
            .finish_non_exhaustive()
    }
}

impl<S: Silo> Grain for Sessions<S> {
    type Interface = SessionsApi<ChannelsOf<S>>;
    type Error = Infallible;
}

impl<S: Silo> Pinned for Sessions<S> {}

impl<S: Silo> Sessions<S> {
    /// A shard with `config`, proxying what `exports` lists.
    #[must_use]
    pub const fn new(config: RouterConfig, exports: Arc<Exports<S>>) -> Self {
        Self { config, exports }
    }
}

/// The shards of a border's sessions, keyed `0..config.session_shards`,
/// as [`teatro_silo::shared::pin`] takes them.
pub fn sessions<S: Silo>(
    config: RouterConfig,
    exports: &Arc<Exports<S>>,
) -> impl Iterator<Item = (u16, Sessions<S>)> + use<S> {
    let exports = Arc::clone(exports);
    (0..config.session_shards.get())
        .map(move |shard| (shard, Sessions::new(config, Arc::clone(&exports))))
}

macro_rules! handle {
    ($($message:ident$(<$k:ident>)?),*) => {
        $(
            impl<S> Handle<$message$(<$k<S>>)?, Cx<S, SessionsApi<ChannelsOf<S>>>> for Sessions<S>
            where
                S: Border,
                <ChannelsOf<S> as Channels>::Sender<Answer>: Send,
            {
                fn handle(
                    &mut self,
                    _: $message$(<$k<S>>)?,
                    _: &mut Cx<S, SessionsApi<ChannelsOf<S>>>,
                ) -> impl Future<Output = Result<(), Infallible>> + Send {
                    ready(Ok(()))
                }
            }
        )*
    };
}

handle!(
    Inbound<ChannelsOf>,
    Refresh<ChannelsOf>,
    Close,
    Authenticated,
    Decided,
    Settled
);

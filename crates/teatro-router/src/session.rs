use alloc::boxed::Box;
use alloc::sync::Arc;
use alloc::vec::Vec;
use core::convert::Infallible;
use core::fmt;
use core::future::Future;
use core::future::ready;
use core::marker::PhantomData;
use core::num::NonZeroU16;
use core::pin::pin;
use core::time::Duration;

use futures_util::future::Either;
use futures_util::future::join_all;
use futures_util::future::select;
use hashbrown::HashMap;
use hashbrown::HashSet;
use hashbrown::hash_map::Entry;
use teatro::Activation as _;
use teatro::CallError;
use teatro::Dispatch;
use teatro::Grain;
use teatro::GrainId;
use teatro::Handle;
use teatro::Message;
use teatro::Pinned;
use teatro::system::Frame;
use teatro_silo::Binding;
use teatro_silo::Boot;
use teatro_silo::Capacity;
use teatro_silo::Channels;
use teatro_silo::Cx;
use teatro_silo::Host;
use teatro_silo::HostConfig;
use teatro_silo::SendTask;
use teatro_silo::SharedRoute;
use teatro_silo::Silo;
use teatro_silo::Spawn;
use teatro_silo::shared;

use crate::authorize::Action;
use crate::authorize::AuthorizeApi;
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
use crate::exports::Use;
use crate::identity::Authenticate;
use crate::identity::AuthenticateApi;
use crate::identity::Credentials;
use crate::identity::Identity;
use crate::identity::Scheme;
use crate::identity::Subject;
use crate::identity::Vouched;

/// The key a border binding chooses for a session: the link to the peer,
/// or a digest of the token for a binding without connections, such as
/// HTTP. Frames under one key share one subject and its grants.
///
/// The router does not compare the credentials of a later frame with those the
/// session was opened with: it takes whoever sends under the key for the peer
/// it authenticated. So a key has to cover [who vouched](crate::authenticate::Credentials::vouched)
/// and for whom. **Two peers behind one front must never share a key**, such as
/// one named after the link to a bus or a proxy that several of them go
/// through.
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

/// The sessions of peers outside the domain at the border `B`, spread over
/// pinned shards the border silo starts with [`pin_sessions`]. A border binding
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
pub trait SessionsApi<K: Channels, B: 'static> {
    #[accepts]
    #[silo_only]
    fn inbound(_: Inbound<K>);
    #[accepts]
    #[silo_only]
    fn refresh(_: Refresh<K>);
    #[accepts]
    #[silo_only]
    fn close(_: Close);
    #[accepts]
    #[silo_only]
    fn reauthenticate(_: Reauthenticate);
    #[accepts]
    #[silo_only]
    fn reported(_: Reported);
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
    /// What the peer presented, to open the session if it is not open, and
    /// to authenticate it again when it [has to](reauthenticate): a binding
    /// whose frames bring none has the peer cut off then, with
    /// [`Refusal::Closed`], until one does. A frame whose credentials are not
    /// [`replay_protected`](Credentials::replay_protected) is refused, also
    /// when the session is open. Without credentials nothing tells the
    /// router so: leave them out only for a frame a third party cannot
    /// replay.
    pub credentials: Option<Credentials>,
    /// The frame.
    pub frame: OutsideFrame,
    /// Whether the caller waits while a person is asked to confirm the
    /// message, as a D-Bus caller says with
    /// `ALLOW_INTERACTIVE_AUTHORIZATION`. The authorisation plug hears it in
    /// [`Context::interactive`] when it is asked about this message alone, and
    /// then has [`RouterConfig::person_timeout`] to answer.
    ///
    /// Such a message is asked about once. Whatever has the others asked about
    /// again, such as a [`Refresh`] or [`reauthenticate`], has this one refused
    /// as [`Refusal::Challenged`], and so does the end of its session.
    pub interactive: bool,
    /// Where its answer goes.
    pub answer: K::Sender<Answer>,
}

impl<K: Channels> fmt::Debug for Inbound<K> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Inbound")
            .field("session", &self.session)
            .field("frame", &self.frame)
            .field("interactive", &self.interactive)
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
/// the answer, [`Answer::Taken`], comes back. Messages that a person is being
/// [asked about](Inbound::interactive) are refused then. A refused refresh leaves the
/// session as it was. A session asks the plug one thing at a time: it refuses
/// a refresh as busy while another one is under way, or while it
/// [authenticates again](reauthenticate).
pub struct Refresh<K: Channels> {
    /// The session.
    pub session: SessionKey,
    /// The fresh credentials, refused unless they are
    /// [`replay_protected`](Credentials::replay_protected).
    pub credentials: Credentials,
    /// Whether the fresh credentials also extend the session: `true` when
    /// the peer goes on under the same session key, as on a connection, and
    /// its frames bring the fresh credentials from then on, if any; `false`
    /// when its old credentials keep naming the session, as a token
    /// does over HTTP. Then the session admits frames until the earlier of
    /// the two expiries, so the old credentials never outlive their own,
    /// and is kept, refusing, until the old credentials expire, even when
    /// idle, so they cannot open it again with what they granted. For the
    /// same reason it closes, instead of asking the plug about them, when it
    /// has to [authenticate again](reauthenticate).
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
/// are still answered, frames it held are refused. Until those messages are
/// answered, the session keeps its place among the
/// [`sessions_per_shard`](RouterConfig::sessions_per_shard), and they count
/// against a session opened again under its key.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Close {
    /// The session.
    pub session: SessionKey,
}

impl Message for Close {
    const NAME: &'static str = "teatro.router.sessions.close";
    type Reply = ();
}

/// Have sessions of a shard authenticate again before they admit anything
/// more. The reply comes once that holds. Use [`reauthenticate`], which tells
/// every shard of a border.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Reauthenticate {
    /// Every session.
    Everyone,
    /// The sessions of the peer with this identity.
    Peer(Identity),
}

impl Message for Reauthenticate {
    const NAME: &'static str = "teatro.router.sessions.reauthenticate";
    type Reply = ();
}

/// Wakes a shard to read what its own tasks reported, such as the answer of
/// a plug. The shard reads that on every turn, so one that is lost or sent
/// by anyone else changes nothing.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Reported;

impl Message for Reported {
    const NAME: &'static str = "teatro.router.sessions.reported";
    type Reply = ();
}

/// What a task of a shard reports to it, on a channel of the shard's own.
/// Opaque: it is public only so that code calling [`pin_sessions`] on any
/// silo can name the ends of that channel in its bounds.
pub struct Report<K: Channels>(Finding<K>);

impl<K: Channels> fmt::Debug for Report<K> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Report").finish_non_exhaustive()
    }
}

/// What a shard learns apart from its messages.
enum Finding<K: Channels> {
    /// The authentication plug answered request `ticket` of `session`:
    /// `None` when it refused or did not answer.
    Authenticated {
        session: SessionKey,
        ticket: u64,
        subject: Option<Subject>,
    },
    /// The authorisation plug decided request `ticket` of `session`:
    /// `None` when it did not answer.
    Decided {
        session: SessionKey,
        ticket: u64,
        decision: Option<Decision>,
    },
    /// The message `session` admitted as `call` needs its place no more.
    Settled { session: SessionKey, call: u64 },
    /// The answer to a settled message left.
    Answered,
    /// The silo drains, until this sender is dropped. Messages that a person
    /// has to confirm wait until `until`, on the binding's clock.
    Draining {
        until: Duration,
        waiting: K::Sender<Infallible>,
    },
}

/// Takes the report of one task to the shard that spawned it.
struct Reporter<S: Silo, B: 'static> {
    silo: &'static S,
    shard: GrainId<SessionsApi<ChannelsOf<S>, B>>,
    reports: <ChannelsOf<S> as Channels>::Sender<Report<ChannelsOf<S>>>,
}

impl<S: Border<B>, B: 'static> Reporter<S, B> {
    /// Queue `finding` for the shard to read in its next turn.
    fn report(&self, finding: Finding<ChannelsOf<S>>) {
        let _shard_gone = ChannelsOf::<S>::try_send(&self.reports, Report(finding));
    }

    /// Wake the shard after a report. A wake-up that finds the mailbox full
    /// may be lost: what fills the mailbox was taken from it after the report
    /// was queued, so its turn reads the report. Only if every message there
    /// expired, which takes no turn, does the report wait for the next one
    /// that comes.
    async fn wake(self) {
        let Self {
            silo,
            shard,
            reports,
        } = self;
        drop(reports);
        let _shard_busy = silo.tell(shard, Reported).await;
    }
}

/// A message a session admitted, on its way to an answer. Its place among
/// the session's pending ones comes back before the peer learns anything,
/// so that the peer's next message finds the place free: before the answer
/// leaves, or, when the task holding this panics or never runs, before the
/// answer's sender is dropped, which tells the peer that there is no reply.
/// Only then does the shard hear that the peer was answered, as a drain
/// waits for that.
struct Admitted<S: Border<B>, B: 'static>(Option<Unanswered<S, B>>);

struct Unanswered<S: Border<B>, B: 'static> {
    reporter: Reporter<S, B>,
    session: SessionKey,
    call: u64,
    answer: <ChannelsOf<S> as Channels>::Sender<Answer>,
}

impl<S: Border<B>, B: 'static> Admitted<S, B> {
    /// Answer the peer with `answer`, or tell it that there is none, unless
    /// that was done, and hand back the reporter to wake the shard with.
    fn end(&mut self, answer: Option<Answer>) -> Option<Reporter<S, B>> {
        let Unanswered {
            reporter,
            session,
            call,
            answer: peer,
        } = self.0.take()?;
        reporter.report(Finding::Settled { session, call });
        if let Some(answer) = answer {
            let _peer_gone = ChannelsOf::<S>::try_send(&peer, answer);
        }
        drop(peer);
        reporter.report(Finding::Answered);
        Some(reporter)
    }

    async fn answer(mut self, answer: Answer) {
        let reporter = self.end(Some(answer));
        drop(self);
        if let Some(reporter) = reporter {
            reporter.wake().await;
        }
    }
}

impl<S: Border<B>, B: 'static> Drop for Admitted<S, B> {
    fn drop(&mut self) {
        // A drop cannot wait to post the wake-up. A place matters only to a
        // later message, whose turn reads the report first, and a drain wakes
        // the shard again by itself.
        let _nobody_wakes = self.end(None);
    }
}

/// A silo that has the plugs and the sessions of the border `B`: it spawns
/// `Send` tasks and reaches them from those. Every silo on a work-stealing
/// binding that routes [`AuthenticateApi<B>`], [`AuthorizeApi<B>`] and
/// [`SessionsApi<_, B>`](SessionsApi) has it.
///
/// `B` is a marker type of the application's that names the border, and is
/// never built. Each border of a silo has plugs and sessions of its own, so a
/// border without plugs does not build, whatever another one of the silo
/// routes:
///
/// ```
/// # use teatro_router::authenticate::AuthenticateApi;
/// # use teatro_router::authorize::AuthorizeApi;
/// # use teatro_router::border::SessionsApi;
/// # use teatro_router::front::Border;
/// # use teatro_silo::{Host, Silo, SiloConfig, Standalone, routes};
/// # use teatro_tokio::{Tokio, TokioChannels};
/// struct Plant;
///
/// # pub struct App {
/// #     binding: Tokio,
/// #     config: SiloConfig,
/// #     authenticate: Host<AuthenticateApi<Plant>, App>,
/// #     authorize: Host<AuthorizeApi<Plant>, App>,
/// #     sessions: Host<SessionsApi<TokioChannels, Plant>, App>,
/// # }
/// # impl Silo for App {
/// #     type Binding = Tokio;
/// #     type Cluster = Standalone;
/// #     fn binding(&self) -> &Tokio { &self.binding }
/// #     fn config(&self) -> &SiloConfig { &self.config }
/// # }
/// routes!(App {
///     AuthenticateApi<Plant> => authenticate,
///     AuthorizeApi<Plant> => authorize,
///     SessionsApi<TokioChannels, Plant> => sessions,
/// });
///
/// fn border<S: Border<Plant>>() {}
/// const _: fn() = border::<App>;
/// # fn main() {}
/// ```
///
/// With no authorisation plug but that of another border, it does not:
///
/// ```compile_fail,E0277
/// # use teatro_router::authenticate::AuthenticateApi;
/// # use teatro_router::authorize::AuthorizeApi;
/// # use teatro_router::border::SessionsApi;
/// # use teatro_router::front::Border;
/// # use teatro_silo::{Host, Silo, SiloConfig, Standalone, routes};
/// # use teatro_tokio::{Tokio, TokioChannels};
/// struct Plant;
/// struct Office;
///
/// # pub struct App {
/// #     binding: Tokio,
/// #     config: SiloConfig,
/// #     authenticate: Host<AuthenticateApi<Plant>, App>,
/// #     authorize: Host<AuthorizeApi<Office>, App>,
/// #     sessions: Host<SessionsApi<TokioChannels, Plant>, App>,
/// # }
/// # impl Silo for App {
/// #     type Binding = Tokio;
/// #     type Cluster = Standalone;
/// #     fn binding(&self) -> &Tokio { &self.binding }
/// #     fn config(&self) -> &SiloConfig { &self.config }
/// # }
/// routes!(App {
///     AuthenticateApi<Plant> => authenticate,
///     AuthorizeApi<Office> => authorize,
///     SessionsApi<TokioChannels, Plant> => sessions,
/// });
///
/// fn border<S: Border<Plant>>() {}
/// const _: fn() = border::<App>;
/// # fn main() {}
/// ```
pub trait Border<B: 'static>:
    Silo<Binding: Spawn + Binding<Sleep: Send>>
    + Reach<AuthenticateApi<B>, Authenticate>
    + Reach<AuthorizeApi<B>, Decide>
    + Reach<SessionsApi<ChannelsOf<Self>, B>, Reported>
{
}

impl<S, B: 'static> Border<B> for S where
    S: Silo<Binding: Spawn + Binding<Sleep: Send>>
        + Reach<AuthenticateApi<B>, Authenticate>
        + Reach<AuthorizeApi<B>, Decide>
        + Reach<SessionsApi<ChannelsOf<S>, B>, Reported>
{
}

/// A frame held until its session can admit it.
struct Held<K: Channels> {
    frame: OutsideFrame,
    /// Whether the caller waits for a person.
    interactive: bool,
    answer: K::Sender<Answer>,
}

impl<K: Channels> Held<K> {
    fn answer(self, answer: Answer) {
        let _peer_gone = K::try_send(&self.answer, answer);
    }
}

/// What one message and action of a session is allowed.
enum Known<K: Channels> {
    /// The plug is being asked; frames wait.
    Asking {
        ticket: u64,
        held: Vec<Held<K>>,
        /// Ends the task that asks the plug when dropped.
        _task: K::Sender<Infallible>,
    },
    /// The plug's answer, kept for the session.
    Decided(Decision),
}

/// A frame waiting for a decision about it alone. If it is
/// [interactive](Held::interactive), a person may be deciding: it is never
/// asked about again, as that would prompt twice.
struct Alone<K: Channels> {
    used: Use,
    held: Held<K>,
    /// Ends the task that asks the plug when dropped.
    _task: K::Sender<Infallible>,
}

/// What an open session asked the authentication plug.
struct Question<K: Channels> {
    ticket: u64,
    about: About,
    purpose: Purpose<K>,
    /// Ends the task that asks the plug when dropped.
    _task: K::Sender<Infallible>,
}

/// What the authentication plug was asked about, but for the secret.
#[derive(Debug, Clone)]
struct About {
    /// When it was asked, on the binding's clock.
    asked: Duration,
    scheme: Scheme,
    vouched: Vouched,
}

impl About {
    fn new(credentials: &Credentials, asked: Duration) -> Self {
        Self {
            asked,
            scheme: credentials.scheme,
            vouched: credentials.vouched.clone(),
        }
    }
}

/// Why an open session asks the authentication plug.
enum Purpose<K: Channels> {
    /// It is stale, and frames wait.
    Renew,
    /// Its peer sent a [`Refresh`].
    Refresh(Refresh<K>),
}

/// A session being authenticated.
struct Opening<K: Channels> {
    about: About,
    /// The newest that a frame brought: what the plug is asked about if it
    /// has to be asked again.
    credentials: Credentials,
    /// The ticket of the authentication.
    ticket: u64,
    /// When the authentication began, on the binding's clock.
    since: Duration,
    /// Frames held until the session opens.
    held: Vec<Held<K>>,
    /// Ends the task that authenticates the session when dropped.
    _task: K::Sender<Infallible>,
}

impl<K: Channels> Opening<K> {
    /// Refuse every frame the session holds.
    fn refuse(self, refusal: Refusal) {
        for held in self.held {
            held.answer(Answer::Refused(refusal));
        }
    }
}

/// An open session of a shard.
struct Session<K: Channels> {
    scheme: Scheme,
    vouched: Vouched,
    subject: Subject,
    /// What the authentication plug is being asked, one thing at a time.
    question: Option<Question<K>>,
    /// Frames held since the session is stale, until it authenticated
    /// again. While there are any, the plug is being asked.
    held: Vec<Held<K>>,
    /// While anything waits, what the peer goes by now: the newest
    /// credentials that a frame brought, or an accepted refresh that extends
    /// the session. The session may have to authenticate again before what
    /// waits is admitted, and no other frame may come.
    credentials: Option<Credentials>,
    /// When the plug was asked for the answer the session goes by, on the
    /// binding's clock. Not when it answered: what it read may have changed
    /// in between. `None` once the shard was told that the session has to
    /// authenticate again.
    asked: Option<Duration>,
    /// Whether the session closed although its credentials did not expire.
    closed: bool,
    /// Whether credentials that do not extend the session replaced its
    /// own: it is then kept until its deadline even when idle, so that its
    /// own credentials cannot open it again with what they granted.
    retired: bool,
    /// When the credentials a retired session was opened with stop being
    /// good, on the binding's clock: once closed it is kept until then,
    /// refusing.
    kept_until: Option<Duration>,
    /// How many times the subject was replaced.
    epoch: u64,
    /// When the subject's credentials stop being good, on the binding's
    /// clock.
    deadline: Option<Duration>,
    /// When the session last took a frame, on the binding's clock.
    used: Duration,
    decisions: HashMap<Use, Known<K>>,
    /// Frames waiting for a decision about them alone, by ticket.
    asking: HashMap<u64, Alone<K>>,
    /// Messages admitted and not yet answered.
    pending: HashSet<u64>,
}

impl<K: Channels> Session<K> {
    /// The session `opening` became when it was authenticated as `subject`
    /// at `now`.
    fn new(opening: &Opening<K>, subject: Subject, now: Duration) -> Self {
        Self {
            scheme: opening.about.scheme,
            vouched: opening.about.vouched.clone(),
            question: None,
            held: Vec::new(),
            credentials: Some(opening.credentials.clone()),
            asked: Some(opening.about.asked),
            closed: false,
            retired: false,
            kept_until: None,
            epoch: 0,
            deadline: subject.renew_after.map(|left| now.saturating_add(left)),
            subject,
            used: now,
            decisions: HashMap::new(),
            asking: HashMap::new(),
            pending: HashSet::new(),
        }
    }

    /// Whether the session closed, or its credentials stopped being good,
    /// with the grace a refresh has, at `now`.
    fn over(&self, now: Duration, grace: Duration) -> bool {
        self.closed
            || self
                .deadline
                .is_some_and(|deadline| now >= deadline.saturating_add(grace))
    }

    /// Whether the session admits nothing at `now` before it authenticated
    /// again, with one answer of the plug good for `every`.
    fn stale(&self, now: Duration, every: Option<Duration>) -> bool {
        self.asked
            .is_none_or(|asked| every.is_some_and(|every| now >= asked.saturating_add(every)))
    }

    /// Go by `subject`, whom the credentials `about` established that name
    /// the session from now on, until `deadline`.
    fn renew(&mut self, about: About, subject: Subject, deadline: Option<Duration>) {
        self.deadline = deadline;
        self.asked = Some(about.asked);
        self.replace(about, subject);
    }

    /// Go by `subject`, whom the credentials `about` established.
    fn replace(&mut self, about: About, subject: Subject) {
        self.scheme = about.scheme;
        self.vouched = about.vouched;
        self.subject = subject;
        self.epoch = self.epoch.wrapping_add(1);
    }

    /// Hold the frames that wait for a decision until the session
    /// authenticated again, as the decision is about the subject from before.
    /// Those that a person is asked about are refused.
    fn hold_undecided(&mut self) {
        let mut held = self.undecided();
        held.append(&mut self.held);
        self.held = held;
    }

    /// Refuse the frames that a person is asked about.
    fn refuse_prompted(&mut self) {
        let prompted = self.asking.extract_if(|_, alone| alone.held.interactive);
        for (_, alone) in prompted {
            alone.held.answer(Answer::Refused(Refusal::Challenged));
        }
    }

    /// Drop every decision, refuse the frames that a person is asked about,
    /// and hand back the others that waited for one.
    fn undecided(&mut self) -> Vec<Held<K>> {
        self.refuse_prompted();
        let mut waiting = Vec::new();
        for (_, known) in self.decisions.drain() {
            if let Known::Asking { held, .. } = known {
                waiting.extend(held);
            }
        }
        waiting.extend(self.asking.drain().map(|(_, alone)| alone.held));
        waiting
    }

    /// Whether the session is kept after it closed, at `now`: while the
    /// credentials it was opened with are good, once others replaced them.
    fn kept(&self, now: Duration, grace: Duration) -> bool {
        self.retired
            && self
                .kept_until
                .is_none_or(|until| now < until.saturating_add(grace))
    }

    /// Whether a frame or a refresh of the session waits for a plug.
    fn waits(&self) -> bool {
        let undecided = |known: &Known<K>| matches!(known, Known::Asking { .. });
        !self.asking.is_empty() || self.question.is_some() || self.decisions.values().any(undecided)
    }

    /// Drop the credentials unless something waits.
    fn forget(&mut self) {
        if self.credentials.is_some() && !self.waits() {
            self.credentials = None;
        }
    }

    /// Refuse every frame the session holds, and its refresh, with `refusal`,
    /// but for the frames that a person is asked about: those are
    /// [`Refusal::Challenged`].
    fn refuse_held(&mut self, refusal: Refusal) {
        self.credentials = None;
        let held = core::mem::take(&mut self.held);
        for held in held.into_iter().chain(self.undecided()) {
            held.answer(Answer::Refused(refusal));
        }
        if let Some(Question {
            purpose: Purpose::Refresh(refresh),
            ..
        }) = self.question.take()
        {
            let _peer_gone = K::try_send(&refresh.answer, Answer::Refused(refusal));
        }
    }

    /// Whether one more message fits among the unanswered ones, of which there
    /// may be `pending`.
    fn vacancy(&self, pending: Capacity) -> Result<(), Refusal> {
        if room(pending, self.pending.len()) {
            Ok(())
        } else {
            Err(Refusal::Busy)
        }
    }

    /// What a plug hears about the session, and whether it may ask a person.
    fn context(&self, interactive: bool) -> Context {
        Context {
            scheme: self.scheme,
            vouched: self.vouched.clone(),
            epoch: self.epoch,
            interactive,
        }
    }
}

/// Whether `capacity` has room beside `used` entries.
fn room(capacity: Capacity, used: usize) -> bool {
    capacity.limit().is_none_or(|limit| used < limit)
}

/// What a shard knows of the drains of its silo.
struct Draining<K: Channels> {
    /// When the messages that a person has to confirm are given up, on the
    /// binding's clock: as the first drain said.
    until: Duration,
    /// The drains that wait until the shard owes no answer.
    waiting: Vec<K::Sender<Infallible>>,
}

/// One shard of a border's sessions: the pinned grain behind one key of
/// [`SessionsApi`].
///
/// It holds, per session, the subject the authentication plug accepted,
/// the decisions of the authorisation plug, the frames waiting for either,
/// and the messages admitted and not yet answered. Of a session that ended it
/// holds only those last, until they are answered. A frame it admits is
/// proxied by a task of its own: the export decodes it and calls or sends
/// it from this silo as a client, so the message reaches the grain under a
/// call id this silo mints, from this silo, and its reply comes back only
/// on the frame's answer channel. Nothing a peer outside wrote in a frame's
/// header beyond its interface, message and call or send kind reaches the
/// domain.
///
/// Sessions being authenticated are bounded apart from the open ones, by
/// [`RouterConfig::authenticating_per_shard`], and yield their places to
/// new ones as it says.
///
/// A task that waits for a plug ends with what waits for its answer: a
/// session that yields or closes, or the decisions a refresh drops. The
/// query the plug took runs on: see [`AuthenticateApi`] and
/// [`AuthorizeApi`].
///
/// A frame that a person is asked about is never asked about again: what
/// would do that to another frame has it refused, and so has a drain, some time
/// after it began.
///
/// A session that has to authenticate again does so with the newest
/// credentials it was brought, which the shard keeps only while something of
/// the session waits for a plug.
///
/// The tasks a shard spawns report on a channel of its own, which every turn
/// reads before its message, so that a full mailbox loses no report. So does
/// a drain of the silo.
///
/// The credentials of a session expire on its shard's turns, not by a
/// timer, and so does the plug's answer about them: no frame enters without a
/// turn, which checks them first.
#[derive(Dispatch)]
struct Sessions<S: Silo, B: 'static> {
    config: RouterConfig,
    /// The border the sessions are of, whose plugs they ask.
    border: PhantomData<fn() -> B>,
    exports: Arc<Exports<S>>,
    /// The sessions being authenticated; none of them is in `open`.
    opening: HashMap<SessionKey, Opening<ChannelsOf<S>>>,
    open: HashMap<SessionKey, Session<ChannelsOf<S>>>,
    /// The messages admitted and not yet answered of sessions that ended, for
    /// each at least one. They keep the session's place, or whoever ends and
    /// opens sessions could have any number of messages admitted. None of the
    /// sessions is in `open`: one opened again takes its messages back.
    owing: HashMap<SessionKey, HashSet<u64>>,
    /// The last ticket or call id the shard minted.
    minted: u64,
    /// Cloned into the tasks the shard spawns, to report on.
    reports: <ChannelsOf<S> as Channels>::Sender<Report<ChannelsOf<S>>>,
    /// What those tasks reported since the last turn: no more than ran at
    /// once, each reporting once or twice, and the drains that began.
    reported: <ChannelsOf<S> as Channels>::Receiver<Report<ChannelsOf<S>>>,
    /// Messages admitted whose answer did not leave yet, also of sessions
    /// that closed meanwhile.
    answering: usize,
    /// Once the silo drains.
    draining: Option<Draining<ChannelsOf<S>>>,
    /// When the shard next drops idle and closed sessions, on the binding's
    /// clock.
    sweep: Duration,
}

impl<S: Silo, B> fmt::Debug for Sessions<S, B> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Sessions")
            .field("config", &self.config)
            .field("authenticating", &self.opening.len())
            .field("sessions", &self.open.len())
            .field("owing", &self.owing.len())
            .finish_non_exhaustive()
    }
}

impl<S: Silo, B: 'static> Grain for Sessions<S, B> {
    type Interface = SessionsApi<ChannelsOf<S>, B>;
    type Error = Infallible;
}

impl<S: Silo, B: 'static> Pinned for Sessions<S, B> {}

impl<S: Silo, B: 'static> Sessions<S, B> {
    /// A shard with `config`, proxying what `exports` lists.
    fn new(config: RouterConfig, exports: Arc<Exports<S>>) -> Self {
        let (reports, reported) = ChannelsOf::<S>::channel(Capacity::Unbounded);
        Self {
            config,
            border: PhantomData,
            exports,
            opening: HashMap::new(),
            open: HashMap::new(),
            owing: HashMap::new(),
            minted: 0,
            reports,
            reported,
            answering: 0,
            draining: None,
            sweep: Duration::ZERO,
        }
    }

    fn mint(&mut self) -> u64 {
        self.minted = self.minted.wrapping_add(1);
        self.minted
    }

    /// Whether a peer waits for the answer to something the shard took.
    fn owes(&self) -> bool {
        self.answering > 0 || !self.opening.is_empty() || self.open.values().any(Session::waits)
    }

    /// Whether there is a place for the session `key`, which is not open:
    /// its own, if it still owes answers from before, or a free one.
    fn has_place(&self, key: &SessionKey) -> bool {
        let taken = self.open.len() + self.owing.len();
        self.owing.contains_key(key) || room(self.config.sessions_per_shard, taken)
    }

    /// End the open session `key`: refuse the frames it holds, and keep its
    /// place while it owes answers.
    fn end(&mut self, key: &SessionKey) {
        let Some((key, mut session)) = self.open.remove_entry(key) else {
            return;
        };
        session.refuse_held(Refusal::Closed);
        if !session.pending.is_empty() {
            self.owing.insert(key, session.pending);
        }
    }
}

/// Host the sessions of the border `B` of a silo: pinned shards keyed
/// `0..config.session_shards`, proxying what `exports` lists, for the silo's
/// route of [`SessionsApi<_, B>`](SessionsApi).
///
/// Do not export to a peer what this domain [routes](crate::beyond::Beyond) back to
/// that peer. Each message is sent anew from here, with new hops and a new time
/// to live, so between two borders that do it goes round for ever, and nobody
/// hears that it is lost.
///
/// The mailbox of the shards, as `hosted` sets it, may be bounded: a full
/// one loses no answer of a plug and no place of an answered message. They
/// wait for the shard's next message, though, when all that filled the
/// mailbox expired before its turn. That takes a border binding that is a
/// grain itself and passes on the deadline of its own message.
///
/// # Draining
///
/// A [drain](teatro_silo::Running::drain) of the silo waits until the shards
/// answered everything they took before they heard of it: messages they
/// admitted, frames that wait for a plug, which are still proxied if it lets
/// them, also those of a session that authenticates again, and refreshes.
/// Only messages that a person is [asked about](Inbound::interactive) are given
/// up sooner, as [`Refusal::Challenged`]: [`RouterConfig::plug_timeout`] after
/// the first drain began. If the future of that one was dropped, the next drain
/// sees to it, that long after it began itself at the latest. Once a shard
/// heard of the drain, it begins no more questions to a person. A drain with a
/// window may give up sooner, and then says so. From the moment a shard hears
/// of the drain, it refuses all else as [`Refusal::Draining`], also of open
/// sessions and also what waited in its mailbox. It never goes back, even when
/// the drain's future is dropped.
///
/// The drain also waits for the queries that the plugs still run, as for
/// those of any pinned grain, also when nobody awaits them any more. One that
/// does not end has the drain [cut short](teatro_silo::Drained::cut_short): by
/// its window, or, without one, once nothing it waits for finished for a
/// response timeout.
///
/// Nothing holds a drain up for ever. The shards wait for the answer of a plug
/// for [`RouterConfig::plug_timeout`], also when a person is asked. A message
/// proxied to a grain gets the silo's
/// [`response_timeout`](teatro_silo::SiloConfig::response_timeout) once, for
/// everything from finding the grain to its reply, on this silo or another.
///
/// A shard notices only at its next message or wake-up that a proxied
/// message's task panicked, or what a task whose wake-up was lost reported.
/// The drain wakes it every response timeout, so a window that passes sooner
/// may report the drain [cut short](teatro_silo::Drained::cut_short) although
/// every peer had its answer.
///
/// The drain waits for no answer to a frame that a shard refused because of
/// it: a peer may get that refusal just after the drain ended. And every
/// answer still has to be written to its peer. So first drain the silo, with
/// the border binding still running, and then stop the binding gracefully.
///
/// # On any silo
///
/// Code generic over its silo `S` needs `S: Border<B>`, a
/// [`SharedRoute`] for
/// [`SessionsApi`] of its channels, and has to state these bounds on the ends
/// of the binding's channels: the senders of [`Answer`], [`Report`] and
/// [`Infallible`] and the receiver of [`Report`] are `Send + Sync`, and the
/// receiver of [`Infallible`] is `Send`. On a silo named in full, the compiler
/// sees that by itself.
pub fn pin_sessions<B: 'static, S>(
    boot: &mut Boot<S>,
    hosted: HostConfig,
    config: RouterConfig,
    exports: &Arc<Exports<S>>,
) -> Host<SessionsApi<ChannelsOf<S>, B>, S>
where
    S: Border<B> + SharedRoute<SessionsApi<ChannelsOf<S>, B>>,
    <ChannelsOf<S> as Channels>::Sender<Answer>: Send + Sync,
    <ChannelsOf<S> as Channels>::Sender<Report<ChannelsOf<S>>>: Send + Sync,
    <ChannelsOf<S> as Channels>::Receiver<Report<ChannelsOf<S>>>: Send + Sync,
    <ChannelsOf<S> as Channels>::Sender<Infallible>: Send + Sync,
    <ChannelsOf<S> as Channels>::Receiver<Infallible>: Send,
{
    let shards: Vec<_> = (0..config.session_shards.get())
        .map(|key| (key, Sessions::<S, B>::new(config, Arc::clone(exports))))
        .collect();
    let reports: Vec<_> = shards
        .iter()
        .map(|(key, shard)| (*key, shard.reports.clone()))
        .collect();
    boot.on_drain(move |silo| {
        let drained: Vec<_> = reports
            .iter()
            .map(|(key, reports)| drain::<S, B>(silo, *key, reports, config.plug_timeout))
            .collect();
        async move {
            join_all(drained).await;
        }
    });
    shared::pin(boot, hosted, shards)
}

/// Have the sessions of `who` at the border `B` of the silo `silo`
/// authenticate again,
/// each with the credentials of its next frame, or at once if frames of it
/// wait for a plug. `router` is the config its [`pin_sessions`] was given.
///
/// This is how an operator's code cuts a peer off, or changes what it may do,
/// while the border runs. The sessions of other borders go on as they were.
/// On each border silo of the domain:
///
/// 1. change what the plugs of that silo read, and wait until that holds;
/// 2. then call this, and wait for it. The other way round, a session may
///    authenticate in between, by what the plug still read.
///
/// Once it returned `Ok`, no session of `who` at this border of this silo
/// admits a frame
/// before the authentication plug accepted its credentials anew, in answer to
/// a question asked since. Then:
///
/// - The same identity accepted: the new subject replaces the old one, and the
///   authorisation plug is asked anew about everything.
/// - Refused, not answered within [`plug_timeout`](RouterConfig::plug_timeout),
///   or another identity: the session closes, and the frames it held are
///   refused. Later ones open a new session, if the plug accepts their
///   credentials.
/// - A session whose credentials a refresh replaced without
///   [extending](Refresh::extends) it closes without a question.
///
/// Messages admitted before run on and are answered, as after any close. The
/// frames that wait for a plug are asked about again, with the newest
/// credentials that their session was brought by a frame or by a refresh that
/// extends it, but for those that a person is
/// [asked about](Inbound::interactive): they are refused as
/// [`Refusal::Challenged`]. Sessions being authenticated for the first time are
/// asked about again too, whoever they are from.
///
/// The peers of [`Reauthenticate::Everyone`] all have the plug asked as they
/// send their next frame. One too slow for that closes sessions.
///
/// # Errors
///
/// When a shard did not answer. The others were told, but sessions of that
/// shard may go on as before, so call it again. Until that succeeds, or when
/// nobody calls it at all, a session goes by what the plugs said before for up
/// to [`reauthenticate_every`](RouterConfig::reauthenticate_every).
pub async fn reauthenticate<B: 'static, S>(
    silo: &'static S,
    router: &RouterConfig,
    who: Reauthenticate,
) -> Result<(), CallError>
where
    S: Reach<SessionsApi<ChannelsOf<S>, B>, Reauthenticate>,
{
    let told = (0..router.session_shards.get()).map(|shard| {
        let shard = GrainId::<SessionsApi<ChannelsOf<S>, B>>::new(shard);
        silo.ask(shard, who.clone())
    });
    join_all(told).await.into_iter().collect()
}

/// Tell the shard `key` that the silo drains, through its channel for
/// `reports`, and wait until it owes no answer, or is gone. Messages that a
/// person has to confirm wait for no longer than `patience`.
fn drain<S: Border<B>, B: 'static>(
    silo: &'static S,
    key: u16,
    reports: &<ChannelsOf<S> as Channels>::Sender<Report<ChannelsOf<S>>>,
    patience: Duration,
) -> impl Future<Output = ()> + use<S, B> {
    let (waiting, mut owed) = ChannelsOf::<S>::channel(Capacity::ONE);
    let until = silo.binding().now().saturating_add(patience);
    let draining = Finding::Draining { until, waiting };
    let _shard_gone = ChannelsOf::<S>::try_send(reports, Report(draining));
    async move {
        // Again and again, as a wake-up is lost when the mailbox holds only
        // expired messages, and nobody posts one for a task that panicked. And
        // at `until`, which only a turn notices.
        let waking = async {
            loop {
                let _shard_busy = silo.tell(GrainId::new(key), Reported).await;
                let every = silo.config().response_timeout;
                let left = until.saturating_sub(silo.binding().now());
                let next = if left.is_zero() {
                    every
                } else {
                    left.min(every)
                };
                silo.binding().sleep(next).await;
            }
        };
        select(ChannelsOf::<S>::recv(&mut owed), pin!(waking)).await;
    }
}

/// Whether `ask` finished within `timeout` on `silo`'s binding, and what it
/// returned.
pub(crate) async fn within<S: Silo, F: Future>(
    silo: &'static S,
    timeout: Duration,
    ask: F,
) -> Option<F::Output> {
    let sleep = silo.binding().sleep(timeout);
    match select(pin!(ask), pin!(sleep)).await {
        Either::Left((output, _)) => Some(output),
        Either::Right(((), _)) => None,
    }
}

/// The turns of a shard, on silo `S`.
struct Turn<'a, S: Border<B>, B: 'static> {
    shard: &'a mut Sessions<S, B>,
    silo: &'static S,
    key: u16,
    now: Duration,
}

impl<S: Border<B>, B: 'static> Turn<'_, S, B>
where
    <ChannelsOf<S> as Channels>::Sender<Answer>: Send,
    <ChannelsOf<S> as Channels>::Sender<Report<ChannelsOf<S>>>: Send,
    <ChannelsOf<S> as Channels>::Sender<Infallible>: Send,
    <ChannelsOf<S> as Channels>::Receiver<Infallible>: Send,
{
    fn spawn(&self, task: SendTask) -> bool {
        self.silo.binding().spawn(task).is_ok()
    }

    /// Spawn `asking`, which asks a plug and reports the answer, until the
    /// sender of `left` is dropped: kept with what waits for the answer, it
    /// ends the task with that. A report is queued without waiting, so the
    /// end cuts off at most the wake-up after it, and the sender is dropped
    /// only in a turn, which read the report first. The query the plug took
    /// runs on, but nothing is asked if the end comes before the task first
    /// ran. `false` when the binding takes no task.
    fn spawn_asking(
        &self,
        mut left: <ChannelsOf<S> as Channels>::Receiver<Infallible>,
        asking: impl Future<Output = ()> + Send + 'static,
    ) -> bool {
        self.spawn(Box::pin(async move {
            // `left` first: a question given up meanwhile must not reach a
            // plug, which might ask a person.
            select(ChannelsOf::<S>::recv(&mut left), pin!(asking)).await;
        }))
    }

    fn reporter(&self) -> Reporter<S, B> {
        Reporter {
            silo: self.silo,
            shard: GrainId::new(self.key),
            reports: self.shard.reports.clone(),
        }
    }

    /// Act on everything the shard's tasks reported since the last turn.
    fn absorb(&mut self) {
        while let Some(report) = ChannelsOf::<S>::try_recv(&mut self.shard.reported) {
            match report.0 {
                Finding::Authenticated {
                    session,
                    ticket,
                    subject,
                } => {
                    self.authenticated(&session, ticket, subject);
                    self.forget(&session);
                }
                Finding::Decided {
                    session,
                    ticket,
                    decision,
                } => {
                    self.decided(&session, ticket, decision);
                    self.forget(&session);
                }
                Finding::Settled { session, call } => self.settled(&session, call),
                Finding::Answered => {
                    self.shard.answering = self.shard.answering.saturating_sub(1);
                }
                Finding::Draining { until, waiting } => {
                    let first = || Draining {
                        until,
                        waiting: Vec::new(),
                    };
                    let draining = self.shard.draining.get_or_insert_with(first);
                    draining.waiting.push(waiting);
                }
            }
        }
    }

    /// Give up what a person did not confirm in the time a drain has for that,
    /// and let the drains go that wait for the shard, if it owes no answer.
    fn release(&mut self) {
        let Some(draining) = &self.shard.draining else {
            return;
        };
        let waited_for = !draining.waiting.is_empty();
        if self.now >= draining.until {
            for session in self.shard.open.values_mut() {
                session.refuse_prompted();
                // A silo may run on after a drain nobody awaited, and tokens
                // are not kept for what no longer waits.
                session.forget();
            }
        }
        if waited_for
            && !self.shard.owes()
            && let Some(draining) = &mut self.shard.draining
        {
            draining.waiting.clear();
        }
    }

    /// Drop idle and expired sessions, if the period passed.
    fn sweep(&mut self, force: bool) {
        if !force && self.now < self.shard.sweep {
            return;
        }
        let (now, grace, idle) = (
            self.now,
            self.shard.config.refresh_grace,
            self.shard.config.session_idle,
        );
        self.shard.sweep = now.saturating_add(idle);
        let mut ended = Vec::new();
        for (key, session) in &mut self.shard.open {
            let quiet = session.pending.is_empty() && !session.waits();
            let idle = quiet && !session.retired && now >= session.used.saturating_add(idle);
            let over = session.over(now, grace);
            if over {
                session.refuse_held(Refusal::Closed);
            }
            if idle || over && !session.kept(now, grace) {
                ended.push(key.clone());
            }
        }
        for key in ended {
            self.shard.end(&key);
        }
    }

    /// Whether the session `key` closed but is kept, so that the
    /// credentials it was opened with cannot open it again.
    fn kept(&self, key: &SessionKey) -> bool {
        let grace = self.shard.config.refresh_grace;
        self.shard
            .open
            .get(key)
            .is_some_and(|session| session.over(self.now, grace) && session.kept(self.now, grace))
    }

    /// The open session `key`, closing it first if its credentials expired.
    fn live(&mut self, key: &SessionKey) -> Option<&mut Session<ChannelsOf<S>>> {
        let (now, grace) = (self.now, self.shard.config.refresh_grace);
        let session = self.shard.open.get_mut(key)?;
        if !session.over(now, grace) {
            return self.shard.open.get_mut(key);
        }
        session.refuse_held(Refusal::Closed);
        if !session.kept(now, grace) {
            self.shard.end(key);
        }
        None
    }

    fn inbound(&mut self, msg: Inbound<ChannelsOf<S>>) {
        if msg
            .credentials
            .as_ref()
            .is_some_and(|credentials| !credentials.replay_protected)
        {
            let refusal = Answer::Refused(Refusal::Unauthenticated);
            let _peer_gone = ChannelsOf::<S>::try_send(&msg.answer, refusal);
            return;
        }
        if self.shard.draining.is_some() {
            let refusal = Answer::Refused(Refusal::Draining);
            let _peer_gone = ChannelsOf::<S>::try_send(&msg.answer, refusal);
            return;
        }
        self.sweep(false);
        let (now, every) = (self.now, self.shard.config.reauthenticate_every);
        let Inbound {
            session,
            credentials,
            frame,
            interactive,
            answer,
        } = msg;
        let held = Held {
            frame,
            interactive,
            answer,
        };
        if self.kept(&session) {
            return held.answer(Answer::Refused(Refusal::Closed));
        }
        if let Some(open) = self.live(&session) {
            open.used = now;
            let bare = credentials.is_none();
            open.credentials = credentials.or_else(|| open.credentials.take());
            if open.stale(now, every) {
                self.hold(&session, held, bare);
            } else {
                self.admit(&session, held);
            }
            return self.forget(&session);
        }
        let backlog = self.shard.config.admission_backlog;
        if let Some(opening) = self.shard.opening.get_mut(&session) {
            if let Some(credentials) = credentials {
                opening.credentials = credentials;
            }
            if room(backlog, opening.held.len()) {
                opening.held.push(held);
            } else {
                held.answer(Answer::Refused(Refusal::Busy));
            }
            return;
        }
        match credentials {
            Some(credentials) => self.open(session, credentials, held),
            None => held.answer(Answer::Refused(Refusal::Closed)),
        }
    }

    /// Authenticate the new session `key` with `credentials`, holding its
    /// first frame `held`, if there is a place for it.
    fn open(&mut self, key: SessionKey, credentials: Credentials, held: Held<ChannelsOf<S>>) {
        let config = self.shard.config;
        let yielding = if room(config.authenticating_per_shard, self.shard.opening.len()) {
            None
        } else {
            let oldest = self
                .shard
                .opening
                .iter()
                .min_by_key(|(_, opening)| (opening.since, opening.ticket))
                .filter(|(_, opening)| {
                    let yields = opening
                        .since
                        .saturating_add(config.authenticating_yields_after);
                    self.now >= yields
                });
            let Some((oldest, _)) = oldest else {
                return held.answer(Answer::Refused(Refusal::Busy));
            };
            Some(oldest.clone())
        };
        let about = About::new(&credentials, self.now);
        let Some((ticket, task)) = self.authenticate(&key, credentials.clone()) else {
            return held.answer(Answer::Refused(Refusal::Unauthenticated));
        };
        if let Some(oldest) = yielding.and_then(|oldest| self.shard.opening.remove(&oldest)) {
            oldest.refuse(Refusal::Busy);
        }
        self.shard.opening.insert(
            key,
            Opening {
                about,
                credentials,
                ticket,
                since: self.now,
                held: alloc::vec![held],
                _task: task,
            },
        );
    }

    /// Ask the authentication plug about `credentials` for `session`: the
    /// ticket its answer comes under, and what ends the asking when dropped.
    /// `None` when the binding takes no task.
    fn authenticate(
        &mut self,
        session: &SessionKey,
        credentials: Credentials,
    ) -> Option<(u64, <ChannelsOf<S> as Channels>::Sender<Infallible>)> {
        let ticket = self.shard.mint();
        let (silo, reporter, session) = (self.silo, self.reporter(), session.clone());
        let timeout = self.shard.config.plug_timeout;
        let max = self.shard.config.max_identity_len;
        let (task, left) = ChannelsOf::<S>::channel(Capacity::ONE);
        let asking = async move {
            let asked = silo.ask(
                GrainId::<AuthenticateApi<B>>::new(()),
                Authenticate { credentials },
            );
            let subject = within(silo, timeout, asked)
                .await
                .and_then(Result::ok)
                .and_then(Result::ok)
                .filter(|subject| subject.identity.0.len() <= max);
            let finding = Finding::Authenticated {
                session,
                ticket,
                subject,
            };
            reporter.report(finding);
            reporter.wake().await;
        };
        self.spawn_asking(left, asking).then_some((ticket, task))
    }

    /// Open the session `key` as `subject`, or refuse the frames it held.
    fn opened(
        &mut self,
        key: &SessionKey,
        mut opening: Opening<ChannelsOf<S>>,
        subject: Option<Subject>,
    ) {
        let Some(subject) = subject else {
            return opening.refuse(Refusal::Unauthenticated);
        };
        if !self.shard.has_place(key) {
            self.sweep(true);
        }
        if !self.shard.has_place(key) {
            return opening.refuse(Refusal::Busy);
        }
        let waiting = core::mem::take(&mut opening.held);
        let mut session = Session::new(&opening, subject, self.now);
        session.pending = self.shard.owing.remove(key).unwrap_or_default();
        self.shard.open.insert(key.clone(), session);
        for held in waiting {
            self.admit(key, held);
        }
    }

    /// Drop the credentials of the open session `key` unless something waits.
    fn forget(&mut self, key: &SessionKey) {
        if let Some(session) = self.shard.open.get_mut(key) {
            session.forget();
        }
    }

    fn authenticated(&mut self, key: &SessionKey, ticket: u64, subject: Option<Subject>) {
        if let Entry::Occupied(opening) = self.shard.opening.entry(key.clone())
            && opening.get().ticket == ticket
        {
            let opening = opening.remove();
            return self.opened(key, opening, subject);
        }
        let Some(session) = self.live(key) else {
            return;
        };
        let Some(question) = session
            .question
            .take_if(|question| question.ticket == ticket)
        else {
            return;
        };
        self.answered(key, question.about, question.purpose, subject);
    }

    /// Act on the plug's answer to what the open session `key` asked for
    /// `purpose`: the subject that the credentials `about` establish, if any.
    fn answered(
        &mut self,
        key: &SessionKey,
        about: About,
        purpose: Purpose<ChannelsOf<S>>,
        subject: Option<Subject>,
    ) {
        let (now, every) = (self.now, self.shard.config.reauthenticate_every);
        let Some(session) = self.shard.open.get_mut(key) else {
            return;
        };
        let same = |fresh: &Subject| session.subject.identity == fresh.identity;
        let deadline = |fresh: &Subject| fresh.renew_after.map(|left| now.saturating_add(left));
        match (purpose, subject.filter(same)) {
            (Purpose::Renew, None) => return self.shut(key, Refusal::Unauthenticated),
            (Purpose::Renew, Some(fresh)) => {
                let deadline = deadline(&fresh);
                session.renew(about, fresh, deadline);
            }
            (Purpose::Refresh(Refresh { answer, .. }), None) => {
                let refusal = Answer::Refused(Refusal::Unauthenticated);
                let _peer_gone = ChannelsOf::<S>::try_send(&answer, refusal);
                if !session.held.is_empty() {
                    self.renew(key);
                }
                return;
            }
            (
                Purpose::Refresh(Refresh {
                    extends,
                    answer,
                    credentials,
                    ..
                }),
                Some(fresh),
            ) => {
                let deadline = deadline(&fresh);
                if extends {
                    session.renew(about, fresh, deadline);
                    session.credentials = Some(credentials);
                } else {
                    if !session.retired {
                        session.kept_until = session.deadline;
                    }
                    session.retired = true;
                    session.deadline = match (session.deadline, deadline) {
                        (Some(old), Some(new)) => Some(old.min(new)),
                        (old, new) => old.or(new),
                    };
                    session.replace(about, fresh);
                }
                let _peer_gone = ChannelsOf::<S>::try_send(&answer, Answer::Taken);
                if !extends && session.stale(now, every) {
                    return self.shut(key, Refusal::Closed);
                }
            }
        }
        session.hold_undecided();
        for held in core::mem::take(&mut session.held) {
            self.admit(key, held);
        }
    }

    /// Close the open session `key`, which did not authenticate again, and
    /// refuse with `refusal` what it holds. A retired one is kept.
    fn shut(&mut self, key: &SessionKey, refusal: Refusal) {
        if let Some(session) = self.shard.open.get_mut(key) {
            session.refuse_held(refusal);
            session.closed = true;
            let _over = self.live(key);
        }
    }

    /// Hold `held` for the stale session `key` until it authenticated again,
    /// with the frame's credentials unless the plug is already being asked.
    /// One that came `bare`, without any, is refused in that case.
    /// A retired session closes instead: its peer was given other credentials
    /// to go on with, and those that name it would win back what they grant.
    fn hold(&mut self, key: &SessionKey, held: Held<ChannelsOf<S>>, bare: bool) {
        let backlog = self.shard.config.admission_backlog;
        let Some(session) = self.shard.open.get_mut(key) else {
            return held.answer(Answer::Refused(Refusal::Closed));
        };
        if session.retired {
            held.answer(Answer::Refused(Refusal::Closed));
            self.shut(key, Refusal::Closed);
        } else if session.question.is_some() {
            if room(backlog, session.held.len()) {
                session.held.push(held);
            } else {
                held.answer(Answer::Refused(Refusal::Busy));
            }
        } else if bare {
            held.answer(Answer::Refused(Refusal::Closed));
        } else {
            session.held.push(held);
            self.renew(key);
        }
    }

    /// Authenticate the stale session `key` again if any frame waits. They
    /// are refused when the session was brought no credentials since the
    /// first of them came.
    fn renew(&mut self, key: &SessionKey) {
        let Some(session) = self.shard.open.get_mut(key) else {
            return;
        };
        session.question = None;
        session.hold_undecided();
        match session.credentials.clone() {
            Some(credentials) if !session.held.is_empty() => {
                self.ask(key, credentials, Purpose::Renew);
            }
            Some(_) | None => session.refuse_held(Refusal::Closed),
        }
    }

    /// Ask the authentication plug about `credentials` for the open session
    /// `key`, instead of anything it is being asked.
    fn ask(&mut self, key: &SessionKey, credentials: Credentials, purpose: Purpose<ChannelsOf<S>>) {
        let about = About::new(&credentials, self.now);
        let Some((ticket, task)) = self.authenticate(key, credentials) else {
            return self.answered(key, about, purpose, None);
        };
        if let Some(session) = self.shard.open.get_mut(key) {
            session.question = Some(Question {
                ticket,
                about,
                purpose,
                _task: task,
            });
        }
    }

    /// Have the sessions of `who` authenticate again before they admit
    /// anything. An answer the plug gives to an earlier question counts for
    /// nothing: it may go by what the operator just replaced.
    fn reauthenticate(&mut self, who: &Reauthenticate) {
        // Whose they are is not known yet.
        let opening: Vec<_> = self.shard.opening.keys().cloned().collect();
        for key in opening {
            self.open_anew(&key);
        }
        let whose = |session: &Session<_>| match who {
            Reauthenticate::Everyone => true,
            Reauthenticate::Peer(identity) => session.subject.identity == *identity,
        };
        let open = self.shard.open.iter();
        let stale: Vec<_> = open
            .filter(|(_, session)| whose(session))
            .map(|(key, _)| key.clone())
            .collect();
        for key in stale {
            let Some(session) = self.live(&key) else {
                continue;
            };
            session.asked = None;
            if session.retired {
                self.shut(&key, Refusal::Closed);
                continue;
            }
            match session.question.take().map(|question| question.purpose) {
                Some(Purpose::Refresh(refresh)) => {
                    session.hold_undecided();
                    let credentials = refresh.credentials.clone();
                    self.ask(&key, credentials, Purpose::Refresh(refresh));
                }
                Some(Purpose::Renew) | None => self.renew(&key),
            }
            self.forget(&key);
        }
    }

    /// Ask the plug again about the session `key`, which is being
    /// authenticated.
    fn open_anew(&mut self, key: &SessionKey) {
        let Some(opening) = self.shard.opening.remove(key) else {
            return;
        };
        let about = About::new(&opening.credentials, self.now);
        let Some((ticket, task)) = self.authenticate(key, opening.credentials.clone()) else {
            return opening.refuse(Refusal::Unauthenticated);
        };
        let opening = Opening {
            about,
            ticket,
            _task: task,
            ..opening
        };
        self.shard.opening.insert(key.clone(), opening);
    }

    fn refresh(&mut self, msg: Refresh<ChannelsOf<S>>) {
        if !msg.credentials.replay_protected {
            let refusal = Answer::Refused(Refusal::Unauthenticated);
            let _peer_gone = ChannelsOf::<S>::try_send(&msg.answer, refusal);
            return;
        }
        if self.shard.draining.is_some() {
            let refusal = Answer::Refused(Refusal::Draining);
            let _peer_gone = ChannelsOf::<S>::try_send(&msg.answer, refusal);
            return;
        }
        self.sweep(false);
        let (key, credentials) = (msg.session.clone(), msg.credentials.clone());
        let Some(session) = self.live(&key) else {
            let _peer_gone =
                ChannelsOf::<S>::try_send(&msg.answer, Answer::Refused(Refusal::Closed));
            return;
        };
        if session.question.is_some() {
            let _peer_gone = ChannelsOf::<S>::try_send(&msg.answer, Answer::Refused(Refusal::Busy));
            return;
        }
        self.ask(&key, credentials, Purpose::Refresh(msg));
        self.forget(&key);
    }

    fn close(&mut self, msg: &Close) {
        if let Some(opening) = self.shard.opening.remove(&msg.session) {
            opening.refuse(Refusal::Closed);
        }
        self.shard.end(&msg.session);
    }

    /// Admit `held` for the open session `key`, or refuse it.
    fn admit(&mut self, key: &SessionKey, held: Held<ChannelsOf<S>>) {
        let header = held.frame.header;
        let Some(action) = Action::asked(header.kind, held.frame.continuation.is_some()) else {
            return held.answer(Answer::Refused(Refusal::NotAccepted));
        };
        let used = (header.interface, header.message, action);
        let Some((interface_name, message_name)) = self.shard.exports.names_of(used) else {
            return held.answer(Answer::Refused(Refusal::Denied));
        };
        let backlog = self.shard.config.decision_backlog;
        let pending = self.shard.config.pending_per_session;
        let draining = self.shard.draining.is_some();
        let ticket = self.shard.mint();
        let Some(session) = self.shard.open.get_mut(key) else {
            return held.answer(Answer::Refused(Refusal::Closed));
        };
        let resource = |key: Option<Vec<u8>>| Resource {
            interface: header.interface,
            version: header.version,
            message: header.message,
            interface_name,
            message_name,
            key,
        };
        match session.decisions.get_mut(&used) {
            Some(Known::Asking { held: waiting, .. }) => {
                if room(backlog, waiting.len()) {
                    waiting.push(held);
                } else {
                    held.answer(Answer::Refused(Refusal::Busy));
                }
            }
            Some(Known::Decided(Decision::AskEach)) => {
                let interactive = held.interactive;
                if interactive && draining {
                    return held.answer(Answer::Refused(Refusal::Challenged));
                }
                // Before a person is asked, as one that is confirmed is served.
                if interactive && let Err(busy) = session.vacancy(pending) {
                    return held.answer(Answer::Refused(busy));
                }
                if !room(backlog, session.asking.len()) {
                    return held.answer(Answer::Refused(Refusal::Busy));
                }
                let asked = resource(Some(held.frame.key.clone()));
                let (task, left) = ChannelsOf::<S>::channel(Capacity::ONE);
                let alone = Alone {
                    used,
                    held,
                    _task: task,
                };
                session.asking.insert(ticket, alone);
                let question = Decide {
                    subject: session.subject.clone(),
                    resource: asked,
                    action,
                    context: session.context(interactive),
                };
                self.decide(left, key.clone(), ticket, question);
            }
            Some(Known::Decided(decision)) => {
                let verdict = decision
                    .admit(&held.frame.key, &session.subject.attributes)
                    .and_then(|()| session.vacancy(pending));
                self.apply(key, used, verdict, held);
            }
            None => {
                let (task, left) = ChannelsOf::<S>::channel(Capacity::ONE);
                session.decisions.insert(
                    used,
                    Known::Asking {
                        ticket,
                        held: alloc::vec![held],
                        _task: task,
                    },
                );
                let question = Decide {
                    subject: session.subject.clone(),
                    resource: resource(None),
                    action,
                    // It stands for many messages, not all of them of callers
                    // that wait for a person.
                    context: session.context(false),
                };
                self.decide(left, key.clone(), ticket, question);
            }
        }
    }

    /// Ask the authorisation plug `question` for `session`, until the
    /// sender of `left` is dropped.
    fn decide(
        &mut self,
        left: <ChannelsOf<S> as Channels>::Receiver<Infallible>,
        session: SessionKey,
        ticket: u64,
        question: Decide,
    ) {
        let (silo, reporter) = (self.silo, self.reporter());
        let config = self.shard.config;
        let timeout = if question.context.interactive {
            config.person_timeout
        } else {
            config.plug_timeout
        };
        let key = session.clone();
        let task = async move {
            let asked = silo.ask(GrainId::<AuthorizeApi<B>>::new(()), question);
            let decision = within(silo, timeout, asked).await.and_then(Result::ok);
            let finding = Finding::Decided {
                session,
                ticket,
                decision,
            };
            reporter.report(finding);
            reporter.wake().await;
        };
        if !self.spawn_asking(left, task) {
            self.decided(&key, ticket, None);
        }
    }

    /// Act on the plug's answer to question `ticket` of the session `key`.
    /// Without one, what waited for it is refused, and nothing is kept: the
    /// next message of that type asks again.
    fn decided(&mut self, key: &SessionKey, ticket: u64, decision: Option<Decision>) {
        let pending = self.shard.config.pending_per_session;
        let Some(session) = self.live(key) else {
            return;
        };
        if let Some(Alone { used, held, .. }) = session.asking.remove(&ticket) {
            let mut verdict = decision.map_or(Err(Refusal::Denied), |decision| {
                decision.admit(&held.frame.key, &session.subject.attributes)
            });
            // What a person confirmed is not refused for want of room: sent
            // again, it would prompt again.
            if !held.interactive {
                verdict = verdict.and_then(|()| session.vacancy(pending));
            }
            return self.apply(key, used, verdict, held);
        }
        let Some(used) = session
            .decisions
            .iter()
            .find_map(|(used, known)| match known {
                Known::Asking { ticket: asked, .. } if *asked == ticket => Some(*used),
                Known::Asking { .. } | Known::Decided(_) => None,
            })
        else {
            return;
        };
        let Some(Known::Asking { held, .. }) = session.decisions.remove(&used) else {
            return;
        };
        let Some(decision) = decision else {
            for held in held {
                held.answer(Answer::Refused(Refusal::Denied));
            }
            return;
        };
        session.decisions.insert(used, Known::Decided(decision));
        for held in held {
            self.admit(key, held);
        }
    }

    /// Proxy `held` if `verdict` admits it, or refuse it.
    fn apply(
        &mut self,
        key: &SessionKey,
        used: Use,
        verdict: Result<(), Refusal>,
        held: Held<ChannelsOf<S>>,
    ) {
        let size = self.shard.config.reply_size;
        let call = self.shard.mint();
        let Some(session) = self.shard.open.get_mut(key) else {
            return held.answer(Answer::Refused(Refusal::Closed));
        };
        if let Err(refusal) = verdict {
            return held.answer(Answer::Refused(refusal));
        }
        session.pending.insert(call);
        self.shard.answering += 1;
        let Held { frame, answer, .. } = held;
        let admitted = Admitted(Some(Unanswered {
            reporter: self.reporter(),
            session: key.clone(),
            call,
            answer,
        }));
        let (silo, exports) = (self.silo, Arc::clone(&self.shard.exports));
        let _refused_task_settles = self.spawn(Box::pin(async move {
            // Not in the shard's turn: a codec that panics there would end
            // the process.
            let proxied = exports.proxy(silo, used, &frame.key, &frame.payload, size);
            drop((exports, frame));
            let answered = match proxied {
                Some(proxied) => proxied.await,
                None => Answer::Refused(Refusal::Denied),
            };
            admitted.answer(answered).await;
        }));
    }

    fn settled(&mut self, key: &SessionKey, call: u64) {
        if let Some(session) = self.shard.open.get_mut(key) {
            session.pending.remove(&call);
        } else if let Some(owed) = self.shard.owing.get_mut(key) {
            owed.remove(&call);
            if owed.is_empty() {
                self.shard.owing.remove(key);
            }
        }
    }
}

macro_rules! handle {
    ($($message:ident$(<$k:ident>)? => |$turn:ident, $msg:ident| $body:block)*) => {
        $(
            impl<S, B: 'static> Handle<$message$(<$k<S>>)?, Cx<S, SessionsApi<ChannelsOf<S>, B>>> for Sessions<S, B>
            where
                S: Border<B>,
                <ChannelsOf<S> as Channels>::Sender<Answer>: Send,
                <ChannelsOf<S> as Channels>::Sender<Report<ChannelsOf<S>>>: Send,
                <ChannelsOf<S> as Channels>::Receiver<Report<ChannelsOf<S>>>: Send,
                <ChannelsOf<S> as Channels>::Sender<Infallible>: Send,
                <ChannelsOf<S> as Channels>::Receiver<Infallible>: Send,
            {
                fn handle(
                    &mut self,
                    $msg: $message$(<$k<S>>)?,
                    cx: &mut Cx<S, SessionsApi<ChannelsOf<S>, B>>,
                ) -> impl Future<Output = Result<(), Infallible>> + Send {
                    let silo = cx.silo();
                    let mut $turn = Turn {
                        shard: self,
                        silo,
                        key: *cx.id().key(),
                        now: silo.binding().now(),
                    };
                    $turn.absorb();
                    $body
                    $turn.release();
                    ready(Ok(()))
                }
            }
        )*
    };
}

handle! {
    Inbound<ChannelsOf> => |turn, msg| { turn.inbound(msg); }
    Refresh<ChannelsOf> => |turn, msg| { turn.refresh(msg); }
    Close => |turn, msg| { turn.close(&msg); }
    Reauthenticate => |turn, msg| { turn.reauthenticate(&msg); }
    Reported => |turn, _woken| {}
}

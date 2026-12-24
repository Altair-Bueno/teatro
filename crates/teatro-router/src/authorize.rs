//! What a peer may do.

use alloc::vec::Vec;
use core::convert::Infallible;
use core::future::Future;
use core::future::ready;
use core::marker::PhantomData;

use derive_where::derive_where;
use hashbrown::HashSet;
use teatro::Accepts;
use teatro::Dispatch;
use teatro::Grain;
use teatro::GrainInterface;
use teatro::LocalDispatch;
use teatro::LocalQuery;
use teatro::Message;
use teatro::Pinned;
use teatro::Query;
use teatro::runtime::Fingerprint;
use teatro::system::Kind;
use teatro::system::Publish;
use teatro::system::StreamApi;
use teatro::system::Topic;

pub use crate::attributes::AttributeTable;
pub use crate::attributes::AttributesApi;
pub use crate::attributes::FindAttributes;
pub use crate::attributes::ReplaceAttributes;
use crate::exports::Refusal;
use crate::identity::Attributes;
use crate::identity::Identity;
use crate::identity::Scheme;
use crate::identity::Subject;
use crate::identity::Vouched;
pub use crate::rules::Rule;
pub use crate::rules::RulePolicy;
pub use crate::rules::RulePolicyConfig;

/// What a peer asks to do with a grain.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
#[non_exhaustive]
pub enum Action {
    /// Call a message and await its reply.
    Call,
    /// Send a message one way.
    Send,
}

impl Action {
    /// What a peer asks with a frame of `kind`, `continued` when it names a
    /// continuation: `None` for a frame that is never taken from outside.
    pub(crate) const fn asked(kind: Kind, continued: bool) -> Option<Self> {
        match kind {
            Kind::Call(_) if !continued => Some(Self::Call),
            Kind::Send if !continued => Some(Self::Send),
            Kind::Call(_)
            | Kind::Send
            | Kind::Reply(_)
            | Kind::NoReply(..)
            | Kind::Outcome
            | Kind::NoOutcome(_)
            | Kind::Moved => None,
        }
    }
}

/// The grain message a decision is about.
///
/// It names the interface and the message twice: by fingerprint, as a frame
/// does, and by the names on the wire, as a policy written outside Rust has
/// them.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct Resource {
    /// Interface of the grain.
    pub interface: Fingerprint,
    /// Version of the interface the peer named.
    pub version: u16,
    /// The message.
    pub message: Fingerprint,
    /// The name of the interface, its
    /// [`GrainInterface::NAME`]. For a published
    /// topic it is the topic's [`NAMESPACE`](Topic::NAMESPACE), which the
    /// border exports it by, and not that of its streams.
    pub interface_name: &'static str,
    /// The name of the message, its [`Message::NAME`]; `_teatro.topic.publish`
    /// for a published topic.
    pub message_name: &'static str,
    /// The encoded key of the grain, or `None` when the decision covers
    /// every key and the core checks the key itself with the decision's
    /// [`KeyRule`].
    pub key: Option<Vec<u8>>,
}

/// What the core knows about the session a decision is asked for, besides
/// its subject. It carries no wall-clock time.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct Context {
    /// How the peer proved who it is.
    pub scheme: Scheme,
    /// Who vouched for what it presented.
    pub vouched: Vouched,
    /// How many times the session's subject was replaced, by a refresh or by
    /// [authenticating again](crate::border::reauthenticate).
    pub epoch: u64,
    /// Whether the plug may ask a person to confirm this message, whose
    /// caller waits for that, for up to
    /// [`RouterConfig::person_timeout`](crate::border::RouterConfig::person_timeout).
    /// Only a question with a [key](Resource::key) says so: one without
    /// stands for many messages, so a plug that needs a person answers it
    /// with [`Decision::AskEach`], and is asked again with the key.
    pub interactive: bool,
}

/// Which keys a permit covers, evaluated by the core on every message
/// against the encoded key the message names, so that a decision cached
/// for a session still checks each key.
///
/// Keys are compared as their encoding in the codec of the border's
/// exports, so a value meant to match one, such as an attribute, must be
/// encoded in that codec too, as [`encoded_key`](crate::border::encoded_key) does.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub enum KeyRule {
    /// Every key.
    Any,
    /// Exactly these encoded keys.
    OneOf(Vec<Vec<u8>>),
    /// Encoded keys starting with these bytes.
    Prefix(Vec<u8>),
    /// The encoded key equal to a value of the subject's attribute with
    /// this name.
    EqualsAttribute(Vec<u8>),
    /// Keys any of these rules covers, as when several grants name the same
    /// message.
    AnyOf(Vec<Self>),
}

impl KeyRule {
    /// Whether the rule covers the encoded `key` for a subject with
    /// `attributes`.
    #[must_use]
    pub fn admits(&self, key: &[u8], attributes: &Attributes) -> bool {
        match self {
            Self::Any => true,
            Self::OneOf(keys) => keys.iter().any(|one| one.as_slice() == key),
            Self::Prefix(prefix) => key.starts_with(prefix),
            Self::EqualsAttribute(name) => attributes.values(name).any(|value| value == key),
            Self::AnyOf(rules) => rules.iter().any(|rule| rule.admits(key, attributes)),
        }
    }
}

/// What the authorisation plug decided.
///
/// The core first asks about a message type, with no
/// [key](Resource::key), and keeps the answer for as long as the session
/// keeps its subject: a refresh drops it, and so does
/// [authenticating again](crate::border::reauthenticate). Only
/// [`AskEach`](Self::AskEach) has the core ask about each message, with its
/// key. An answer to such a question covers that one message and is not kept.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub enum Decision {
    /// Refuse, as [`Refusal::Denied`].
    Deny,
    /// Allow only after a person confirms, which this caller does not wait
    /// for: refuse, as [`Refusal::Challenged`].
    Challenge,
    /// Allow the action on the keys this covers.
    Permit(KeyRule),
    /// Ask about each message, with its key. A plug that would otherwise
    /// prompt a person at both questions answers the first one with this.
    /// Up to [`RouterConfig::decision_backlog`](crate::border::RouterConfig::decision_backlog)
    /// messages of a session wait for such answers, and those beyond it are
    /// refused as [busy](Refusal::Busy). In answer to a question with a key,
    /// this denies.
    AskEach,
}

impl Decision {
    /// What `grants` allow together of `action` on `resource`, or [`Deny`](Self::Deny) when none covers it.
    pub(crate) fn granted<'a>(
        grants: impl IntoIterator<Item = &'a Grant>,
        resource: &Resource,
        action: Action,
    ) -> Self {
        let mut rules: Vec<KeyRule> = grants
            .into_iter()
            .filter(|grant| grant.covers(resource, action))
            .map(|grant| grant.keys.clone())
            .collect();
        let keys = match rules.len() {
            0 => return Self::Deny,
            1 => rules.swap_remove(0),
            _ => KeyRule::AnyOf(rules),
        };
        Self::Permit(keys)
    }

    /// Whether this answer admits the message with the encoded `key` of a
    /// subject with `attributes`.
    pub(crate) fn admit(&self, key: &[u8], attributes: &Attributes) -> Result<(), Refusal> {
        match self {
            Self::Permit(rule) if rule.admits(key, attributes) => Ok(()),
            Self::Permit(_) | Self::Deny | Self::AskEach => Err(Refusal::Denied),
            Self::Challenge => Err(Refusal::Challenged),
        }
    }
}

/// What a credential or a rule allows: one action on one message of an
/// interface, for the keys a [`KeyRule`] covers. Built in Rust with typed
/// fingerprints, so a grant names a message that exists.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct Grant {
    /// Interface of the grain.
    pub interface: Fingerprint,
    /// The message.
    pub message: Fingerprint,
    /// What may be done with it.
    pub action: Action,
    /// For which keys.
    pub keys: KeyRule,
}

impl Grant {
    /// Allow calling message `M` of grains of `J` whose keys `keys` covers.
    #[must_use]
    pub fn call<J: Accepts<M>, M: Message>(keys: KeyRule) -> Self {
        Self::of::<J, M>(Action::Call, keys)
    }

    /// Allow sending message `M` one way to grains of `J` whose keys `keys`
    /// covers.
    #[must_use]
    pub fn send<J: Accepts<M>, M: Message>(keys: KeyRule) -> Self {
        Self::of::<J, M>(Action::Send, keys)
    }

    /// Allow publishing on the streams of topic `T` whose keys `keys` covers,
    /// as [`Exports::publish`](crate::border::Exports::publish) exports it.
    #[must_use]
    pub fn publish<T: Topic>(keys: KeyRule) -> Self {
        Self::of::<StreamApi<T>, Publish<T>>(Action::Send, keys)
    }

    fn of<J: GrainInterface, M: Message>(action: Action, keys: KeyRule) -> Self {
        Self {
            interface: Fingerprint::interface::<J>(),
            message: Fingerprint::message::<M>(),
            action,
            keys,
        }
    }

    fn covers(&self, resource: &Resource, action: Action) -> bool {
        self.interface == resource.interface
            && self.message == resource.message
            && self.action == action
    }
}

/// Decides whether a session's subject may act on a resource.
///
/// The core asks lazily, the first time a session uses a message for an
/// action, with no key, and keeps the answer for the session, as [`Decision`]
/// tells; the [`KeyRule`] of a permit is then checked by the core on every
/// message. When a plug does not answer within
/// [`RouterConfig::plug_timeout`](crate::border::RouterConfig::plug_timeout), the
/// messages that waited are refused as [`Refusal::Denied`], but that is not
/// kept: the next one asks again. A [`LocalBorder`](crate::local::LocalBorder) has no
/// sessions: it asks about every frame, with its key.
///
/// # Asking a person
///
/// A plug may ask a person to confirm a message, but only when
/// [`Context::interactive`] says that the caller waits for that. It then has
/// [`RouterConfig::person_timeout`](crate::border::RouterConfig::person_timeout) to
/// answer. When a person is needed and the caller does not wait, it answers
/// [`Decision::Challenge`]. No person is asked twice about one message: when
/// the router stops waiting, as below, it refuses such a message as
/// [`Refusal::Challenged`] and never asks about it again. The peer may send it
/// anew, which is another message. How often a peer may bother a person is for
/// the plug to bound: the router bounds only how many messages of a session
/// wait at once, by
/// [`RouterConfig::decision_backlog`](crate::border::RouterConfig::decision_backlog).
/// One beyond that is refused as [`Refusal::Busy`], and nobody is asked.
///
/// # When nobody waits any more
///
/// The router also stops waiting when the session closes, or when a refresh or
/// [authenticating again](crate::border::reauthenticate) drops its decisions, and then
/// asks again about what no person was asked about. Nothing tells the plug that
/// nobody waits any more: it has to bound its own work, as an
/// [`AuthenticateApi`](crate::authenticate::AuthenticateApi) does. A query it already took
/// runs to its end. A
/// [drain](teatro_silo::Running::drain) of the border silo waits for such a
/// query too. One that does not end has the drain
/// [cut short](teatro_silo::Drained::cut_short): by its window, or, without
/// one, once nothing it waits for finished for a response timeout.
///
/// So a plug that asks people also has to end its prompts, or bound them, once
/// its silo drains, for instance with
/// [`Boot::on_drain`](teatro_silo::Boot::on_drain). The router gives up a
/// message that waits for a person
/// [`RouterConfig::plug_timeout`](crate::border::RouterConfig::plug_timeout) after the
/// drain began, but the drain goes on waiting for the prompt.
#[teatro::interface(
    name = "teatro.router.authorize",
    version = 1,
    key = (),
    placement = teatro::SiloOnly,
    derive(Debug, Clone, PartialEq, Eq),
)]
pub trait AuthorizeApi<B: 'static> {
    /// Decide whether `subject` may do `action` on `resource`.
    #[query]
    fn decide(subject: Subject, resource: Resource, action: Action, context: Context) -> Decision;
}

/// The authorisation plug for credentials that carry their own
/// authorisation, such as the scopes of a token: it permits exactly what
/// the subject's [`grants`](Subject::grants) list, for the session, and
/// denies everything to a subject without grants.
#[derive_where(Debug, Clone, Copy, Default, PartialEq, Eq)]
#[derive(LocalDispatch, Dispatch)]
pub struct GrantsFromSubject<B>(PhantomData<fn() -> B>);

impl<B: 'static> Grain for GrantsFromSubject<B> {
    type Interface = AuthorizeApi<B>;
    type Error = Infallible;
}

impl<B: 'static> Pinned for GrantsFromSubject<B> {}

impl<B> GrantsFromSubject<B> {
    /// The plug of the border `B`.
    #[must_use]
    pub const fn new() -> Self {
        Self(PhantomData)
    }

    /// The decision for `subject` doing `action` on `resource`.
    #[must_use]
    pub fn decision(subject: &Subject, resource: &Resource, action: Action) -> Decision {
        Decision::granted(subject.grants.iter().flatten(), resource, action)
    }
}

impl<B: 'static, C> LocalQuery<Decide, C> for GrantsFromSubject<B> {
    fn query(&self, msg: Decide, _: &mut C) -> impl Future<Output = Result<Decision, Infallible>> {
        ready(Ok(Self::decision(&msg.subject, &msg.resource, msg.action)))
    }
}

impl<B: 'static, C> Query<Decide, C> for GrantsFromSubject<B> {
    fn query(
        &self,
        msg: Decide,
        _: &mut C,
    ) -> impl Future<Output = Result<Decision, Infallible>> + Send {
        ready(Ok(Self::decision(&msg.subject, &msg.resource, msg.action)))
    }
}

/// The authorisation plug for peers that a system in front of the border
/// already decided about, such as one a broker's access control lets write only
/// to what is theirs: it permits every key of whatever the border exports, for
/// the session, to the identities it lists, and denies every other one.
///
/// It fits only where that decision was made before: it takes no notice of the
/// [grants](Subject::grants) of a subject, of its attributes, or of who
/// [vouched](Context::vouched) for it, which is the authentication plug's to
/// check. What a border does not export stays refused all the same.
///
/// Nothing chooses it for you: it has no `Default`, an empty list permits
/// nobody, and only [`to_every_authenticated_peer`] permits whoever the
/// authentication plug accepts.
///
/// [`to_every_authenticated_peer`]: Self::to_every_authenticated_peer
#[derive_where(Debug, Clone, PartialEq, Eq)]
#[derive(LocalDispatch, Dispatch)]
pub struct PermitExported<B> {
    who: Permitted,
    border: PhantomData<fn() -> B>,
}

/// Whom a [`PermitExported`] permits.
#[derive(Debug, Clone, PartialEq, Eq)]
enum Permitted {
    Listed(HashSet<Identity>),
    EveryAuthenticatedPeer,
}

impl<B: 'static> Grain for PermitExported<B> {
    type Interface = AuthorizeApi<B>;
    type Error = Infallible;
}

impl<B: 'static> Pinned for PermitExported<B> {}

impl<B> PermitExported<B> {
    /// The plug of the border `B` that permits `identities`, and nobody else.
    #[must_use]
    pub fn to(identities: impl IntoIterator<Item: Into<Vec<u8>>>) -> Self {
        let listed = identities.into_iter().map(|one| Identity(one.into()));
        Self::of(Permitted::Listed(listed.collect()))
    }

    /// The plug of the border `B` that permits every peer its authentication
    /// plug accepts.
    #[must_use]
    pub const fn to_every_authenticated_peer() -> Self {
        Self::of(Permitted::EveryAuthenticatedPeer)
    }

    const fn of(who: Permitted) -> Self {
        Self {
            who,
            border: PhantomData,
        }
    }

    /// The decision for `subject`, on anything the border exports.
    #[must_use]
    pub fn decision(&self, subject: &Subject) -> Decision {
        let permitted = match &self.who {
            Permitted::Listed(listed) => listed.contains(&subject.identity),
            Permitted::EveryAuthenticatedPeer => true,
        };
        if permitted {
            Decision::Permit(KeyRule::Any)
        } else {
            Decision::Deny
        }
    }
}

impl<B: 'static, C> LocalQuery<Decide, C> for PermitExported<B> {
    fn query(&self, msg: Decide, _: &mut C) -> impl Future<Output = Result<Decision, Infallible>> {
        ready(Ok(self.decision(&msg.subject)))
    }
}

impl<B: 'static, C> Query<Decide, C> for PermitExported<B> {
    fn query(
        &self,
        msg: Decide,
        _: &mut C,
    ) -> impl Future<Output = Result<Decision, Infallible>> + Send {
        ready(Ok(self.decision(&msg.subject)))
    }
}

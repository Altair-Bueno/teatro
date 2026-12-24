use alloc::vec::Vec;
use core::time::Duration;

use crate::authorize::Grant;

/// How a peer proved who it is, as its border binding saw it: a name that the
/// binding and the authentication plug agree on, which says how
/// [`Credentials::presented`] is written.
///
/// The router names the two that a binding and a plug from different crates
/// have to agree on. The crate of an integration defines its own, as a `const`,
/// and documents how `presented` is written for it. Two crates that chose the
/// same name would take each other's credentials, so a name starts with that
/// of its crate or system.
///
/// ```
/// use teatro_router::authenticate::Scheme;
///
/// /// The unique name a D-Bus message bus gave the sender, such as `:1.42`,
/// /// in UTF-8.
/// pub const UNIQUE_NAME: Scheme = Scheme("teatro-dbus.unique-name");
/// ```
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct Scheme(pub &'static str);

impl Scheme {
    /// A bearer token, such as a JWT in an HTTP `Authorization` header:
    /// `presented` is the token.
    pub const BEARER: Self = Self("bearer");

    /// A certificate chain, such as that of a TLS client: `presented` is the
    /// chain in DER, the peer's own certificate first and each one right after
    /// the other. DER says where each ends, so nothing goes between them.
    pub const CERTIFICATE: Self = Self("certificate");
}

/// The name of a system in front of a border, such as a message bus, a broker
/// or a proxy that terminates TLS. The operator gives it to the binding in its
/// configuration and to the plugs that trust it; the router only compares it.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct FrontName(pub Vec<u8>);

/// Who checked, before the router saw the request, that the peer holds what it
/// presented: what tells a plug whether to believe it.
///
/// Only the border binding says it, and it must not say more than it checked.
/// It reports a [front](Self::Front) only once it verified that this request
/// came through that front, as by the front's own certificate or a socket only
/// the front can write to. From every other request it drops whatever looks
/// like that front's headers or fields: a peer that reaches the border on
/// another path can write them itself.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub enum Vouched {
    /// Nobody: the authentication plug verifies `presented` itself, as it
    /// does the signature of a bearer token.
    Nobody,
    /// The transport of the peer's own connection, as TLS verifies a client
    /// certificate and the proof that the peer holds its key.
    Transport,
    /// A system in front of the border, which checked the peer and says who it
    /// is.
    Front(FrontName),
}

/// What a border binding hands over about a peer: what it presented, and
/// who already vouches for it. The authentication plug adds only what nobody
/// did yet.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Credentials {
    /// How the peer proved who it is.
    pub scheme: Scheme,
    /// What it presented, as the binding read it, written as its
    /// [`Scheme`] says.
    pub presented: Vec<u8>,
    /// Who already verified `presented`. Nobody did for a bearer token read
    /// from a request.
    pub vouched: Vouched,
    /// Whether no third party can replay the peer's frames: `true` only if
    /// the binding guarantees that a frame somebody recorded and sends again
    /// never reaches the router, as TLS does within one connection, though
    /// not for its early data (0-RTT).
    ///
    /// The router refuses frames and refreshes with `false` as
    /// [unauthenticated](crate::front::Refusal::Unauthenticated), and leaves an open
    /// session under the same key as it is. A binding whose transport does
    /// not protect them has to do it itself, as with a window of counters it
    /// checks once it authenticated the frame, or cannot be a border. A
    /// message the peer itself sends twice is two messages all the same.
    pub replay_protected: bool,
}

impl Credentials {
    /// A bearer token read from a request that came over TLS: nobody vouches
    /// for it, and the transport keeps third parties from replaying the
    /// request within one connection.
    ///
    /// Not for one read over plain HTTP, nor for one from TLS early data:
    /// whatever terminates TLS must refuse early data, or mark such requests
    /// with an `Early-Data` header for the binding to refuse, as the HTTP
    /// front-end does.
    #[must_use]
    pub const fn bearer(token: Vec<u8>) -> Self {
        Self {
            scheme: Scheme::BEARER,
            presented: token,
            vouched: Vouched::Nobody,
            replay_protected: true,
        }
    }
}

/// Who a peer is, as opaque bytes: a SPIFFE ID, a certificate fingerprint,
/// the `sub` claim of a token. The core only compares, hashes and clones
/// it, and bounds its length with
/// [`RouterConfig::max_identity_len`](crate::border::RouterConfig::max_identity_len).
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct Identity(pub Vec<u8>);

/// What is known about a peer besides its identity, as `(name, value)`
/// pairs of bytes. The core never reads them itself: it hands them to the
/// authorisation plug, and a [`KeyRule::EqualsAttribute`] compares a key
/// with them.
///
/// [`KeyRule::EqualsAttribute`]: crate::authorize::KeyRule::EqualsAttribute
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct Attributes(pub Vec<(Vec<u8>, Vec<u8>)>);

impl Attributes {
    /// The values of every attribute called `name`, in order.
    pub fn values<'a>(&'a self, name: &'a [u8]) -> impl Iterator<Item = &'a [u8]> + 'a {
        self.0
            .iter()
            .filter(move |(attribute, _)| attribute.as_slice() == name)
            .map(|(_, value)| value.as_slice())
    }
}

/// A peer the authentication plug accepted.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Subject {
    /// Who it is.
    pub identity: Identity,
    /// What else is known about it.
    pub attributes: Attributes,
    /// What the credential itself allows, such as the scopes of a token
    /// mapped through a `GrantTable` of `teatro-router-token`; `None` when it
    /// carries no authorisation and a policy decides.
    pub grants: Option<Vec<Grant>>,
    /// Tells this subject from a later one of the same identity.
    pub revision: u64,
    /// How long the credential stays good from the moment the plug
    /// answered, such as the time left before a token's `exp`; `None` for
    /// one that does not expire. The session closes this long after it
    /// opened, plus [`RouterConfig::refresh_grace`], unless the peer
    /// refreshes it first.
    ///
    /// [`RouterConfig::refresh_grace`]: crate::border::RouterConfig::refresh_grace
    pub renew_after: Option<Duration>,
}

/// The authentication plug did not accept a peer's credentials. The core
/// does not tell why: the peer learns only that it was refused.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct Refused;

/// Establishes who a peer is from the [`Credentials`] its border binding
/// hands over: once per session, once per refresh, and again whenever a session
/// [has to](crate::border::RouterConfig::reauthenticate_every), never per message. A
/// [`LocalBorder`](crate::local::LocalBorder) has no sessions and asks about every
/// frame.
///
/// What it answers then decides whether a peer goes on: its new attributes
/// and grants replace the old ones, and a peer it refuses is cut off. So a
/// plug that can take a peer's rights away looks them up for each question.
///
/// The router asks the grain this interface routes to on the border silo, for
/// the border `B`:
/// the `TokenAuthenticator` of `teatro-router-token`, the
/// `CertificateAuthenticator` of `teatro-router-certificate`, or any grain of
/// the application's own, such as one asking an external identity provider.
///
/// A plug has to bound its own work. The router stops waiting after
/// [`RouterConfig::plug_timeout`](crate::border::RouterConfig::plug_timeout), or
/// sooner when the session closes or
/// [yields](crate::border::RouterConfig::authenticating_yields_after), but nothing
/// tells the plug: a query it already took runs to its end, and one still in
/// its mailbox runs when its turn comes, for an answer nobody reads. As a
/// pinned grain runs its queries alongside each other, more of them may be
/// running than [`RouterConfig::authenticating_per_shard`] admits, which does
/// not count open sessions that authenticate again either. A plug
/// that asks another service therefore needs a timeout of its own, and a
/// limit on how many requests it has open. A
/// [drain](teatro_silo::Running::drain) of the border silo waits for such a
/// query too. One that does not end has the drain
/// [cut short](teatro_silo::Drained::cut_short): by its window, or, without
/// one, once nothing it waits for finished for a response timeout.
///
/// [`RouterConfig::authenticating_per_shard`]: crate::border::RouterConfig::authenticating_per_shard
#[teatro::interface(
    name = "teatro.router.authenticate",
    version = 1,
    key = (),
    placement = teatro::SiloOnly,
    derive(Debug, Clone, PartialEq, Eq),
)]
pub trait AuthenticateApi<B: 'static> {
    /// Accept `credentials` as a subject, or refuse them.
    #[query]
    fn authenticate(credentials: Credentials) -> Result<Subject, Refused>;
}

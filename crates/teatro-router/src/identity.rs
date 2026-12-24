use alloc::vec::Vec;
use core::time::Duration;

use crate::authorize::Grant;

/// How a peer proved who it is: a name that a [front](crate::front) and the
/// authentication plug agree on, which says how [`Credentials::presented`] is
/// written.
///
/// The crate of an integration defines its own, as a `const`, and documents the
/// format. Start the name with that of the crate or system, so two crates do
/// not take each other's credentials.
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
/// or a proxy that terminates TLS. The operator gives it to the front and to
/// the plugs that trust it. The router only compares it.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct FrontName(pub Vec<u8>);

/// Who checked, before the router saw the request, that the peer holds what it
/// presented. Only the front says it: see
/// [what a front vouches for](crate::authenticate#what-a-front-vouches-for).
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

/// What a front hands over about a peer: what it presented, and who already
/// vouches for it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Credentials {
    /// How the peer proved who it is.
    pub scheme: Scheme,
    /// What it presented, as the front read it, written as its [`Scheme`]
    /// says.
    pub presented: Vec<u8>,
    /// Who already verified `presented`. Nobody did for a bearer token read
    /// from a request.
    pub vouched: Vouched,
    /// Whether no third party can replay the peer's frames. `true` only if
    /// the front guarantees that a recorded frame sent again never reaches the
    /// router, as TLS does within one connection, though not for its early
    /// data (0-RTT).
    ///
    /// The router refuses `false` as
    /// [unauthenticated](crate::front::Refusal::Unauthenticated) and leaves an
    /// open session under that key as it is. A front whose transport does not
    /// protect frames has to, as with a window of counters checked after it
    /// authenticated the frame. A message the peer itself sends twice is two
    /// messages.
    pub replay_protected: bool,
}

impl Credentials {
    /// A bearer token read from a request that came over TLS: nobody vouches
    /// for it, and it counts as replay protected.
    ///
    /// Never for one read over plain HTTP, nor from TLS early data. Whatever
    /// terminates TLS must refuse early data, or mark such requests with an
    /// `Early-Data` header for the front to refuse, as `teatro-router-http`
    /// does.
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
/// the `sub` claim of a token. The router only compares, hashes and clones
/// it, and bounds its length with
/// [`RouterConfig::max_identity_len`](crate::border::RouterConfig::max_identity_len).
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct Identity(pub Vec<u8>);

/// What else is known about a peer, as `(name, value)` pairs of bytes. The
/// router hands them to the authorisation plug, and reads them only for
/// [`KeyRule::EqualsAttribute`](crate::authorize::KeyRule::EqualsAttribute).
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
    /// What the credential itself allows, such as the scopes of a token.
    /// `None` when it carries no authorisation and a policy decides.
    pub grants: Option<Vec<Grant>>,
    /// Tells this subject from a later one of the same identity.
    pub revision: u64,
    /// How long the credential stays good from the moment the plug answered.
    /// `None` for one that does not expire. The session closes this long
    /// after, plus
    /// [`RouterConfig::refresh_grace`](crate::border::RouterConfig::refresh_grace),
    /// unless the peer refreshes it first.
    pub renew_after: Option<Duration>,
}

/// The authentication plug did not accept a peer's credentials. The peer
/// learns only that it was refused.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct Refused;

/// The authentication plug of the border `B`: establishes who a peer is from
/// its [`Credentials`].
///
/// The router asks the grain of the border silo that this interface routes to,
/// once per session and refresh, and again when a session has to, never per
/// message. A [`local`](crate::local) border has no sessions and asks about
/// every frame. A plug has to bound its own work: see [bounding a plug's work](crate::authenticate#bounding-a-plugs-work).
/// [Writing a plug](crate::authenticate#writing-a-plug) has an example.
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

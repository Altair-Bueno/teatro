use alloc::vec::Vec;
use core::convert::Infallible;
use core::future::Future;
use core::future::ready;
use core::marker::PhantomData;
use core::time::Duration;

use derive_where::derive_where;
use hashbrown::HashMap;
use hashbrown::HashSet;
use teatro::Clock;
use teatro::Dispatch;
use teatro::Grain;
use teatro::GrainId;
use teatro::Handle;
use teatro::LocalDispatch;
use teatro::LocalHandle;
use teatro::LocalQuery;
use teatro::Message;
use teatro::Pinned;
use teatro::Query;
use teatro_silo::Cx;
use teatro_silo::Route;
use teatro_silo::Silo;
use x509_parser::asn1_rs::Sequence;
use x509_parser::certificate::X509Certificate;
use x509_parser::certificate::X509CertificateParser;
use x509_parser::extensions::GeneralName;
use x509_parser::extensions::SubjectAlternativeName;
use x509_parser::nom::Parser as _;
use x509_parser::oid_registry::OID_X509_EXT_SUBJECT_ALT_NAME;
use x509_parser::prelude::FromDer as _;
use x509_parser::time::ASN1Time;

use crate::exports::Reach;
use crate::identity::Attributes;
use crate::identity::Authenticate;
use crate::identity::AuthenticateApi;
use crate::identity::Credentials;
use crate::identity::FrontName;
use crate::identity::Identity;
use crate::identity::Refused;
use crate::identity::Scheme;
use crate::identity::Subject;
use crate::identity::Vouched;
use crate::local::called;

/// What is known about each peer besides its identity: a certificate says
/// who a peer is, and the border's operator what it is, or that it is let in
/// no more.
///
/// It is also the grain that holds it, for the [`CertificateAuthenticator`] of
/// the border `B`: pin one next to that, with what is known as the silo starts,
/// and route [`AttributesApi<B>`](AttributesApi) to it. Each border of a silo
/// has a table of its own: a peer listed or revoked in one is not thereby in
/// another.
///
/// ```ignore
/// let table = AttributeTable::<Plant>::new()
///     .attribute("spiffe://plant.example/device/7", "role", "thermostat")
///     .attribute("spiffe://plant.example/device/7", "device", encoded_key)
///     .revoke("spiffe://plant.example/device/8");
/// ```
///
/// # Changing it while the border runs
///
/// The table is asked each time a peer authenticates, and the operator's code
/// replaces it whole. It has to do so on every border silo of the domain, and
/// then have the open sessions there authenticate again:
///
/// ```ignore
/// let table = GrainId::<AttributesApi<Plant>>::new(());
/// let replaced = Client::new(silo).request(&table, ReplaceAttributes { table: now });
/// // Wait for the reply, then:
/// reauthenticate::<Plant, _>(silo, &router, Reauthenticate::Peer(identity)).await?;
/// ```
///
/// Once both returned on a silo, that silo admits nothing more from a peer by
/// the table from before. Told in the other order, a session may authenticate
/// by the old table in between. When the second step is forgotten or fails, a
/// session goes by the old table for up to
/// [`RouterConfig::reauthenticate_every`](crate::RouterConfig::reauthenticate_every).
/// A border silo that was left out keeps its own table, and lets the peer in.
///
/// A [`LocalBorder`](crate::LocalBorder) has no sessions to authenticate again:
/// it goes by the new table from the next frame on.
///
/// The table lives as long as the silo, and is saved nowhere: the operator's
/// code gives the current one as it starts a silo.
#[derive_where(Debug, Clone, Default, PartialEq, Eq)]
#[derive(LocalDispatch, Dispatch)]
pub struct AttributeTable<B> {
    attributes: HashMap<Identity, Attributes>,
    revoked: HashSet<Identity>,
    border: PhantomData<fn() -> B>,
}

impl<B> AttributeTable<B> {
    /// A table that knows nobody.
    #[must_use]
    pub fn new() -> Self {
        Self::default()
    }

    /// Also give the peer `identity` a value `value` of the attribute `name`,
    /// besides those it has. A value that a
    /// [`KeyRule::EqualsAttribute`](crate::KeyRule::EqualsAttribute) compares
    /// with a key must be encoded in the codec of the border's exports, as
    /// [`encoded_key`](crate::encoded_key) does.
    #[must_use]
    pub fn attribute(
        mut self,
        identity: impl Into<Vec<u8>>,
        name: impl Into<Vec<u8>>,
        value: impl Into<Vec<u8>>,
    ) -> Self {
        self.attributes
            .entry(Identity(identity.into()))
            .or_default()
            .0
            .push((name.into(), value.into()));
        self
    }

    /// Also refuse the peer `identity`, whatever attributes it has and however
    /// long its certificate is good. A peer that the table merely does not
    /// list is accepted, without attributes, and may do what a
    /// [`Rule`](crate::Rule) grants to everybody.
    #[must_use]
    pub fn revoke(mut self, identity: impl Into<Vec<u8>>) -> Self {
        self.revoked.insert(Identity(identity.into()));
        self
    }

    /// The attributes of `identity`, none when the table does not list it, or
    /// `None` when it is [revoked](Self::revoke).
    #[must_use]
    pub fn attributes(&self, identity: &Identity) -> Option<Attributes> {
        if self.revoked.contains(identity) {
            return None;
        }
        Some(self.attributes.get(identity).cloned().unwrap_or_default())
    }
}

/// The [`AttributeTable`] of the border `B` of one silo, which the border's
/// [`CertificateAuthenticator`] asks about each peer that authenticates.
///
/// Only the silo's own code reaches it, so no peer changes or reads it. The
/// operator's code sends [`ReplaceAttributes`] to each border silo.
#[teatro::interface(
    name = "teatro.router.attributes",
    version = 1,
    key = (),
    placement = teatro::SiloOnly,
    derive(Debug, Clone, PartialEq, Eq),
)]
pub trait AttributesApi<B: 'static> {
    #[accepts]
    #[silo_only]
    fn replace_attributes(_: ReplaceAttributes<B>);
    /// The attributes of `identity`, or `None` when it is revoked.
    #[query]
    fn find_attributes(identity: Identity) -> Option<Attributes>;
}

/// Have the [`AttributesApi`] of the border `B` hold `table`, and nothing of
/// the one before, from now on. Whoever authenticates after the reply came
/// does so by it.
#[derive_where(Debug, Clone, PartialEq, Eq)]
pub struct ReplaceAttributes<B> {
    /// What the border knows about its peers from now on.
    pub table: AttributeTable<B>,
}

impl<B: 'static> Message for ReplaceAttributes<B> {
    const NAME: &'static str = "teatro.router.attributes.replace_attributes";
    type Reply = ();
}

impl<B: 'static> Grain for AttributeTable<B> {
    type Interface = AttributesApi<B>;
    type Error = Infallible;
}

impl<B: 'static> Pinned for AttributeTable<B> {}

impl<B: 'static, C: Send> Handle<ReplaceAttributes<B>, C> for AttributeTable<B> {
    fn handle(
        &mut self,
        msg: ReplaceAttributes<B>,
        _: &mut C,
    ) -> impl Future<Output = Result<(), Infallible>> + Send {
        *self = msg.table;
        ready(Ok(()))
    }
}

impl<B: 'static, C: Send> Query<FindAttributes, C> for AttributeTable<B> {
    fn query(
        &self,
        msg: FindAttributes,
        _: &mut C,
    ) -> impl Future<Output = Result<Option<Attributes>, Infallible>> + Send {
        ready(Ok(self.attributes(&msg.identity)))
    }
}

impl<B: 'static, C> LocalHandle<ReplaceAttributes<B>, C> for AttributeTable<B> {
    fn handle(
        &mut self,
        msg: ReplaceAttributes<B>,
        _: &mut C,
    ) -> impl Future<Output = Result<(), Infallible>> {
        *self = msg.table;
        ready(Ok(()))
    }
}

impl<B: 'static, C> LocalQuery<FindAttributes, C> for AttributeTable<B> {
    fn query(
        &self,
        msg: FindAttributes,
        _: &mut C,
    ) -> impl Future<Output = Result<Option<Attributes>, Infallible>> {
        ready(Ok(self.attributes(&msg.identity)))
    }
}

/// Settings of a [`CertificateAuthenticator`].
#[derive(Debug, Clone, Default, PartialEq, Eq, bon::Builder)]
pub struct CertificateAuthenticatorConfig {
    /// The systems in front of the border that may hand over the certificate
    /// of a peer, besides the transport of the peer's own connection, such as
    /// a proxy that terminates TLS. Each is trusted to have verified the chain,
    /// against the roots the border trusts for its peers, and the proof that
    /// the peer holds the key. None by default.
    #[builder(default, with = |fronts: impl IntoIterator<Item: Into<Vec<u8>>>| {
        fronts.into_iter().map(|front| FrontName(front.into())).collect()
    })]
    pub fronts: HashSet<FrontName>,
}

/// The authentication plug for client certificates.
///
/// **It verifies no certificate**: whoever
/// [vouches](Credentials::vouched) for it did, the chain and the proof that the
/// peer holds its key, against the roots the border trusts for its peers. That
/// is the [transport](Vouched::Transport), as TLS does, or one of the
/// [`fronts`](CertificateAuthenticatorConfig::fronts) it is configured with.
/// Credentials of any other [`Scheme`], and those that
/// [nobody](Vouched::Nobody) or another front vouches for, are refused.
///
/// The identity is the one URI among the subject alternative names of the
/// peer's own certificate, the first of the chain, such as a
/// [SPIFFE](https://spiffe.io/) ID its operator issued. A certificate with no
/// URI there, or with several, is refused. So whoever may sign certificates
/// under those roots decides who a peer is.
///
/// The certificate grants nothing: the subject has the attributes that the
/// border's [`AttributeTable`] lists for its identity, and a policy such as
/// [`RulePolicy`](crate::RulePolicy) decides what it may do. A peer that the
/// table revokes is refused, and so is every peer while the table gives no
/// answer. The table is asked each time, so
/// [replacing](AttributeTable#changing-it-while-the-border-runs) it cuts a peer
/// off, or changes what it may do. The subject's
/// [`renew_after`](Subject::renew_after) is the time left until the
/// certificate's `notAfter`. An expired one is refused.
///
/// It is pinned next to its table, and reads the time from the silo's
/// [`Clock`], whose instant must convert into the time since the Unix
/// epoch. **A silo whose clock does not tell that must not use this
/// authenticator**: by a clock that counts from the start of the silo no
/// certificate ever expires. A deployment has to get the time first, from NTP
/// or a real-time clock, or authenticate its peers with a grain of its own.
/// As a guard, a certificate that is not good yet (`notBefore`) by the clock is
/// refused, which such a silo finds of every certificate issued later after
/// 1970 than it has been running. One said to be good since 1970 or before
/// passes. Whoever vouches for the certificate checks both dates too. Where its
/// clock is ahead of the silo's, a certificate issued moments ago may be
/// refused until the silo's clock catches up.
#[derive_where(Debug, Clone, Default, PartialEq, Eq)]
#[derive(LocalDispatch, Dispatch)]
pub struct CertificateAuthenticator<B> {
    config: CertificateAuthenticatorConfig,
    border: PhantomData<fn() -> B>,
}

impl<B: 'static> Grain for CertificateAuthenticator<B> {
    type Interface = AuthenticateApi<B>;
    type Error = Infallible;
}

impl<B: 'static> Pinned for CertificateAuthenticator<B> {}

impl<B> CertificateAuthenticator<B> {
    /// The authenticator of the border `B`, which asks the table of that one.
    #[must_use]
    pub fn new(config: CertificateAuthenticatorConfig) -> Self {
        Self {
            config,
            border: PhantomData,
        }
    }

    /// The subject `credentials` establish at `now`, the time since the
    /// Unix epoch, before the [`AttributeTable`] was asked: without
    /// attributes, and also when it is revoked.
    ///
    /// # Errors
    ///
    /// [`Refused`] when the credentials are not a certificate chain that the
    /// transport or a configured front vouches for, or its first certificate
    /// names no peer or is not good at `now`.
    pub fn subject(&self, credentials: &Credentials, now: Duration) -> Result<Subject, Refused> {
        let trusted = match &credentials.vouched {
            Vouched::Transport => true,
            Vouched::Front(front) => self.config.fronts.contains(front),
            Vouched::Nobody => false,
        };
        if credentials.scheme != Scheme::CERTIFICATE || !trusted {
            return Err(Refused);
        }
        let leaf = leaf(&credentials.presented)?;
        let identity = identity(&leaf)?;
        let validity = leaf.validity();
        // A date before 1970 has no such time.
        let since_epoch = |date: ASN1Time| u64::try_from(date.timestamp()).ok();
        let good_from = since_epoch(validity.not_before).unwrap_or(0);
        if Duration::from_secs(good_from) > now {
            return Err(Refused);
        }
        let good_until = since_epoch(validity.not_after).ok_or(Refused)?;
        let left = Duration::from_secs(good_until).saturating_sub(now);
        if left.is_zero() {
            return Err(Refused);
        }
        Ok(Subject {
            attributes: Attributes::default(),
            identity,
            grants: None,
            revision: good_from,
            renew_after: Some(left),
        })
    }
}

impl<S, B: 'static> Query<Authenticate, Cx<S, AuthenticateApi<B>>> for CertificateAuthenticator<B>
where
    S: Reach<AttributesApi<B>, FindAttributes> + Clock<Instant: Into<Duration>>,
{
    fn query(
        &self,
        msg: Authenticate,
        cx: &mut Cx<S, AuthenticateApi<B>>,
    ) -> impl Future<Output = Result<Result<Subject, Refused>, Infallible>> + Send {
        let silo = cx.silo();
        let subject = self.subject(&msg.credentials, Clock::now(silo).into());
        async move { Ok(listed::<S, B>(silo, subject).await) }
    }
}

impl<S, B: 'static> LocalQuery<Authenticate, Cx<S, AuthenticateApi<B>>>
    for CertificateAuthenticator<B>
where
    S: Silo + Route<AttributesApi<B>> + Clock<Instant: Into<Duration>>,
{
    async fn query(
        &self,
        msg: Authenticate,
        cx: &mut Cx<S, AuthenticateApi<B>>,
    ) -> Result<Result<Subject, Refused>, Infallible> {
        let silo = cx.silo();
        let subject = match self.subject(&msg.credentials, Clock::now(silo).into()) {
            Ok(subject) => subject,
            Err(refused) => return Ok(Err(refused)),
        };
        let find = sought(&subject);
        let found = called::<S, AttributesApi<B>, _>(silo, find).await;
        Ok(with_attributes(subject, found.flatten()))
    }
}

/// `subject` with the attributes that the table of `silo` lists for it, unless
/// it is revoked or the table gives no answer.
async fn listed<S, B: 'static>(
    silo: &'static S,
    subject: Result<Subject, Refused>,
) -> Result<Subject, Refused>
where
    S: Reach<AttributesApi<B>, FindAttributes>,
{
    let subject = subject?;
    let find = sought(&subject);
    let found = silo.ask(GrainId::<AttributesApi<B>>::new(()), find).await;
    with_attributes(subject, found.ok().flatten())
}

/// What to ask the table about `subject`.
fn sought(subject: &Subject) -> FindAttributes {
    FindAttributes {
        identity: subject.identity.clone(),
    }
}

/// `subject` with the attributes the table `found` for it, refused when the
/// table gave none, as for a revoked peer.
fn with_attributes(subject: Subject, found: Option<Attributes>) -> Result<Subject, Refused> {
    Ok(Subject {
        attributes: found.ok_or(Refused)?,
        ..subject
    })
}

/// The first certificate of `chain`. The others are not read, but anything
/// else after it means that this is no chain.
fn leaf(chain: &[u8]) -> Result<X509Certificate<'_>, Refused> {
    // Only the extension that names the peer is parsed, by `identity`.
    let (mut rest, leaf) = X509CertificateParser::new()
        .with_deep_parse_extensions(false)
        .parse(chain)
        .map_err(|_| Refused)?;
    while !rest.is_empty() {
        (rest, _) = Sequence::from_der(rest).map_err(|_| Refused)?;
    }
    Ok(leaf)
}

/// The one URI among the subject alternative names of `leaf`.
fn identity(leaf: &X509Certificate<'_>) -> Result<Identity, Refused> {
    let extension = leaf
        .get_extension_unique(&OID_X509_EXT_SUBJECT_ALT_NAME)
        .map_err(|_| Refused)?
        .ok_or(Refused)?;
    let (rest, names) = SubjectAlternativeName::from_der(extension.value).map_err(|_| Refused)?;
    let names = names.general_names;
    // A name that does not parse may be one more URI.
    if !rest.is_empty()
        || names
            .iter()
            .any(|name| matches!(name, GeneralName::Invalid(..)))
    {
        return Err(Refused);
    }
    let mut uris = names.iter().filter_map(|name| {
        if let GeneralName::URI(uri) = name {
            Some(*uri)
        } else {
            None
        }
    });
    match (uris.next(), uris.next()) {
        (Some(uri), None) => Ok(Identity(uri.as_bytes().to_vec())),
        _ => Err(Refused),
    }
}

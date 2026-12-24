//! The authentication plug of
//! [`teatro-router`](teatro_router) for peers that present a client
//! certificate: [`CertificateAuthenticator`].
//!
//! It asks the [`AttributeTable`](teatro_router::authorize::AttributeTable) of
//! `teatro-router` what the border's operator knows about each peer. Pin both,
//! and route [`AuthenticateApi`] to the authenticator and [`AttributesApi`] to
//! the table.
#![no_std]

extern crate alloc;

use alloc::vec::Vec;
use core::convert::Infallible;
use core::future::Future;
use core::marker::PhantomData;
use core::time::Duration;

use derive_where::derive_where;
use hashbrown::HashSet;
use teatro::Clock;
use teatro::Dispatch;
use teatro::Grain;
use teatro::GrainId;
use teatro::LocalDispatch;
use teatro::LocalQuery;
use teatro::Pinned;
use teatro::Query;
use teatro_router::authenticate::Attributes;
use teatro_router::authenticate::Authenticate;
use teatro_router::authenticate::AuthenticateApi;
use teatro_router::authenticate::Credentials;
use teatro_router::authenticate::FrontName;
use teatro_router::authenticate::Identity;
use teatro_router::authenticate::Refused;
use teatro_router::authenticate::Scheme;
use teatro_router::authenticate::Subject;
use teatro_router::authenticate::Vouched;
use teatro_router::authorize::AttributesApi;
use teatro_router::authorize::FindAttributes;
use teatro_router::front::Reach;
use teatro_silo::Client;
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
/// border's [`AttributeTable`](teatro_router::authorize::AttributeTable) lists for its
/// identity, and a policy such as [`RulePolicy`](teatro_router::authorize::RulePolicy)
/// decides what it may do. A peer that the table revokes is refused, and so is
/// every peer while the table gives no answer. The table is asked each time, so
/// [replacing](teatro_router::authorize::AttributeTable#changing-it-while-the-border-runs)
/// it cuts a peer off, or changes what it may do. The subject's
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
    /// Unix epoch, before the [`AttributeTable`](teatro_router::authorize::AttributeTable)
    /// was asked: without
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
        let table = GrainId::<AttributesApi<B>>::new(());
        let taken = Client::new(silo).deliver_call_local(&table, find).await;
        let found = match taken.ok() {
            Some(call) => call.reply().await.ok(),
            None => None,
        };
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

use alloc::vec::Vec;
use core::convert::Infallible;
use core::future::Future;
use core::future::ready;
use core::time::Duration;

use hashbrown::HashMap;
use teatro::Clock;
use teatro::Dispatch;
use teatro::Grain;
use teatro::Pinned;
use teatro::Query;
use x509_parser::asn1_rs::Sequence;
use x509_parser::certificate::X509Certificate;
use x509_parser::certificate::X509CertificateParser;
use x509_parser::extensions::GeneralName;
use x509_parser::extensions::SubjectAlternativeName;
use x509_parser::nom::Parser as _;
use x509_parser::oid_registry::OID_X509_EXT_SUBJECT_ALT_NAME;
use x509_parser::prelude::FromDer as _;
use x509_parser::time::ASN1Time;

use crate::identity::Attributes;
use crate::identity::Authenticate;
use crate::identity::AuthenticateApi;
use crate::identity::Credentials;
use crate::identity::Identity;
use crate::identity::Refused;
use crate::identity::Scheme;
use crate::identity::Subject;

/// What is known about each peer besides its identity: a certificate says
/// who a peer is, and the border's operator what it is.
///
/// ```ignore
/// let attributes = AttributeTable::new()
///     .attribute("spiffe://plant.example/device/7", "role", "thermostat")
///     .attribute("spiffe://plant.example/device/7", "device", encoded_key);
/// ```
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct AttributeTable(HashMap<Identity, Attributes>);

impl AttributeTable {
    /// A table that knows nobody.
    #[must_use]
    pub fn new() -> Self {
        Self::default()
    }

    /// Also give the peer `identity` a value `value` of the attribute `name`,
    /// besides those it has. A value that a
    /// [`KeyRule::EqualsAttribute`](crate::KeyRule::EqualsAttribute) compares
    /// with a key must be encoded in the codec of the border's exports.
    #[must_use]
    pub fn attribute(
        mut self,
        identity: impl Into<Vec<u8>>,
        name: impl Into<Vec<u8>>,
        value: impl Into<Vec<u8>>,
    ) -> Self {
        self.0
            .entry(Identity(identity.into()))
            .or_default()
            .0
            .push((name.into(), value.into()));
        self
    }

    /// The attributes of `identity`: none when the table does not list it.
    #[must_use]
    pub fn attributes(&self, identity: &Identity) -> Attributes {
        self.0.get(identity).cloned().unwrap_or_default()
    }
}

/// Settings of a [`CertificateAuthenticator`].
#[derive(Debug, Clone, Default, PartialEq, Eq, bon::Builder)]
pub struct CertificateAuthenticatorConfig {
    /// The attributes of each peer, by the identity its certificate gives.
    /// A peer the table does not list is still accepted, without attributes.
    #[builder(default)]
    pub attributes: AttributeTable,
}

/// The authentication plug for client certificates.
///
/// **It verifies no certificate**: the transport did, as TLS does with the
/// chain of a client and the proof that it holds the key, against the roots
/// the border trusts for its peers. Credentials of any other
/// [`Scheme`], and those that do not say
/// [`transport_verified`](Credentials::transport_verified), are refused.
///
/// The identity is the one URI among the subject alternative names of the
/// peer's own certificate, the first of the chain, such as a
/// [SPIFFE](https://spiffe.io/) ID its operator issued. A certificate with no
/// URI there, or with several, is refused. So whoever may sign certificates
/// under those roots decides who a peer is.
///
/// The certificate grants nothing: the subject has the attributes the config
/// lists for its identity, and a policy such as
/// [`RulePolicy`](crate::RulePolicy) decides what it may do. The subject's
/// [`renew_after`](Subject::renew_after) is the time left until the
/// certificate's `notAfter`. An expired one is refused.
///
/// It is pinned with its config, and reads the time from the silo's
/// [`Clock`], whose instant must convert into the time since the Unix
/// epoch. **A silo whose clock does not tell that must not use this
/// authenticator**: by a clock that counts from the start of the silo no
/// certificate ever expires. A deployment has to get the time first, from NTP
/// or a real-time clock, or authenticate its peers with a grain of its own.
/// As a guard, a certificate that is not good yet (`notBefore`) by the clock is
/// refused, which such a silo finds of every certificate issued later after
/// 1970 than it has been running. One said to be good since 1970 or before
/// passes. The transport checks both dates too. Where its clock is ahead of the
/// silo's, a certificate issued moments ago may be refused until the silo's
/// clock catches up.
#[derive(Debug, Dispatch)]
pub struct CertificateAuthenticator {
    config: CertificateAuthenticatorConfig,
}

impl Grain for CertificateAuthenticator {
    type Interface = AuthenticateApi;
    type Error = Infallible;
}

impl Pinned for CertificateAuthenticator {}

impl CertificateAuthenticator {
    /// An authenticator with `config`.
    #[must_use]
    pub const fn new(config: CertificateAuthenticatorConfig) -> Self {
        Self { config }
    }

    /// The subject `credentials` establish at `now`, the time since the
    /// Unix epoch.
    ///
    /// # Errors
    ///
    /// [`Refused`] when the credentials are not a certificate chain the
    /// transport verified, or its first certificate names no peer or is not
    /// good at `now`.
    pub fn subject(&self, credentials: &Credentials, now: Duration) -> Result<Subject, Refused> {
        if credentials.scheme != Scheme::Certificate || !credentials.transport_verified {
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
            attributes: self.config.attributes.attributes(&identity),
            identity,
            grants: None,
            revision: good_from,
            renew_after: Some(left),
        })
    }
}

impl<C> Query<Authenticate, C> for CertificateAuthenticator
where
    C: Clock<Instant: Into<Duration>> + Send,
{
    fn query(
        &self,
        msg: Authenticate,
        cx: &mut C,
    ) -> impl Future<Output = Result<Result<Subject, Refused>, Infallible>> + Send {
        ready(Ok(self.subject(&msg.credentials, cx.now().into())))
    }
}

/// Who the peer is whose own certificate, which its transport verified, is
/// the first of `chain`, by the rules of [`CertificateAuthenticator`].
pub(crate) fn named(chain: &[u8]) -> Result<Identity, Refused> {
    identity(&leaf(chain)?)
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

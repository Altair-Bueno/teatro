//! The authentication plug of [`teatro-router`](teatro_router) for peers that
//! present a client certificate: [`CertificateAuthenticator`].
//!
//! Pick it when your peers hold certificates that your own authority issued,
//! such as machines and edge silos over mutual TLS. For bearer tokens, use
//! `teatro-router-token`.
//!
//! # A border that knows its peers
//!
//! A border silo pins the authenticator, the table of what the operator knows
//! about each peer, and a policy that says what they may do. Here the edge
//! silo of one device may call that device and no other.
//!
//! ```no_run
//! use core::time::Duration;
//! use std::time::SystemTime;
//! use std::time::UNIX_EPOCH;
//!
//! use serde::Deserialize;
//! use serde::Serialize;
//! use teatro::time::Clock;
//! use teatro_router::authenticate::AuthenticateApi;
//! use teatro_router::authenticate::Attributes;
//! use teatro_router::authorize::AttributeTable;
//! use teatro_router::authorize::AttributesApi;
//! use teatro_router::authorize::AuthorizeApi;
//! use teatro_router::authorize::Grant;
//! use teatro_router::authorize::KeyRule;
//! use teatro_router::authorize::Rule;
//! use teatro_router::authorize::RulePolicy;
//! use teatro_router::authorize::RulePolicyConfig;
//! use teatro_router::border::encoded_key;
//! use teatro_router_certificate::CertificateAuthenticator;
//! use teatro_postcard::Postcard;
//! use teatro_silo::Boot;
//! use teatro_silo::FrameSize;
//! use teatro_silo::Host;
//! use teatro_silo::HostConfig;
//! use teatro_silo::SendTask;
//! use teatro_silo::Silo;
//! use teatro_silo::SiloConfig;
//! use teatro_silo::Standalone;
//! use teatro_silo::shared;
//! use teatro_tokio::Tokio;
//! use teatro::system::spawn::SpawnApi;
//!
//! #[teatro::interface(
//!     name = "doc.device",
//!     version = 1,
//!     key = u32,
//!     placement = teatro::placement::Anywhere,
//!     derive(Serialize, Deserialize),
//! )]
//! trait DeviceApi {
//!     fn switch(on: bool);
//! }
//!
//! /// Names this border, apart from any other of the same silo.
//! struct Plant;
//!
//! struct Edge {
//!     binding: Tokio,
//!     config: SiloConfig,
//!     spawner: Host<SpawnApi<SendTask>, Self>,
//!     authenticate: Host<AuthenticateApi<Plant>, Self>,
//!     authorize: Host<AuthorizeApi<Plant>, Self>,
//!     attributes: Host<AttributesApi<Plant>, Self>,
//! }
//!
//! impl Silo for Edge {
//!     type Binding = Tokio;
//!     type Flavor = teatro_silo::binding::Shared;
//!     type Cluster = Standalone;
//!
//!     fn binding(&self) -> &Tokio {
//!         &self.binding
//!     }
//!
//!     fn config(&self) -> &SiloConfig {
//!         &self.config
//!     }
//! }
//!
//! // Certificates expire, so this must be the time since the Unix epoch.
//! impl Clock for Edge {
//!     type Instant = Duration;
//!
//!     fn now(&self) -> Duration {
//!         SystemTime::now().duration_since(UNIX_EPOCH).unwrap_or_default()
//!     }
//! }
//!
//! teatro_silo::routes!(Edge {
//!     SpawnApi<SendTask> => spawner,
//!     AuthenticateApi<Plant> => authenticate,
//!     AuthorizeApi<Plant> => authorize,
//!     AttributesApi<Plant> => attributes,
//! });
//! teatro_silo::tasks!(Edge {
//!     pinned CertificateAuthenticator<Plant>,
//!     pinned RulePolicy<Plant>,
//!     pinned AttributeTable<Plant>,
//! });
//!
//! #[tokio::main]
//! async fn main() -> Result<(), Box<dyn std::error::Error>> {
//!     // What the operator knows: who belongs to which device.
//!     let table = AttributeTable::new().attribute(
//!         "spiffe://plant.example/edge/7",
//!         "device",
//!         encoded_key::<DeviceApi, _>(&Postcard, &7, FrameSize { first: 16, limit: 64 })?,
//!     );
//!     // What that lets them do: switch the device listed for them.
//!     let own = KeyRule::EqualsAttribute(b"device".to_vec());
//!     let policy = RulePolicy::new(
//!         RulePolicyConfig::builder()
//!             .rules(vec![Rule {
//!                 attributes: Attributes::default(),
//!                 grants: vec![Grant::call::<DeviceApi, Switch>(own)],
//!             }])
//!             .build(),
//!     );
//!
//!     let config = HostConfig::default;
//!     let mut boot = Boot::new();
//!     let silo: &'static Edge = Box::leak(Box::new(Edge {
//!         binding: Tokio::new(tokio::runtime::Handle::current()),
//!         config: SiloConfig::default(),
//!         spawner: shared::spawner(&mut boot, config()),
//!         authenticate: shared::pin_all(&mut boot, config(), CertificateAuthenticator::default()),
//!         authorize: shared::pin_all(&mut boot, config(), policy),
//!         attributes: shared::pin_all(&mut boot, config(), table),
//!     }));
//!     let _running = boot.start(silo)?;
//!     Ok(())
//! }
//! ```
//!
//! To let the peers in, host the router's sessions and serve the border with
//! `teatro-router-tonic`.
//!
//! # What a peer must present
//!
//! A certificate chain, its own certificate first. **The crate verifies no
//! certificate**: whoever [vouches](Credentials::vouched) for it did, the chain
//! and the proof that the peer holds its key, against the roots the border
//! trusts for its peers. That is the [transport](Vouched::Transport), as TLS
//! does, or one of the
//! [`fronts`](CertificateAuthenticatorConfig::fronts) it is configured with,
//! such as a proxy that ends TLS. Credentials of any other [`Scheme`], and
//! those that [nobody](Vouched::Nobody) or another front vouches for, are
//! refused.
//!
//! The peer's identity is the one URI among the subject alternative names of
//! its own certificate, such as a [SPIFFE](https://spiffe.io/) ID its operator
//! issued. A certificate with no URI there, or with several, is refused. So
//! whoever may sign certificates under those roots decides who a peer is.
//!
//! # What a peer may do
//!
//! The certificate grants nothing. The subject has the attributes that the
//! border's [`AttributeTable`](teatro_router::authorize::AttributeTable) lists for its
//! identity, and a policy such as [`RulePolicy`](teatro_router::authorize::RulePolicy)
//! decides what that permits. A peer that the table revokes is refused, and so
//! is every peer while the table gives no answer. The table is asked each time,
//! so
//! [replacing](teatro_router::authorize::AttributeTable#changing-it-while-the-border-runs)
//! it cuts a peer off, or changes what it may do.
//!
//! # Time
//!
//! The authenticator reads the silo's [`Clock`], whose
//! instant must convert into the time since the Unix epoch. **A silo whose
//! clock does not tell that must not use this authenticator**: by a clock that
//! counts from the start of the silo no certificate ever expires. A deployment
//! has to get the time first, from NTP or a real-time clock, or authenticate
//! its peers with a grain of its own.
//!
//! - An expired certificate is refused, and the subject's
//!   [`renew_after`](Subject::renew_after) is the time left until its
//!   `notAfter`.
//! - As a guard, a certificate that is not good yet (`notBefore`) by the clock
//!   is refused, which a silo that counts from its start finds of every
//!   certificate issued later after 1970 than it has been running. One said to
//!   be good since 1970 or before passes.
//! - Whoever vouches for the certificate checks both dates too. Where its clock
//!   is ahead of the silo's, a certificate issued moments ago may be refused
//!   until the silo's clock catches up.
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

/// The authentication plug for client certificates, to pin next to its
/// [`AttributeTable`](teatro_router::authorize::AttributeTable).
///
/// **It verifies no certificate**, and needs a silo whose clock tells the
/// time since the Unix epoch. The [crate page](crate) says what a peer must
/// present and what it may then do.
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

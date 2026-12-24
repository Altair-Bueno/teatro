//! The authentication plug of [`teatro-router`](teatro_router) for JSON Web
//! Tokens.
//!
//! Use it when peers of a border present bearer tokens. A
//! [`TokenAuthenticator`] turns each into a subject: its identity, the
//! attributes made from its claims, and the grants of its scopes.
//!
//! ```
//! use jsonwebtoken::{Algorithm, DecodingKey};
//! use teatro_postcard::Postcard;
//! use teatro_router::authorize::{Grant, KeyRule};
//! use teatro_router_token::{
//!     ClaimAttribute, GrantTable, TokenAuthenticator, TokenAuthenticatorConfig, TokenKey,
//! };
//!
//! #[teatro::interface(name = "doc.device", version = 1, key = String, placement = teatro::placement::Anywhere)]
//! trait DeviceApi {
//!     fn switch(on: bool);
//! }
//!
//! /// Names the border.
//! struct Home;
//!
//! # fn main() {
//! // A token with this scope may switch the device its `device` claim names.
//! let switch = Grant::call::<DeviceApi, Switch>(KeyRule::EqualsAttribute(b"device".to_vec()));
//! let config = TokenAuthenticatorConfig::builder()
//!     .keys(vec![TokenKey {
//!         id: Some("2026".into()),
//!         algorithm: Algorithm::HS256,
//!         key: DecodingKey::from_secret(b"a secret shared with the issuer").unwrap(),
//!     }])
//!     .issuers(vec!["https://issuer.example".into()])
//!     .audiences(vec!["home".into()])
//!     .attributes(vec![ClaimAttribute::encoded::<String, _>("device", "device", Postcard)])
//!     .grants(GrantTable::new().scope("device:switch", switch))
//!     .build();
//! let plug = TokenAuthenticator::<Home>::new(config);
//! # }
//! ```
//!
//! Pin the plug on the border silo and route
//! [`AuthenticateApi<Home>`](AuthenticateApi) to it. The
//! [crate page of teatro-router](teatro_router#a-border-that-reaches-one-grain)
//! shows a whole border.
//!
//! An attribute that a [`KeyRule::EqualsAttribute`] compares with a key must
//! be encoded as the key is, in the codec of the border's exports: that is what
//! [`ClaimAttribute::encoded`] does. [`ClaimAttribute::text`] gives the bare
//! UTF-8 bytes. A codec such as `Postcard` writes a length first, so these are
//! not the encoding of the same string, and the rule denies the key.
//!
//! # Revoking a token
//!
//! **A token is accepted until it expires**, as nothing in it says that it was
//! revoked. An application that has to revoke one pins a plug of its own for
//! the border's [`AuthenticateApi`] instead. For each question that plug looks
//! up whether the token, such as by its `jti` or its digest, or its subject was
//! revoked, and refuses it then. It leaves the rest to
//! [`TokenAuthenticator::subject`]. The list belongs in a grain that the plug
//! asks and the operator's code changes. Then
//! [`reauthenticate`](teatro_router::border::reauthenticate) has the open
//! sessions ask the plug again.
//!
//! [`KeyRule::EqualsAttribute`]: teatro_router::authorize::KeyRule::EqualsAttribute
#![no_std]

extern crate alloc;

use alloc::string::String;
use alloc::sync::Arc;
use alloc::vec::Vec;
use core::convert::Infallible;
use core::fmt;
use core::future::Future;
use core::future::ready;
use core::marker::PhantomData;
use core::time::Duration;

use derive_where::derive_where;
use hashbrown::HashMap;
use jsonwebtoken::Algorithm;
use jsonwebtoken::DecodingKey;
use jsonwebtoken::Validation;
use serde::de::DeserializeOwned;
use serde_json::Map;
use serde_json::Value;
use teatro::Clock;
use teatro::Dispatch;
use teatro::Grain;
use teatro::LocalDispatch;
use teatro::LocalQuery;
use teatro::Pinned;
use teatro::Query;
use teatro::runtime::Encode;
use teatro_router::authenticate::Attributes;
use teatro_router::authenticate::Authenticate;
use teatro_router::authenticate::AuthenticateApi;
use teatro_router::authenticate::Credentials;
use teatro_router::authenticate::Identity;
use teatro_router::authenticate::Refused;
use teatro_router::authenticate::Scheme;
use teatro_router::authenticate::Subject;
use teatro_router::authorize::Grant;
use teatro_silo::FrameSize;
use teatro_silo::encode_growing;

/// A key tokens may be signed with.
#[derive(Clone)]
pub struct TokenKey {
    /// The `kid` a token's header names for this key, or `None` for a key
    /// tried on tokens that name none.
    pub id: Option<String>,
    /// The algorithm tokens signed with it must declare.
    pub algorithm: Algorithm,
    /// The key that verifies their signatures.
    pub key: DecodingKey,
}

impl fmt::Debug for TokenKey {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("TokenKey")
            .field("id", &self.id)
            .field("algorithm", &self.algorithm)
            .finish_non_exhaustive()
    }
}

/// Turns a claim's JSON value into an attribute value, given how large
/// it may be.
type Encoder = Arc<dyn Fn(&Value, FrameSize) -> Option<Vec<u8>> + Send + Sync>;

/// A claim of a token that becomes an attribute of its subject.
#[derive(Clone)]
pub struct ClaimAttribute {
    /// The claim.
    pub claim: String,
    /// The attribute it becomes.
    pub attribute: Vec<u8>,
    encode: Encoder,
}

impl fmt::Debug for ClaimAttribute {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("ClaimAttribute")
            .field("claim", &self.claim)
            .field("attribute", &self.attribute)
            .finish_non_exhaustive()
    }
}

impl ClaimAttribute {
    /// Claim `claim`, read as a `T` and encoded in `codec`, becomes
    /// attribute `attribute`: what a
    /// [`KeyRule::EqualsAttribute`](teatro_router::authorize::KeyRule::EqualsAttribute)
    /// needs
    /// when `T` is the key of an interface and `codec` the one its exports
    /// use. A claim that is not a `T` gives no attribute.
    #[must_use]
    pub fn encoded<T, D>(claim: impl Into<String>, attribute: impl Into<Vec<u8>>, codec: D) -> Self
    where
        T: DeserializeOwned,
        D: Encode<T> + Send + Sync + 'static,
    {
        Self {
            claim: claim.into(),
            attribute: attribute.into(),
            encode: Arc::new(move |value, size: FrameSize| {
                let value = T::deserialize(value).ok()?;
                encode_growing(size.first, size.limit, |buffer| {
                    codec.encode(&value, buffer)
                })
                .ok()
            }),
        }
    }

    /// Claim `claim`, a string, becomes attribute `attribute` as its UTF-8
    /// bytes. A claim that is not a string gives no attribute.
    ///
    /// Not for a
    /// [`KeyRule::EqualsAttribute`](teatro_router::authorize::KeyRule::EqualsAttribute)
    /// under a codec such as `Postcard`, which writes a length first: use
    /// [`encoded`](Self::encoded).
    #[must_use]
    pub fn text(claim: impl Into<String>, attribute: impl Into<Vec<u8>>) -> Self {
        Self {
            claim: claim.into(),
            attribute: attribute.into(),
            encode: Arc::new(|value, size: FrameSize| {
                let text = value.as_str()?;
                (text.len() <= size.limit).then(|| text.as_bytes().to_vec())
            }),
        }
    }
}

/// What each scope of a token grants: built in Rust, with the typed
/// fingerprints of [`Grant`]. See [the crate page](crate) for an example.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct GrantTable(HashMap<String, Vec<Grant>>);

impl GrantTable {
    /// A table granting nothing.
    #[must_use]
    pub fn new() -> Self {
        Self::default()
    }

    /// Also let scope `scope` grant `grant`.
    #[must_use]
    pub fn scope(mut self, scope: impl Into<String>, grant: Grant) -> Self {
        self.0.entry(scope.into()).or_default().push(grant);
        self
    }

    /// What the scopes `scopes` grant together.
    pub fn grants<'a>(
        &'a self,
        scopes: impl IntoIterator<Item = &'a str>,
    ) -> impl Iterator<Item = &'a Grant> {
        scopes
            .into_iter()
            .filter_map(|scope| self.0.get(scope))
            .flatten()
    }
}

/// Settings of a [`TokenAuthenticator`]: which keys, issuers and audiences
/// it accepts, and how a token's claims become a subject.
#[derive(Debug, Clone, bon::Builder)]
pub struct TokenAuthenticatorConfig {
    /// The keys tokens may be signed with. None by default. A token is checked
    /// against the first key whose [`id`](TokenKey::id) and algorithm are those
    /// its header names, an id of `None` for a header without a `kid`. A second
    /// key with the same id and algorithm is never tried, so tokens it signed
    /// are refused: during a rotation give each key its own `kid`.
    #[builder(default)]
    pub keys: Vec<TokenKey>,
    /// The issuers whose tokens are accepted, as their `iss`. None by default,
    /// and then every token is refused.
    #[builder(default)]
    pub issuers: Vec<String>,
    /// The audiences a token must name one of in its `aud`. None by default,
    /// and then every token is refused.
    #[builder(default)]
    pub audiences: Vec<String>,
    /// How far the border's clock may be behind or ahead of the issuer's
    /// when checking `exp` and `nbf`. Default 60 s. A token stays good until
    /// `exp` plus this.
    #[builder(default = Duration::from_secs(60))]
    pub leeway: Duration,
    /// The claim whose string value is the subject's identity. Default `sub`. A
    /// token without it is refused.
    #[builder(default = String::from("sub"))]
    pub identity_claim: String,
    /// The claim listing the token's scopes: a string of scopes separated
    /// by spaces, or an array of strings. Default `scope`.
    #[builder(default = String::from("scope"))]
    pub scope_claim: String,
    /// The claims that become attributes of the subject.
    #[builder(default)]
    pub attributes: Vec<ClaimAttribute>,
    /// How large an attribute value a claim may give, in bytes, and the size of
    /// the first buffer tried for one. Default 1024 and 16 bytes. A longer
    /// value gives no attribute.
    #[builder(default = FrameSize { first: 16, limit: 1024 })]
    pub attribute_size: FrameSize,
    /// What each scope grants.
    #[builder(default)]
    pub grants: GrantTable,
}

/// The authentication plug for JSON Web Tokens.
///
/// It verifies a bearer token's signature with the keys of its config and
/// requires `exp`, `iss` and `aud`. It checks `exp` and `nbf` against the
/// silo's [`Clock`], whose instant must convert into the time since the Unix
/// epoch. The subject's [`renew_after`](Subject::renew_after) is the time left
/// until `exp`, plus the leeway. Its grants are those of the token's scopes,
/// which [`GrantsFromSubject`](teatro_router::authorize::GrantsFromSubject)
/// enforces.
///
/// It checks the signature itself, whoever
/// [vouched](Credentials::vouched) for the token. **It accepts a token until
/// that expires**: see [revoking a token](crate#revoking-a-token).
#[derive_where(Debug)]
#[derive(LocalDispatch, Dispatch)]
pub struct TokenAuthenticator<B> {
    config: TokenAuthenticatorConfig,
    border: PhantomData<fn() -> B>,
}

impl<B: 'static> Grain for TokenAuthenticator<B> {
    type Interface = AuthenticateApi<B>;
    type Error = Infallible;
}

impl<B: 'static> Pinned for TokenAuthenticator<B> {}

impl<B> TokenAuthenticator<B> {
    /// An authenticator with `config`.
    #[must_use]
    pub const fn new(config: TokenAuthenticatorConfig) -> Self {
        Self {
            config,
            border: PhantomData,
        }
    }

    /// The subject `credentials` establish at `now`, the time since the
    /// Unix epoch.
    ///
    /// # Errors
    ///
    /// [`Refused`] when the credentials are not a bearer token this
    /// authenticator accepts at `now`.
    pub fn subject(&self, credentials: &Credentials, now: Duration) -> Result<Subject, Refused> {
        if credentials.scheme != Scheme::BEARER {
            return Err(Refused);
        }
        let config = &self.config;
        if config.issuers.is_empty() || config.audiences.is_empty() {
            return Err(Refused);
        }
        let token = credentials.presented.as_slice();
        let header = jsonwebtoken::decode_header(token).map_err(|_| Refused)?;
        let key = config
            .keys
            .iter()
            .find(|key| key.id == header.kid && key.algorithm == header.alg)
            .ok_or(Refused)?;
        let mut validation = Validation::new(key.algorithm);
        validation.validate_exp = false;
        validation.validate_nbf = false;
        validation.leeway = 0;
        validation.set_issuer(&config.issuers);
        validation.set_audience(&config.audiences);
        validation.set_required_spec_claims(&["exp", "iss", "aud"]);
        let claims = jsonwebtoken::decode::<Map<String, Value>>(token, &key.key, &validation)
            .map_err(|_| Refused)?
            .claims;
        let seconds = |claim: &str| {
            claims
                .get(claim)
                .and_then(Value::as_u64)
                .map(Duration::from_secs)
        };
        let good_until = seconds("exp").ok_or(Refused)?.saturating_add(config.leeway);
        if now >= good_until {
            return Err(Refused);
        }
        if seconds("nbf").is_some_and(|nbf| nbf > now.saturating_add(config.leeway)) {
            return Err(Refused);
        }
        let identity = claims
            .get(&config.identity_claim)
            .and_then(Value::as_str)
            .ok_or(Refused)?;
        let attributes = config
            .attributes
            .iter()
            .filter_map(|wanted| {
                let value = claims.get(&wanted.claim)?;
                let encoded = (wanted.encode)(value, config.attribute_size)?;
                Some((wanted.attribute.clone(), encoded))
            })
            .collect();
        let scopes: Vec<&str> = match claims.get(&config.scope_claim) {
            Some(Value::String(scopes)) => scopes.split(' ').collect(),
            Some(Value::Array(scopes)) => scopes.iter().filter_map(Value::as_str).collect(),
            Some(_) | None => Vec::new(),
        };
        Ok(Subject {
            identity: Identity(identity.as_bytes().to_vec()),
            attributes: Attributes(attributes),
            grants: Some(config.grants.grants(scopes).cloned().collect()),
            revision: seconds("iat").map_or(0, |iat| iat.as_secs()),
            renew_after: Some(good_until.saturating_sub(now)),
        })
    }
}

impl<B: 'static, C> LocalQuery<Authenticate, C> for TokenAuthenticator<B>
where
    C: Clock<Instant: Into<Duration>>,
{
    fn query(
        &self,
        msg: Authenticate,
        cx: &mut C,
    ) -> impl Future<Output = Result<Result<Subject, Refused>, Infallible>> {
        ready(Ok(self.subject(&msg.credentials, cx.now().into())))
    }
}

impl<B: 'static, C> Query<Authenticate, C> for TokenAuthenticator<B>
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

//! What the plug for JSON Web Tokens makes of a token, against keys that are
//! test fixtures.

#![expect(clippy::unwrap_used, reason = "test fixtures fail loudly")]

use core::time::Duration;

use jsonwebtoken::Algorithm;
use jsonwebtoken::DecodingKey;
use jsonwebtoken::EncodingKey;
use serde_json::Value;
use serde_json::json;
use teatro_postcard::Postcard;
use teatro_router::authenticate::Credentials;
use teatro_router::authenticate::Refused;
use teatro_router::authorize::Grant;
use teatro_router::authorize::KeyRule;
use teatro_router_fixtures::silo::Add;
use teatro_router_fixtures::silo::CounterApi;
use teatro_router_fixtures::silo::EPOCH;
use teatro_router_fixtures::silo::Get;
use teatro_router_fixtures::silo::Hold;
use teatro_router_fixtures::silo::Plant;
use teatro_router_fixtures::silo::encoded;
use teatro_router_jsonwebtoken::ClaimAttribute;
use teatro_router_jsonwebtoken::GrantTable;
use teatro_router_jsonwebtoken::TokenAuthenticator;
use teatro_router_jsonwebtoken::TokenAuthenticatorConfig;
use teatro_router_jsonwebtoken::TokenKey;

const SECRET: &[u8] = b"a key only the issuer and the border know";
const ISSUER: &str = "https://issuer.test";
const AUDIENCE: &str = "teatro-border";

fn authenticator(leeway: Duration) -> TokenAuthenticator<Plant> {
    let own = || KeyRule::EqualsAttribute(b"device".to_vec());
    let grants = GrantTable::new()
        .scope("counter:add", Grant::call::<CounterApi, Add>(own()))
        .scope("counter:add", Grant::send::<CounterApi, Add>(own()))
        .scope("counter:read", Grant::call::<CounterApi, Get>(KeyRule::Any))
        .scope("counter:hold", Grant::call::<CounterApi, Hold>(own()));
    TokenAuthenticator::new(
        TokenAuthenticatorConfig::builder()
            .keys(vec![TokenKey {
                id: None,
                algorithm: Algorithm::HS256,
                key: DecodingKey::from_secret(SECRET).unwrap(),
            }])
            .issuers(vec![ISSUER.to_owned()])
            .audiences(vec![AUDIENCE.to_owned()])
            .leeway(leeway)
            .attributes(vec![ClaimAttribute::encoded::<u32, _>(
                "device", "device", Postcard,
            )])
            .grants(grants)
            .build(),
    )
}

/// The claims of a token for device 7 of `sub` with `scope`, good from
/// `nbf` to `exp` seconds after the border started.
fn claims(sub: &str, scope: &str, exp: u64) -> Value {
    json!({
        "sub": sub,
        "iss": ISSUER,
        "aud": AUDIENCE,
        "exp": EPOCH.as_secs() + exp,
        "iat": EPOCH.as_secs(),
        "scope": scope,
        "device": 7,
    })
}

fn signed(claims: &Value, secret: &[u8]) -> String {
    let header = jsonwebtoken::Header::new(Algorithm::HS256);
    jsonwebtoken::encode(&header, claims, &EncodingKey::from_secret(secret).unwrap()).unwrap()
}

fn token(sub: &str, scope: &str, exp: u64) -> String {
    signed(&claims(sub, scope, exp), SECRET)
}

#[test]
fn the_authenticator_checks_the_signature_and_the_times_itself() {
    let authenticator = authenticator(Duration::from_secs(5));
    let at = |offset: u64| EPOCH + Duration::from_secs(offset);
    let good = token("alice", "counter:add", 60);
    let subject = authenticator.subject(&Credentials::bearer(good.clone().into_bytes()), at(0));
    let subject = subject.unwrap();
    assert_eq!(subject.renew_after, Some(Duration::from_secs(65)));
    assert_eq!(
        subject.attributes.values(b"device").collect::<Vec<_>>(),
        [encoded(&7_u32).as_slice()]
    );
    assert_eq!(subject.grants.map(|grants| grants.len()), Some(2));
    let refused = |token: &str, now| {
        authenticator.subject(&Credentials::bearer(token.as_bytes().to_vec()), now)
    };
    assert_eq!(
        refused(&good, at(64)).map(|subject| subject.renew_after),
        Ok(Some(Duration::from_secs(1)))
    );
    assert_eq!(
        refused(&good, at(65)),
        Err(Refused),
        "a token past exp and the leeway was accepted"
    );
    let forged = signed(
        &claims("alice", "counter:add", 60),
        b"a key mallory made up",
    );
    assert_eq!(
        refused(&forged, at(0)),
        Err(Refused),
        "a token with a forged signature was accepted"
    );
    let mut early = claims("alice", "counter:add", 60);
    early["nbf"] = json!(EPOCH.as_secs() + 10);
    let early = signed(&early, SECRET);
    assert_eq!(
        refused(&early, at(4)),
        Err(Refused),
        "a token was accepted before nbf and the leeway"
    );
    assert!(refused(&early, at(5)).is_ok());
    let mut anonymous = claims("alice", "counter:add", 60);
    anonymous.as_object_mut().unwrap().remove("sub");
    assert_eq!(refused(&signed(&anonymous, SECRET), at(0)), Err(Refused));
}

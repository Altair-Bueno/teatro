//! The HTTP front-end with JSON Web Tokens whose claims both authenticate
//! and authorise, against keys that are test fixtures.

use alloc::sync::Arc;
use core::time::Duration;

use axum::Router;
use axum::body::Body;
use axum::http::HeaderValue;
use axum::http::Request;
use axum::http::StatusCode;
use jsonwebtoken::Algorithm;
use jsonwebtoken::DecodingKey;
use jsonwebtoken::EncodingKey;
use serde::Serialize;
use serde_json::Value;
use serde_json::json;
use teatro::Message;
use teatro_postcard::Postcard;
use teatro_router::ClaimAttribute;
use teatro_router::Credentials;
use teatro_router::Grant;
use teatro_router::GrantTable;
use teatro_router::GrantsFromSubject;
use teatro_router::KeyRule;
use teatro_router::Reauthenticate;
use teatro_router::Refused;
use teatro_router::RouterConfig;
use teatro_router::TokenAuthenticator;
use teatro_router::TokenAuthenticatorConfig;
use teatro_router::TokenKey;
use teatro_router::http::HttpConfig;
use teatro_router::http::REFRESHES;
use teatro_router::http::front;
use teatro_router::reauthenticate;
use teatro_silo::Capacity;
use teatro_silo::DrainConfig;
use teatro_silo::HostConfig;
use teatro_silo::shared;
use tower::ServiceExt as _;

use crate::plugs::Challenging;
use crate::silo::Add;
use crate::silo::CounterApi;
use crate::silo::EPOCH;
use crate::silo::Get;
use crate::silo::Hold;
use crate::silo::Plant;
use crate::silo::Started;
use crate::silo::encoded;
use crate::silo::start_with;

const SECRET: &[u8] = b"a key only the issuer and the border know";
const ISSUER: &str = "https://issuer.test";
const AUDIENCE: &str = "teatro-border";

pub(crate) fn authenticator(leeway: Duration) -> TokenAuthenticator<Plant> {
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

/// A border with the HTTP front-end, tokens verified with no leeway.
fn border(router: RouterConfig) -> (Started, Router) {
    border_with(router, HostConfig::default())
}

/// [`border`], with the counters hosted with `hosted`.
fn border_with(router: RouterConfig, hosted: HostConfig) -> (Started, Router) {
    let started = start_with(router, hosted, |boot| {
        (
            shared::pin_all(boot, HostConfig::default(), authenticator(Duration::ZERO)),
            shared::pin_all(boot, HostConfig::default(), GrantsFromSubject::new()),
        )
    });
    let http = front::<Plant, _>(
        started.silo,
        router,
        Arc::clone(&started.exports),
        HttpConfig::default(),
    );
    (started, http)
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

pub(crate) fn token(sub: &str, scope: &str, exp: u64) -> String {
    signed(&claims(sub, scope, exp), SECRET)
}

/// A request to `endpoint` (`call` or `send`) of message `M` for counter
/// `key`, with `token` and `refreshes`, if any.
fn request<M: Message + Serialize>(
    endpoint: &str,
    key: u32,
    msg: &M,
    token: Option<&str>,
    refreshes: Option<&str>,
) -> Request<Body> {
    let uri = format!(
        "/{endpoint}/{}/{}/{}",
        <CounterApi as teatro::GrainInterface>::NAME,
        M::NAME,
        hex::encode(encoded(&key))
    );
    let mut request = Request::post(uri);
    if let Some(token) = token {
        request = request.header("authorization", format!("Bearer {token}"));
    }
    if let Some(refreshes) = refreshes {
        request = request.header(REFRESHES, refreshes);
    }
    request.body(Body::from(encoded(msg))).unwrap()
}

/// Send `request` and read the status and body of the response.
async fn send(http: &Router, request: Request<Body>) -> (StatusCode, Vec<u8>) {
    let response = http.clone().oneshot(request).await.unwrap();
    let status = response.status();
    let body = axum::body::to_bytes(response.into_body(), usize::MAX)
        .await
        .unwrap();
    (status, body.to_vec())
}

async fn call<M: Message + Serialize>(
    http: &Router,
    key: u32,
    msg: &M,
    token: &str,
) -> (StatusCode, Vec<u8>) {
    send(http, request("call", key, msg, Some(token), None)).await
}

fn ok(count: u32) -> (StatusCode, Vec<u8>) {
    (StatusCode::OK, encoded(&count))
}

fn status(status: StatusCode) -> (StatusCode, Vec<u8>) {
    (status, Vec::new())
}

#[tokio::test(start_paused = true)]
async fn requests_without_a_valid_token_are_refused() {
    let (mut border, http) = border(RouterConfig::default());
    let good = claims("alice", "counter:add", 60);
    let mut wrong_audience = good.clone();
    wrong_audience["aud"] = json!("another-border");
    let mut wrong_issuer = good.clone();
    wrong_issuer["iss"] = json!("https://mallory.test");
    let mut not_yet = good.clone();
    not_yet["nbf"] = json!(EPOCH.as_secs() + 30);
    let refused = [
        signed(&good, b"a key mallory made up"),
        signed(&wrong_audience, SECRET),
        signed(&wrong_issuer, SECRET),
        signed(&not_yet, SECRET),
        "not.a.token".to_owned(),
    ];
    let unauthorized = status(StatusCode::UNAUTHORIZED);
    assert_eq!(
        send(&http, request("call", 7, &Add { n: 1 }, None, None)).await,
        unauthorized
    );
    for token in refused {
        assert_eq!(
            call(&http, 7, &Add { n: 1 }, &token).await,
            unauthorized,
            "{token} was accepted"
        );
    }
    assert_eq!(
        border.seen(),
        [],
        "a request without a valid token reached a counter"
    );
}

/// RFC 9470: the client has to sign its user in anew, which is not what a
/// client without a token it could use is told.
#[tokio::test(start_paused = true)]
async fn a_challenged_request_asks_for_a_stronger_authentication() {
    let router = RouterConfig::default();
    for keyed in [false, true] {
        let started = start_with(router, HostConfig::default(), |boot| {
            (
                shared::pin_all(boot, HostConfig::default(), authenticator(Duration::ZERO)),
                shared::pin_all(boot, HostConfig::default(), Challenging { keyed }),
            )
        });
        let http = front::<Plant, _>(
            started.silo,
            router,
            Arc::clone(&started.exports),
            HttpConfig::default(),
        );
        let alice = token("alice", "counter:read", 600);
        for (token, status, challenge) in [
            (
                Some(alice.as_str()),
                StatusCode::UNAUTHORIZED,
                r#"Bearer error="insufficient_user_authentication""#,
            ),
            (None, StatusCode::UNAUTHORIZED, "Bearer"),
        ] {
            let asked = request("call", 7, &Get, token, None);
            let response = http.clone().oneshot(asked).await.unwrap();
            assert_eq!(response.status(), status, "keyed: {keyed}");
            assert_eq!(
                response.headers().get("www-authenticate"),
                Some(&HeaderValue::from_static(challenge)),
                "keyed: {keyed}"
            );
        }
    }
}

/// A client may send a call answered `503` again; one answered `502` may
/// have run.
#[tokio::test(start_paused = true)]
async fn calls_refused_and_calls_without_a_reply_answer_different_statuses() {
    let hosted = HostConfig::builder().mailbox(Capacity::ONE).build();
    let (mut border, http) = border_with(RouterConfig::default(), hosted);
    let alice = token("alice", "counter:hold counter:read", 600);
    let hold = {
        let (http, alice) = (http.clone(), alice.clone());
        tokio::spawn(async move { call(&http, 7, &Hold, &alice).await })
    };
    for _ in 0..1000 {
        if border.seen().contains(&(7, Hold::NAME)) {
            break;
        }
        tokio::time::sleep(Duration::from_millis(1)).await;
    }
    let queued = {
        let (http, alice) = (http.clone(), alice.clone());
        tokio::spawn(async move { call(&http, 7, &Get, &alice).await })
    };
    tokio::time::sleep(Duration::from_millis(10)).await;
    assert_eq!(
        call(&http, 7, &Get, &alice).await,
        status(StatusCode::SERVICE_UNAVAILABLE),
        "a call no mailbox had room for"
    );
    assert_eq!(
        hold.await.unwrap(),
        status(StatusCode::BAD_GATEWAY),
        "a call whose grain never answered"
    );
    queued.abort();
}

#[tokio::test(start_paused = true)]
async fn a_token_calling_what_its_scopes_grant_is_served() {
    let (mut border, http) = border(RouterConfig::default());
    let alice = token("alice", "counter:add counter:read", 60);
    assert_eq!(call(&http, 7, &Add { n: 2 }, &alice).await, ok(2));
    let sent = send(&http, request("send", 7, &Add { n: 3 }, Some(&alice), None)).await;
    assert_eq!(sent, status(StatusCode::ACCEPTED));
    assert_eq!(call(&http, 7, &Get, &alice).await, ok(5));
    assert_eq!(
        border.seen(),
        [(7, Add::NAME), (7, Add::NAME), (7, Get::NAME)]
    );
}

#[tokio::test(start_paused = true)]
async fn a_token_calling_what_its_scopes_do_not_grant_is_refused_unseen() {
    let (mut border, http) = border(RouterConfig::default());
    let reader = token("alice", "counter:read", 60);
    assert_eq!(
        call(&http, 7, &Add { n: 1 }, &reader).await,
        status(StatusCode::FORBIDDEN)
    );
    let reset = send(
        &http,
        request("call", 7, &crate::silo::Reset, Some(&reader), None),
    )
    .await;
    assert_eq!(reset, status(StatusCode::FORBIDDEN));
    assert_eq!(
        border.seen(),
        [],
        "a counter saw a message the token does not grant"
    );
}

#[tokio::test(start_paused = true)]
async fn a_token_for_key_7_cannot_reach_key_8() {
    let (mut border, http) = border(RouterConfig::default());
    let alice = token("alice", "counter:add", 60);
    assert_eq!(
        call(&http, 8, &Add { n: 1 }, &alice).await,
        status(StatusCode::FORBIDDEN)
    );
    assert_eq!(
        border.seen(),
        [],
        "counter 8 saw a call of device 7's token"
    );
}

#[tokio::test(start_paused = true)]
async fn an_expired_token_is_refused() {
    let (mut border, http) = border(RouterConfig::default());
    tokio::time::advance(Duration::from_secs(61)).await;
    let expired = token("alice", "counter:add", 60);
    assert_eq!(
        call(&http, 7, &Add { n: 1 }, &expired).await,
        status(StatusCode::UNAUTHORIZED)
    );
    assert_eq!(border.seen(), []);
}

#[tokio::test(start_paused = true)]
async fn a_token_that_expires_mid_flight_answers_admitted_calls_and_refuses_new_ones() {
    let (mut border, http) = border(RouterConfig::default());
    let short = token("alice", "counter:hold counter:read", 10);
    let held = {
        let (http, short) = (http.clone(), short.clone());
        tokio::spawn(async move { call(&http, 7, &Hold, &short).await })
    };
    for _ in 0..1000 {
        if border.seen().contains(&(7, Hold::NAME)) {
            break;
        }
        tokio::time::sleep(Duration::from_millis(1)).await;
    }
    tokio::time::advance(Duration::from_secs(11)).await;
    assert_eq!(
        call(&http, 7, &Get, &short).await,
        status(StatusCode::UNAUTHORIZED),
        "an expired token was served"
    );
    assert!(border.gate.send(5).is_ok());
    assert_eq!(
        held.await.unwrap(),
        ok(5),
        "a call admitted before the expiry lost its answer"
    );
    assert_eq!(border.seen(), []);
}

#[tokio::test(start_paused = true)]
async fn a_refresh_that_narrows_grants_takes_effect_at_once() {
    let (mut border, http) = border(RouterConfig::default());
    let wide = token("alice", "counter:add counter:read", 60);
    let narrow = token("alice", "counter:read", 120);
    assert_eq!(call(&http, 7, &Add { n: 1 }, &wide).await, ok(1));
    let refreshed = send(&http, request("call", 7, &Get, Some(&narrow), Some(&wide))).await;
    assert_eq!(refreshed, ok(1));
    let forbidden = status(StatusCode::FORBIDDEN);
    assert_eq!(
        call(&http, 7, &Add { n: 1 }, &wide).await,
        forbidden,
        "the replaced token kept its grants"
    );
    assert_eq!(call(&http, 7, &Add { n: 1 }, &narrow).await, forbidden);
    assert_eq!(border.seen(), [(7, Add::NAME), (7, Get::NAME)]);
}

#[tokio::test(start_paused = true)]
async fn a_replaced_token_does_not_outlive_its_own_expiry() {
    let (_border, http) = border(RouterConfig::default());
    let old = token("alice", "counter:read", 10);
    let new = token("alice", "counter:read", 120);
    assert_eq!(call(&http, 7, &Get, &old).await, ok(0));
    assert_eq!(
        send(&http, request("call", 7, &Get, Some(&new), Some(&old))).await,
        ok(0)
    );
    tokio::time::advance(Duration::from_secs(30)).await;
    assert_eq!(
        call(&http, 7, &Get, &old).await,
        status(StatusCode::UNAUTHORIZED),
        "the refresh kept the old token past its exp"
    );
    assert_eq!(call(&http, 7, &Get, &new).await, ok(0));
}

#[tokio::test(start_paused = true)]
async fn a_replaced_token_cannot_reopen_its_session_once_idle() {
    let idle = Duration::from_secs(1);
    let (mut border, http) = border(RouterConfig::builder().session_idle(idle).build());
    let wide = token("alice", "counter:add counter:read", 60);
    let narrow = token("alice", "counter:read", 60);
    assert_eq!(call(&http, 7, &Add { n: 1 }, &wide).await, ok(1));
    assert_eq!(
        send(&http, request("call", 7, &Get, Some(&narrow), Some(&wide))).await,
        ok(1)
    );
    tokio::time::advance(Duration::from_secs(5)).await;
    assert_eq!(call(&http, 7, &Get, &narrow).await, ok(1));
    assert_eq!(
        call(&http, 7, &Add { n: 1 }, &wide).await,
        status(StatusCode::FORBIDDEN),
        "the replaced token opened its idle session again with its own grants"
    );
    assert_eq!(
        border.seen(),
        [(7, Add::NAME), (7, Get::NAME), (7, Get::NAME)]
    );
}

#[tokio::test(start_paused = true)]
async fn a_refresh_as_someone_else_is_refused() {
    let (_border, http) = border(RouterConfig::default());
    let alice = token("alice", "counter:add", 60);
    let mallory = token("mallory", "counter:read", 60);
    assert_eq!(call(&http, 7, &Add { n: 1 }, &alice).await, ok(1));
    let hijack = send(
        &http,
        request("call", 7, &Get, Some(&mallory), Some(&alice)),
    )
    .await;
    assert_eq!(hijack, status(StatusCode::UNAUTHORIZED));
    assert_eq!(
        call(&http, 7, &Add { n: 1 }, &alice).await,
        ok(2),
        "a refresh as another identity changed the session"
    );
}

#[tokio::test(start_paused = true)]
async fn two_tokens_with_different_grants_do_not_share_them() {
    let (mut border, http) = border(RouterConfig::default());
    let writer = token("alice", "counter:add", 60);
    let reader = token("alice", "counter:read", 60);
    assert_eq!(call(&http, 7, &Add { n: 1 }, &writer).await, ok(1));
    assert_eq!(
        call(&http, 7, &Add { n: 1 }, &reader).await,
        status(StatusCode::FORBIDDEN)
    );
    assert_eq!(
        call(&http, 7, &Get, &writer).await,
        status(StatusCode::FORBIDDEN)
    );
    assert_eq!(call(&http, 7, &Get, &reader).await, ok(1));
    assert_eq!(border.seen(), [(7, Add::NAME), (7, Get::NAME)]);
}

#[tokio::test(start_paused = true)]
async fn a_drained_border_answers_that_it_is_unavailable() {
    let (mut border, http) = border(RouterConfig::default());
    let alice = token("alice", "counter:read", 60);
    assert_eq!(call(&http, 7, &Get, &alice).await, ok(0));
    let drained = border.running.drain(DrainConfig::default()).await;
    assert!(drained.is_clean());
    assert_eq!(
        call(&http, 7, &Get, &alice).await,
        status(StatusCode::SERVICE_UNAVAILABLE)
    );
    assert_eq!(border.seen(), [(7, Get::NAME)]);
}

/// A proxy that terminates TLS marks what came as early data, which a third
/// party can replay.
#[tokio::test(start_paused = true)]
async fn requests_in_early_data_are_sent_back_untouched() {
    let (mut border, http) = border(RouterConfig::default());
    let alice = token("alice", "counter:add counter:read", 60);
    let narrow = token("alice", "counter:read", 50);
    let add = || Add { n: 1 };
    assert_eq!(call(&http, 7, &add(), &alice).await, ok(1));
    let early = [
        request("call", 7, &add(), Some(&alice), None),
        request("send", 7, &add(), Some(&alice), None),
        request("call", 7, &Get, Some(&narrow), Some(&alice)),
    ];
    for mut request in early {
        let uri = request.uri().clone();
        let marked = HeaderValue::from_static("1");
        request.headers_mut().insert("early-data", marked);
        assert_eq!(
            send(&http, request).await,
            status(StatusCode::TOO_EARLY),
            "{uri} was taken"
        );
    }
    assert_eq!(
        call(&http, 7, &add(), &alice).await,
        ok(2),
        "a request in early data ran, or narrowed the session"
    );
    assert_eq!(border.seen(), [(7, Add::NAME), (7, Add::NAME)]);
}

#[tokio::test(start_paused = true)]
async fn requests_that_do_not_decode_are_refused() {
    let (mut border, http) = border(RouterConfig::default());
    let alice = token("alice", "counter:add", 60);
    let mut bad_key = request("call", 7, &Add { n: 1 }, Some(&alice), None);
    *bad_key.uri_mut() = "/call/test.counter/test.counter.add/zz".parse().unwrap();
    assert_eq!(send(&http, bad_key).await, status(StatusCode::BAD_REQUEST));
    let mut bad_payload = request("call", 7, &Add { n: 1 }, Some(&alice), None);
    *bad_payload.body_mut() = Body::empty();
    assert_eq!(
        send(&http, bad_payload).await,
        status(StatusCode::BAD_REQUEST)
    );
    let mut unknown = request("call", 7, &Add { n: 1 }, Some(&alice), None);
    *unknown.uri_mut() = "/call/test.counter/test.counter.reset/07".parse().unwrap();
    assert_eq!(send(&http, unknown).await, status(StatusCode::FORBIDDEN));
    let mut attempt = request("call", 7, &Add { n: 1 }, Some(&alice), None);
    *attempt.uri_mut() = "/call/test.counter/_teatro.attempt/07".parse().unwrap();
    assert_eq!(send(&http, attempt).await, status(StatusCode::FORBIDDEN));
    assert_eq!(border.seen(), []);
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

#[tokio::test(start_paused = true)]
async fn a_replaced_token_cannot_reopen_its_session_once_the_narrower_one_expired() {
    let (mut border, http) = border(RouterConfig::default());
    let wide = token("alice", "counter:add counter:read", 60);
    let narrow = token("alice", "counter:read", 20);
    assert_eq!(call(&http, 7, &Add { n: 1 }, &wide).await, ok(1));
    assert_eq!(
        send(&http, request("call", 7, &Get, Some(&narrow), Some(&wide))).await,
        ok(1)
    );
    tokio::time::advance(Duration::from_secs(30)).await;
    let unauthorized = status(StatusCode::UNAUTHORIZED);
    assert_eq!(
        call(&http, 7, &Add { n: 1 }, &wide).await,
        unauthorized,
        "the replaced token opened its session again once the narrower one expired"
    );
    assert_eq!(call(&http, 7, &Get, &narrow).await, unauthorized);
    assert_eq!(border.seen(), [(7, Add::NAME), (7, Get::NAME)]);
}

#[tokio::test(start_paused = true)]
async fn a_refresh_of_a_session_the_border_dropped_narrows_nothing() {
    let idle = Duration::from_secs(1);
    let (mut border, http) = border(RouterConfig::builder().session_idle(idle).build());
    let wide = token("alice", "counter:add counter:read", 60);
    let narrow = token("alice", "counter:read", 60);
    assert_eq!(call(&http, 7, &Add { n: 1 }, &wide).await, ok(1));
    tokio::time::advance(Duration::from_secs(5)).await;
    assert_eq!(call(&http, 7, &Get, &narrow).await, ok(1));
    let refreshed = send(&http, request("call", 7, &Get, Some(&narrow), Some(&wide))).await;
    assert_eq!(
        refreshed,
        status(StatusCode::UNAUTHORIZED),
        "a refresh of a dropped session was taken"
    );
    assert_eq!(
        call(&http, 7, &Add { n: 1 }, &wide).await,
        ok(2),
        "narrowing is up to the client: a wide token whose session idled is served until its exp"
    );
    assert_eq!(
        border.seen(),
        [(7, Add::NAME), (7, Get::NAME), (7, Add::NAME)]
    );
}

/// The narrower token goes on, and the one it replaced never wins back what
/// it grants, although it did not expire.
#[tokio::test(start_paused = true)]
async fn a_replaced_token_ends_when_sessions_authenticate_again() {
    let every = Duration::from_secs(20);
    let router = RouterConfig::builder()
        .reauthenticate_every(Some(every))
        .build();
    for told in [true, false] {
        let (mut border, http) = border(router);
        let wide = token("alice", "counter:add counter:read", 60);
        let narrow = token("alice", "counter:read", 60);
        assert_eq!(call(&http, 7, &Add { n: 1 }, &wide).await, ok(1));
        let refresh = request("call", 7, &Get, Some(&narrow), Some(&wide));
        assert_eq!(send(&http, refresh).await, ok(1));
        if told {
            let done =
                reauthenticate::<Plant, _>(border.silo, &router, Reauthenticate::Everyone).await;
            assert_eq!(done, Ok(()));
        } else {
            tokio::time::advance(every).await;
        }
        for _ in 0..2 {
            assert_eq!(
                call(&http, 7, &Add { n: 1 }, &wide).await,
                status(StatusCode::UNAUTHORIZED),
                "the replaced token was served, told: {told}"
            );
            assert_eq!(call(&http, 7, &Get, &narrow).await, ok(1));
        }
        assert_eq!(
            border.seen(),
            [
                (7, Add::NAME),
                (7, Get::NAME),
                (7, Get::NAME),
                (7, Get::NAME)
            ]
        );
    }
}

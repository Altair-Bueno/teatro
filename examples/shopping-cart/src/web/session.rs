//! Who a request is from. The browser holds a random token in a cookie, and
//! the `Session` grain keyed by the token's hash knows whose it is.

use std::time::SystemTime;
use std::time::UNIX_EPOCH;

use axum::extract::FromRequestParts;
use axum::http::request::Parts;
use axum::response::IntoResponse as _;
use axum::response::Redirect;
use axum::response::Response;
use axum_extra::extract::cookie::Cookie;
use axum_extra::extract::cookie::CookieJar;
use axum_extra::extract::cookie::SameSite;
use sha2::Digest as _;
use sha2::Sha256;
use shopping_cart::SessionApi;
use teatro_silo::silo::Client;
use time::Duration;

use super::App;
use super::Failed;
use crate::Node;

// Cookies are shared by all the ports of a host, so the name says whose it is.
const COOKIE: &str = "shop-session";

// How long a login lasts.
const LIFETIME: Duration = Duration::days(7);

/// The name of the logged in user. A handler that takes one runs only for a
/// request with a session: nothing outside this module can make one.
pub(super) struct Shopper(String);

impl Shopper {
    pub(super) fn name(&self) -> &str {
        &self.0
    }
}

impl FromRequestParts<App> for Shopper {
    type Rejection = Response;

    async fn from_request_parts(parts: &mut Parts, app: &App) -> Result<Self, Response> {
        let jar = CookieJar::from_headers(&parts.headers);
        match user(&app.client, &jar).await {
            Ok(Some(name)) => Ok(Self(name)),
            Ok(None) => Err(Redirect::to("/login").into_response()),
            Err(failed) => Err(failed.into_response()),
        }
    }
}

/// The key of the session of `token`.
fn session(token: &str) -> String {
    hex::encode(Sha256::digest(token))
}

/// The key of the session the browser's cookie names. A cookie that does not
/// look like a token is nobody's, and no grain is asked.
fn presented(jar: &CookieJar) -> Option<String> {
    let token = jar.get(COOKIE)?.value();
    let plausible = token.len() == 64 && token.bytes().all(|b| b.is_ascii_hexdigit());
    plausible.then(|| session(token))
}

/// Seconds since 1970.
fn now() -> Result<u64, Failed> {
    Ok(SystemTime::now().duration_since(UNIX_EPOCH)?.as_secs())
}

async fn user(client: &Client<Node>, jar: &CookieJar) -> Result<Option<String>, Failed> {
    let Some(session) = presented(jar) else {
        return Ok(None);
    };
    let now = now()?;
    Ok(client.grain::<SessionApi>(session).whose(now).await?)
}

/// Log `user` in with a new token, never with one the browser brought, and
/// close the session it had.
pub(super) async fn open(
    client: &Client<Node>,
    jar: CookieJar,
    user: String,
) -> Result<CookieJar, Failed> {
    close(client, &jar).await?;

    let mut token = [0; 32];
    getrandom::fill(&mut token)?;
    let token = hex::encode(token);
    let expires = now()? + LIFETIME.unsigned_abs().as_secs();
    let mut opened = client.grain::<SessionApi>(session(&token));
    opened.open(user, expires).await?;

    // Not `Secure`, as the example has no TLS.
    let cookie = Cookie::build((COOKIE, token))
        .http_only(true)
        .same_site(SameSite::Lax)
        .path("/")
        .max_age(LIFETIME);
    Ok(jar.add(cookie))
}

/// Close the session of the browser's cookie, if it has one.
pub(super) async fn close(client: &Client<Node>, jar: &CookieJar) -> Result<(), Failed> {
    if let Some(session) = presented(jar) {
        client.grain::<SessionApi>(session).close().await?;
    }
    Ok(())
}

/// Tell the browser to drop the cookie.
pub(super) fn forget(jar: CookieJar) -> CookieJar {
    jar.remove(Cookie::build(COOKIE).path("/"))
}

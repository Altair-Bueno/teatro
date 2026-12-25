//! Registering, logging in and logging out.

use core::error::Error;

use argon2::Argon2;
use argon2::password_hash;
use argon2::password_hash::PasswordHasher as _;
use argon2::password_hash::PasswordVerifier as _;
use axum::Form;
use axum::extract::State;
use axum::http::StatusCode;
use axum::response::IntoResponse as _;
use axum::response::Redirect;
use axum::response::Response;
use axum_extra::extract::cookie::CookieJar;
use maud::Html;
use maud::html;
use serde::Deserialize;
use shopping_cart::Password;
use shopping_cart::PasswordHash;
use shopping_cart::Register;
use shopping_cart::UserApi;
use teatro::grain::GrainId;
use tokio::task::spawn_blocking;
use tracing::info;

use super::App;
use super::Failed;
use super::document;
use super::session;
use super::session::Shopper;

// In characters.
const SHORTEST_PASSWORD: usize = 8;

/// What the login and registration forms send. It has no `Debug`, so that the
/// password cannot be logged with it.
#[derive(Deserialize)]
pub(super) struct Credentials {
    name: String,
    password: String,
}

/// The name as the grains know it: 1 to 32 letters, digits and `-`, in
/// lowercase, so that `Alice` and `alice` are one user.
fn username(typed: &str) -> Option<String> {
    let valid = (1..=32).contains(&typed.len())
        && typed
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || b == b'-');
    valid.then(|| typed.to_ascii_lowercase())
}

/// Run `work` on a thread that may block, as hashing takes long on purpose.
/// Hashing and verifying both go through here.
//
// A capability of the silo with a limit on how much runs at once is to replace
// this (item 206).
async fn hashing<T: Send + 'static>(
    work: impl FnOnce(&Argon2<'_>) -> password_hash::Result<T> + Send + 'static,
) -> Result<T, Box<dyn Error + Send + Sync>> {
    Ok(spawn_blocking(move || work(&Argon2::default())).await??)
}

/// The hash of `password`, with a random salt from the system.
async fn hash(password: String) -> Result<PasswordHash, Box<dyn Error + Send + Sync>> {
    hashing(move |argon2| {
        let hash = argon2.hash_password(password.as_bytes())?;
        Ok(PasswordHash(hash.to_string()))
    })
    .await
}

/// Whether `hash` is the hash of `password`.
async fn verify(
    password: String,
    hash: PasswordHash,
) -> Result<bool, Box<dyn Error + Send + Sync>> {
    hashing(
        move |argon2| match argon2.verify_password(password.as_bytes(), hash.0.as_str()) {
            Ok(()) => Ok(true),
            Err(password_hash::Error::PasswordInvalid) => Ok(false),
            Err(error) => Err(error),
        },
    )
    .await
}

/// The hash of random bytes that nobody knows.
pub(super) async fn decoy() -> Result<PasswordHash, Box<dyn Error + Send + Sync>> {
    let mut password = [0; 32];
    getrandom::fill(&mut password)?;
    hash(hex::encode(password)).await
}

pub(super) async fn login_form() -> Html {
    form("/login", None)
}

pub(super) async fn register_form() -> Html {
    form("/register", None)
}

pub(super) async fn log_in(
    State(App { client, decoy }): State<App>,
    jar: CookieJar,
    Form(Credentials { name, password }): Form<Credentials>,
) -> Result<Response, Failed> {
    let known = match username(&name) {
        Some(name) => {
            let user = GrainId::<UserApi>::new(name.clone());
            let hash = client.request(&user, Password).await?.reply().await?;
            hash.map(|hash| (name, hash))
        }
        None => None,
    };
    // An unknown name takes the same path as a wrong password.
    let (name, hash) = match known {
        Some((name, hash)) => (Some(name), hash),
        None => (None, decoy),
    };
    let right = verify(password, hash).await?;
    let Some(name) = name.filter(|_| right) else {
        // Without the name typed, as people type passwords there.
        info!("login refused");
        let why = "Wrong name or password.";
        return Ok(refused(StatusCode::UNAUTHORIZED, "/login", why));
    };
    let jar = session::open(&client, jar, name.clone()).await?;
    info!(user = %name, "logged in");
    Ok((jar, Redirect::to("/")).into_response())
}

pub(super) async fn register(
    State(App { client, .. }): State<App>,
    jar: CookieJar,
    Form(Credentials { name, password }): Form<Credentials>,
) -> Result<Response, Failed> {
    let refuse = |status, why| Ok(refused(status, "/register", why));
    let Some(name) = username(&name) else {
        let why = "A name is 1 to 32 letters, digits and -.";
        return refuse(StatusCode::UNPROCESSABLE_ENTITY, why);
    };
    if password.chars().count() < SHORTEST_PASSWORD {
        let why = "A password has at least 8 characters.";
        return refuse(StatusCode::UNPROCESSABLE_ENTITY, why);
    }
    let msg = Register {
        password: hash(password).await?,
    };
    let user = GrainId::<UserApi>::new(name.clone());
    // The user is saved when it answers, and only then does a session open.
    if !client.request(&user, msg).await?.reply().await? {
        return refuse(StatusCode::CONFLICT, "That name is taken.");
    }
    info!(user = %name, "registered");
    let jar = session::open(&client, jar, name).await?;
    Ok((jar, Redirect::to("/")).into_response())
}

pub(super) async fn log_out(
    shopper: Shopper,
    State(App { client, .. }): State<App>,
    jar: CookieJar,
) -> Result<Response, Failed> {
    // The session is closed before the browser forgets it, so that a failure
    // is not taken for a logout.
    session::close(&client, &jar).await?;
    info!(user = %shopper.name(), "logged out");
    Ok((session::forget(jar), Redirect::to("/login")).into_response())
}

/// The form again, saying why it was not accepted. It keeps nothing typed.
fn refused(status: StatusCode, action: &str, why: &str) -> Response {
    (status, form(action, Some(why))).into_response()
}

/// The login page or the registration page, by where its form goes.
fn form(action: &str, notice: Option<&str>) -> Html {
    let (title, autocomplete) = if action == "/register" {
        ("Register", "new-password")
    } else {
        ("Log in", "current-password")
    };
    let nav = html! {
        a href="/login" { "Log in" }
        a href="/register" { "Register" }
    };
    let body = html! {
        @if let Some(notice) = notice {
            p.notice { (notice) }
        }
        form.account method="post" action=(action) {
            label {
                "Name"
                input name="name" autocomplete="username" required;
            }
            label {
                "Password"
                input type="password" name="password" autocomplete=(autocomplete) required;
            }
            button { (title) }
        }
    };
    document(title, &nav, &body)
}

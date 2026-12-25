//! The web pages. Nothing is kept here: every request asks the grains.
//!
//! The pages are [`maud`] templates, which are checked at compile time and
//! escape the values put into them.

mod account;
mod session;

use core::error::Error;

use axum::Form;
use axum::Router;
use axum::extract::Query;
use axum::extract::State;
use axum::http::StatusCode;
use axum::http::header;
use axum::response::IntoResponse;
use axum::response::Redirect;
use axum::response::Response;
use axum::routing::get;
use axum::routing::post;
use maud::DOCTYPE;
use maud::Html;
use maud::html;
use serde::Deserialize;
use shopping_cart::CATALOGUE;
use shopping_cart::CartApi;
use shopping_cart::PasswordHash;
use shopping_cart::ProductApi;
use shopping_cart::item;
use teatro::messaging::CallError;
use teatro_silo::part::SiloOf;
use teatro_silo::silo::Client;
use tower_http::csrf::CsrfLayer;
use tracing::error;

use self::session::Shopper;
use crate::Node;

/// How the pages ask the grains.
type Grains = Client<SiloOf<Node>>;

/// What every request can reach.
#[derive(Clone)]
struct App {
    client: Grains,
    // What a login with an unknown name is checked against, so that it does the
    // same work as one with a wrong password.
    decoy: PasswordHash,
}

/// The pages of the shop, asking the grains through `client`.
///
/// # Errors
///
/// When the system gives no random bytes, or hashing them fails or the pool for
/// it does not do it.
pub async fn router(client: Grains) -> Result<Router, Box<dyn Error + Send + Sync>> {
    let decoy = account::decoy(client.clone()).await?;
    Ok(Router::new()
        .route("/", get(shop))
        .route("/cart", get(cart))
        .route("/add", post(add))
        .route("/remove", post(remove))
        .route("/login", get(account::login_form).post(account::log_in))
        .route(
            "/register",
            get(account::register_form).post(account::register),
        )
        .route("/logout", post(account::log_out))
        .route("/style.css", get(style))
        // Over every route above. It refuses what changes something and comes
        // from another origin: `SameSite=Lax` on the cookie is not enough, as
        // another port of a host is the same site.
        .layer(CsrfLayer::new())
        .with_state(App { client, decoy }))
}

#[derive(Deserialize)]
struct Notice {
    #[serde(default)]
    sold_out: bool,
}

/// What the add and remove forms send.
#[derive(Deserialize)]
struct Chosen {
    product: String,
}

/// Something a request needed failed, such as a grain that did not answer or a
/// pool for hashing with no room.
struct Failed(Box<dyn Error + Send + Sync>);

impl<E: Into<Box<dyn Error + Send + Sync>>> From<E> for Failed {
    fn from(error: E) -> Self {
        Self(error.into())
    }
}

impl IntoResponse for Failed {
    fn into_response(self) -> Response {
        error!(error = %self.0, "request failed");
        // Only what certainly did not run is safe to ask for again: after a
        // lost reply, adding again would reserve a second unit.
        let call = self.0.downcast_ref::<CallError>();
        let answer = if call.is_some_and(|error| error.never_ran()) {
            let body = "The shop could not do that. Please try again.";
            (StatusCode::SERVICE_UNAVAILABLE, body)
        } else {
            let body = "The shop could not do that. \
                        Look whether it was done before you try again.";
            (StatusCode::INTERNAL_SERVER_ERROR, body)
        };
        answer.into_response()
    }
}

async fn shop(
    shopper: Shopper,
    State(App { client, .. }): State<App>,
    Query(notice): Query<Notice>,
) -> Result<Response, Failed> {
    let mut products = Vec::new();
    for item in CATALOGUE {
        let left = client.grain::<ProductApi>(item.id).available().await?;
        products.push((item, left));
    }
    Ok(page(
        &shopper,
        "Shop",
        &html! {
            @if notice.sold_out {
                p.notice { "Sorry, someone else got the last one." }
            }
            ul {
                @for (item, left) in products {
                    li {
                        div {
                            h2 { (item.name) }
                            p { (money(item.cents)) " · " (left) " left" }
                        }
                        form method="post" action="/add" {
                            input type="hidden" name="product" value=(item.id);
                            button disabled[left == 0] {
                                @if left == 0 { "Sold out" } @else { "Add to cart" }
                            }
                        }
                    }
                }
            }
        },
    ))
}

async fn cart(shopper: Shopper, State(App { client, .. }): State<App>) -> Result<Response, Failed> {
    let lines = client.grain::<CartApi>(shopper.name()).lines().await?;
    // A product that left the catalogue is not shown.
    let lines: Vec<_> = lines
        .iter()
        .filter_map(|(id, &quantity)| Some((item(id)?, quantity)))
        .collect();
    let total: u64 = lines
        .iter()
        .map(|(item, quantity)| item.cents * u64::from(*quantity))
        .sum();
    Ok(page(
        &shopper,
        "Cart",
        &html! {
            @if lines.is_empty() {
                p { "Nothing in the cart yet." }
            } @else {
                ul {
                    @for (item, quantity) in &lines {
                        li {
                            div {
                                h2 { (item.name) }
                                p {
                                    (quantity) " × " (money(item.cents)) " = "
                                    (money(item.cents * u64::from(*quantity)))
                                }
                            }
                            form method="post" action="/remove" {
                                input type="hidden" name="product" value=(item.id);
                                button { "Remove" }
                            }
                        }
                    }
                }
                p.total { "Total " strong { (money(total)) } }
            }
        },
    ))
}

// Both forms answer with a redirect, so that reloading the page it leads to
// does not send the form again.

async fn add(
    shopper: Shopper,
    State(App { client, .. }): State<App>,
    Form(Chosen { product }): Form<Chosen>,
) -> Result<Redirect, Failed> {
    let added = client.grain::<CartApi>(shopper.name()).add(product).await?;
    let shop = if added { "/" } else { "/?sold_out=true" };
    Ok(Redirect::to(shop))
}

async fn remove(
    shopper: Shopper,
    State(App { client, .. }): State<App>,
    Form(Chosen { product }): Form<Chosen>,
) -> Result<Redirect, Failed> {
    let mut cart = client.grain::<CartApi>(shopper.name());
    // The order matters. The cart has saved the removal when it answers, and
    // only then are the units released. The other way round, a crash in
    // between would leave units both in the cart and for sale.
    let quantity = cart.remove(product.clone()).await?;
    if quantity > 0 {
        let mut product = client.grain::<ProductApi>(product);
        product.release(quantity).await?;
    }
    Ok(Redirect::to("/cart"))
}

/// A page for a logged in shopper. No cache may keep it, so that it does not
/// show again after logging out.
fn page(shopper: &Shopper, title: &str, body: &Html) -> Response {
    let nav = html! {
        span { "Shopping as " strong { (shopper.name()) } }
        a href="/" { "Shop" }
        a href="/cart" { "Cart" }
        form method="post" action="/logout" {
            button { "Log out" }
        }
    };
    let headers = [(header::CACHE_CONTROL, "no-store")];
    (headers, document(title, &nav, body)).into_response()
}

fn document(title: &str, nav: &Html, body: &Html) -> Html {
    html! {
        (DOCTYPE)
        html lang="en" {
            head {
                meta charset="utf-8";
                meta name="viewport" content="width=device-width, initial-scale=1";
                title { (title) " · Small shop" }
                link rel="stylesheet" href="/style.css";
            }
            body {
                header {
                    h1 { (title) }
                    nav { (nav) }
                }
                main { (body) }
            }
        }
    }
}

fn money(cents: u64) -> String {
    format!("€{}.{:02}", cents / 100, cents % 100)
}

async fn style() -> impl IntoResponse {
    let kind = [(header::CONTENT_TYPE, "text/css; charset=utf-8")];
    (kind, include_str!("style.css"))
}

#[cfg(test)]
mod tests {
    use teatro::messaging::Refusal;

    use super::*;

    #[test]
    fn only_a_request_that_did_not_run_is_told_to_try_again() {
        let status = |error: CallError| Failed::from(error).into_response().status();
        let refused = status(CallError::Refused(Refusal::Full));
        assert_eq!(refused, StatusCode::SERVICE_UNAVAILABLE);
        let lost = status(CallError::NoReply);
        assert_eq!(lost, StatusCode::INTERNAL_SERVER_ERROR);
    }
}

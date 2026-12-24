//! The web pages. Nothing is kept here: every request asks the grains.
//!
//! The pages are [`maud`] templates, which are checked at compile time and
//! escape the values put into them.

use core::error::Error;
use std::io::Write as _;
use std::io::stderr;

use axum::Form;
use axum::Router;
use axum::extract::Path;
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
use shopping_cart::Add;
use shopping_cart::Available;
use shopping_cart::CATALOGUE;
use shopping_cart::CartApi;
use shopping_cart::Lines;
use shopping_cart::ProductApi;
use shopping_cart::Release;
use shopping_cart::Remove;
use shopping_cart::item;
use teatro::grain::GrainId;
use teatro_silo::silo::Client;

use crate::Node;

/// The pages of the shop, asking the grains through `client`.
pub fn router(client: Client<Node>) -> Router {
    Router::new()
        .route("/", get(async || Redirect::to("/alice")))
        .route("/style.css", get(style))
        .route("/{shopper}", get(shop))
        .route("/{shopper}/cart", get(cart))
        .route("/{shopper}/add", post(add))
        .route("/{shopper}/remove", post(remove))
        .with_state(client)
}

/// Who is shopping, as the URL says. There is no login: whoever opens
/// `/alice` is Alice.
///
/// Only letters, digits and `-` are accepted, so that a name can go into a
/// link or a redirect as it is.
#[derive(Deserialize)]
#[serde(try_from = "String")]
struct Shopper(String);

impl TryFrom<String> for Shopper {
    type Error = &'static str;

    fn try_from(name: String) -> Result<Self, Self::Error> {
        if name.bytes().all(|b| b.is_ascii_alphanumeric() || b == b'-') {
            Ok(Self(name))
        } else {
            Err("a shopper's name is made of letters, digits and -")
        }
    }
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

/// A grain could not be asked, or did not answer.
struct Failed(Box<dyn Error + Send + Sync>);

impl<E: Into<Box<dyn Error + Send + Sync>>> From<E> for Failed {
    fn from(error: E) -> Self {
        Self(error.into())
    }
}

impl IntoResponse for Failed {
    fn into_response(self) -> Response {
        report(&*self.0);
        let body = "The shop could not do that. Please try again.";
        (StatusCode::INTERNAL_SERVER_ERROR, body).into_response()
    }
}

/// Write `error` to the terminal.
pub fn report(error: &dyn Error) {
    // Nothing is left to do if the terminal is gone.
    let _gone = writeln!(stderr(), "error: {error}");
}

async fn shop(
    State(client): State<Client<Node>>,
    Path(Shopper(shopper)): Path<Shopper>,
    Query(notice): Query<Notice>,
) -> Result<Html, Failed> {
    let mut products = Vec::new();
    for item in CATALOGUE {
        let product = GrainId::<ProductApi>::new(item.id.to_owned());
        let left = client.request(&product, Available).await?.reply().await?;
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
                        form method="post" action={ "/" (shopper) "/add" } {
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

async fn cart(
    State(client): State<Client<Node>>,
    Path(Shopper(shopper)): Path<Shopper>,
) -> Result<Html, Failed> {
    let cart = GrainId::<CartApi>::new(shopper.clone());
    let lines = client.request(&cart, Lines).await?.reply().await?;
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
                            form method="post" action={ "/" (shopper) "/remove" } {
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
    State(client): State<Client<Node>>,
    Path(Shopper(shopper)): Path<Shopper>,
    Form(Chosen { product }): Form<Chosen>,
) -> Result<Redirect, Failed> {
    let cart = GrainId::<CartApi>::new(shopper.clone());
    let msg = Add { product };
    let added = client.request(&cart, msg).await?.reply().await?;
    let notice = if added { "" } else { "?sold_out=true" };
    Ok(Redirect::to(&format!("/{shopper}{notice}")))
}

async fn remove(
    State(client): State<Client<Node>>,
    Path(Shopper(shopper)): Path<Shopper>,
    Form(Chosen { product }): Form<Chosen>,
) -> Result<Redirect, Failed> {
    let cart = GrainId::<CartApi>::new(shopper.clone());
    let msg = Remove {
        product: product.clone(),
    };
    // The order matters. The cart has saved the removal when it answers, and
    // only then are the units released. The other way round, a crash in
    // between would leave units both in the cart and for sale.
    let quantity = client.request(&cart, msg).await?.reply().await?;
    if quantity > 0 {
        let product = GrainId::<ProductApi>::new(product);
        let msg = Release { quantity };
        client.request(&product, msg).await?.reply().await?;
    }
    Ok(Redirect::to(&format!("/{shopper}/cart")))
}

fn page(shopper: &str, title: &str, body: &Html) -> Html {
    html! {
        (DOCTYPE)
        html lang="en" {
            head {
                meta charset="utf-8";
                meta name="viewport" content="width=device-width, initial-scale=1";
                title { (title) " · " (shopper) }
                link rel="stylesheet" href="/style.css";
            }
            body {
                header {
                    h1 { (title) }
                    nav {
                        span { "Shopping as " strong { (shopper) } }
                        a href={ "/" (shopper) } { "Shop" }
                        a href={ "/" (shopper) "/cart" } { "Cart" }
                    }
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

//! The pages asked as a browser would ask them, on a real silo with a database
//! of its own.

use core::error::Error;
use core::future::poll_fn;
use core::num::NonZeroUsize;
use core::pin::Pin;
use core::pin::pin;
use core::task::Poll;
use core::time::Duration;

use axum::Router;
use axum::body::Body;
use axum::http::HeaderMap;
use axum::http::HeaderValue;
use axum::http::Method;
use axum::http::Request;
use axum::http::StatusCode;
use axum::http::header;
use http_body_util::BodyExt as _;
use teatro::messaging::Blocking as _;
use teatro_silo::host::Capacity;
use teatro_silo::lifecycle::DrainConfig;
use teatro_silo::lifecycle::Running;
use teatro_silo::part::SiloOf;
use tempfile::TempDir;
use tokio::sync::oneshot;
use tokio::time;
use tower::ServiceExt as _;

use crate::Config;
use crate::Node;
use crate::start;
use crate::web;

type Failure = Box<dyn Error + Send + Sync>;

/// A shop that is open until [`close`](Self::close).
struct Shop {
    router: Router,
    running: Running<SiloOf<Node>>,
    // Removed, with the database in it, when the test ends.
    _directory: TempDir,
}

/// What the shop answered.
struct Answer {
    status: StatusCode,
    headers: HeaderMap,
    body: String,
}

impl Answer {
    /// The cookie it sets, as a browser would send it back.
    fn cookie(&self) -> Result<String, Failure> {
        let set = self.headers.get(header::SET_COOKIE);
        let set = set.ok_or("no cookie was set")?.to_str()?;
        Ok(set.split(';').next().unwrap_or_default().to_owned())
    }
}

impl Shop {
    async fn open() -> Result<Self, Failure> {
        Self::open_with(&Config::default()).await
    }

    async fn open_with(config: &Config) -> Result<Self, Failure> {
        let directory = tempfile::tempdir()?;
        let path = directory.path().join("shop.db");
        let path = path.to_str().ok_or("the path is not UTF-8")?;
        let running = start(path, config).await?;
        Ok(Self {
            router: web::router(running.client()).await?,
            running,
            _directory: directory,
        })
    }

    async fn send(
        &self,
        method: Method,
        uri: &str,
        headers: &[(&str, &str)],
        form: &str,
    ) -> Result<Answer, Failure> {
        let mut request = Request::builder()
            .method(method)
            .uri(uri)
            .header(header::CONTENT_TYPE, "application/x-www-form-urlencoded");
        for &(name, value) in headers {
            request = request.header(name, value);
        }
        let request = request.body(Body::from(form.to_owned()))?;
        let response = self.router.clone().oneshot(request).await?;
        let (parts, body) = response.into_parts();
        let body = body.collect().await?.to_bytes();
        Ok(Answer {
            status: parts.status,
            headers: parts.headers,
            body: String::from_utf8(body.to_vec())?,
        })
    }

    async fn get(&self, uri: &str, cookie: &str) -> Result<Answer, Failure> {
        let headers = [("cookie", cookie)];
        self.send(Method::GET, uri, &headers, "").await
    }

    async fn post(&self, uri: &str, cookie: &str, form: &str) -> Result<Answer, Failure> {
        let headers = [("cookie", cookie)];
        self.send(Method::POST, uri, &headers, form).await
    }

    /// Register `name` and return the cookie of its session.
    async fn register(&self, name: &str) -> Result<String, Failure> {
        let form = format!("name={name}&password=correct-horse");
        let answer = self.post("/register", "", &form).await?;
        assert_eq!(answer.status, StatusCode::SEE_OTHER, "{}", answer.body);
        answer.cookie()
    }

    async fn close(self) {
        let drained = self.running.drain(DrainConfig::default()).await;
        assert!(drained.is_clean(), "{drained:?}");
    }
}

#[tokio::test]
async fn each_user_sees_their_own_cart() -> Result<(), Failure> {
    let shop = Shop::open().await?;
    let alice = shop.register("alice").await?;
    let bob = shop.register("bob").await?;

    shop.post("/add", &alice, "product=mug").await?;
    shop.post("/add", &bob, "product=tea").await?;

    let cart = shop.get("/cart", &alice).await?;
    assert!(cart.body.contains("Enamel mug"), "{}", cart.body);
    assert!(!cart.body.contains("Green tea"), "{}", cart.body);
    assert_eq!(
        cart.headers.get(header::CACHE_CONTROL),
        Some(&HeaderValue::from_static("no-store"))
    );
    let cart = shop.get("/cart", &bob).await?;
    assert!(cart.body.contains("Green tea"), "{}", cart.body);
    assert!(!cart.body.contains("Enamel mug"), "{}", cart.body);

    // The name is taken, however it is written.
    let form = "name=Alice&password=another-password";
    let taken = shop.post("/register", "", form).await?;
    assert_eq!(taken.status, StatusCode::CONFLICT);

    shop.close().await;
    Ok(())
}

#[tokio::test]
async fn only_an_open_session_reaches_a_cart() -> Result<(), Failure> {
    let shop = Shop::open().await?;
    let alice = shop.register("alice").await?;
    shop.post("/add", &alice, "product=mug").await?;
    let logged_out = shop.post("/logout", &alice, "").await?;
    assert_eq!(logged_out.status, StatusCode::SEE_OTHER);

    let made_up = format!("shop-session={}", "a".repeat(64));
    for cookie in ["", "shop-session=alice", &made_up, &alice] {
        for answer in [
            shop.get("/cart", cookie).await?,
            shop.post("/add", cookie, "product=tea").await?,
        ] {
            assert_eq!(answer.status, StatusCode::SEE_OTHER, "{cookie}");
            assert_eq!(
                answer.headers.get(header::LOCATION),
                Some(&HeaderValue::from_static("/login")),
                "{cookie}"
            );
        }
    }

    let form = "name=alice&password=correct-horse";
    let cookie = shop.post("/login", "", form).await?.cookie()?;
    let cart = shop.get("/cart", &cookie).await?;
    assert!(cart.body.contains("Enamel mug"), "{}", cart.body);
    assert!(!cart.body.contains("Green tea"), "{}", cart.body);

    shop.close().await;
    Ok(())
}

#[tokio::test]
async fn a_refused_login_does_not_tell_whether_the_name_exists() -> Result<(), Failure> {
    let shop = Shop::open().await?;
    shop.register("alice").await?;

    let form = "name=alice&password=wrong-horse";
    let wrong = shop.post("/login", "", form).await?;
    assert_eq!(wrong.status, StatusCode::UNAUTHORIZED);
    assert!(wrong.body.contains("Wrong name or password."));
    for form in [
        "name=nobody&password=correct-horse",
        "name=no+body&password=correct-horse",
    ] {
        let unknown = shop.post("/login", "", form).await?;
        assert_eq!(unknown.status, wrong.status, "{form}");
        assert_eq!(unknown.body, wrong.body, "{form}");
        assert_eq!(unknown.headers.get(header::SET_COOKIE), None, "{form}");
    }

    shop.close().await;
    Ok(())
}

#[tokio::test]
async fn a_page_of_another_origin_changes_nothing() -> Result<(), Failure> {
    let shop = Shop::open().await?;
    let alice = shop.register("alice").await?;
    let cookie = ("cookie", alice.as_str());
    let host = ("host", "127.0.0.1:3000");

    for from in [
        ("sec-fetch-site", "cross-site"),
        ("sec-fetch-site", "same-site"),
        ("origin", "http://127.0.0.1:4000"),
        ("origin", "null"),
    ] {
        let headers = [cookie, host, from];
        let answer = shop.send(Method::POST, "/add", &headers, "product=mug");
        assert_eq!(answer.await?.status, StatusCode::FORBIDDEN, "{from:?}");
    }
    let cart = shop.get("/cart", &alice).await?;
    assert!(cart.body.contains("Nothing in the cart yet."));

    let headers = [cookie, host, ("origin", "http://127.0.0.1:3000")];
    let answer = shop.send(Method::POST, "/add", &headers, "product=mug");
    assert_eq!(answer.await?.status, StatusCode::SEE_OTHER);

    shop.close().await;
    Ok(())
}

/// What `future` gives after running as far as it can, without waiting for it.
async fn poll_once<F: Future>(mut future: Pin<&mut F>) -> Poll<F::Output> {
    poll_fn(|cx| Poll::Ready(future.as_mut().poll(cx))).await
}

#[tokio::test]
async fn a_login_is_not_hashed_beside_a_full_pool() -> Result<(), Failure> {
    let config = Config::builder()
        .hashes(NonZeroUsize::MIN)
        .waiting(Capacity::ONE)
        .build();
    let shop = Shop::open_with(&config).await?;
    // A name nobody can have: no grain is asked, only the pool.
    let form = "name=no+body&password=correct-horse";

    // Work that holds the pool's only member until it is released.
    let (started, starts) = oneshot::channel();
    let (release, released) = oneshot::channel::<()>();
    let mut holder = shop.running.client();
    let held = holder.blocking(move || {
        let _ = started.send(());
        let _ = released.blocking_recv();
    });
    let logins = async {
        starts.await?;
        // Takes the one place where work waits for the member.
        let mut queued = pin!(shop.post("/login", "", form));
        assert!(poll_once(queued.as_mut()).await.is_pending());
        // No time passes unless the test says so.
        time::pause();
        let mut refused = pin!(shop.post("/login", "", form));
        assert!(poll_once(refused.as_mut()).await.is_pending());
        time::advance(Duration::from_secs(31)).await;
        // Not awaited: without a bound on the line it would wait for the
        // member, which only this test releases.
        let Poll::Ready(refused) = poll_once(refused.as_mut()).await else {
            return Err("a login still waits after the response timeout".into());
        };
        assert_eq!(refused?.status, StatusCode::SERVICE_UNAVAILABLE);
        assert!(poll_once(queued.as_mut()).await.is_pending());

        time::resume();
        release.send(()).map_err(|()| "the held work ended early")?;
        assert_eq!(queued.await?.status, StatusCode::UNAUTHORIZED);
        Ok::<_, Failure>(())
    };
    let (held, logins) = tokio::join!(held, logins);
    held?;
    logins?;

    shop.close().await;
    Ok(())
}

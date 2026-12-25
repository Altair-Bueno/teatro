//! Who may send frames as which silo, and read whose frames: NATS does not
//! tell a subscriber who published a message, so the links carry the
//! sender in the subject, which per-user permissions guard.

use core::time::Duration;

use async_nats::Event;
use async_nats::HeaderMap;
use async_nats::Request;
use async_nats::ServerError;
use bytes::Bytes;
use futures_util::FutureExt as _;
use futures_util::StreamExt as _;
use rstest::rstest;
use teatro_fixtures::NatsSetup;
use teatro_fixtures::Scratch;
use teatro_fixtures::ScratchSetup;
use teatro_nats::link::LinkConfig;
use teatro_nats::link::ListenError;
use teatro_nats::link::NatsListener;
use teatro_nats::link::Peer;
use teatro_silo::Seed;
use tokio::sync::mpsc::UnboundedReceiver;
use tokio::sync::mpsc::unbounded_channel;

use crate::frames::body;
use crate::frames::headers;
use crate::frames::receipt;
use crate::frames::subject;
use crate::frames::token;
use crate::server::Server;
use crate::server::nats;
use crate::silo::Plan;
use crate::silo::RESPONSE_TIMEOUT;
use crate::silo::Started;
use crate::silo::ask;
use crate::silo::start;
use crate::tally::Bump;
use crate::tally::Read;
use crate::tally::TallyApi;

/// The name of the hostile user, and of the silo it runs.
const MALLORY: &str = "mallory";

/// How long a hostile request waits for a receipt.
const RECEIPT: Duration = Duration::from_secs(1);

/// The silo the hostile user runs, as it names itself.
fn mallory() -> Peer {
    Peer {
        name: MALLORY.into(),
        incarnation: 77,
    }
}

/// The subjects of every frame to `to`.
fn listening(to: &Peer) -> String {
    format!("teatro.link.{}.>", to.name)
}

/// What a deployment lets the silo named `name` publish and subscribe to on
/// its links.
fn permissions(name: &str) -> (String, String) {
    (
        format!("teatro.link.*.*.{name}.*"),
        format!("teatro.link.{name}.>"),
    )
}

/// The same for the grains it reaches by name.
fn permissions_by_name(name: &str) -> (String, String) {
    (
        format!("teatro.grain.*.*.{name}.*"),
        "teatro.grain.0123456789abcdef.> holder".to_owned(),
    )
}

/// A private nats-server on which anonymous clients may do anything, and
/// [`MALLORY`] only what [`permissions`] and [`permissions_by_name`] say, with
/// the directory holding its configuration; `None` when no nats-server binary
/// is found.
async fn guarded() -> Option<(Server, Scratch)> {
    let scratch = Scratch::new("nats-users", &ScratchSetup::default()).unwrap();
    let (publish, subscribe) = permissions(MALLORY);
    let (address, hold) = permissions_by_name(MALLORY);
    let config = format!(
        r#"
authorization {{
  users = [
    {{ user: anyone, password: anyone }}
    {{
      user: {MALLORY}, password: {MALLORY},
      permissions: {{
        publish: {{ allow: ["{publish}", "{address}"] }}
        subscribe: {{ allow: ["{subscribe}", "{hold}", "_INBOX.>"] }}
        allow_responses: true
      }}
    }}
  ]
}}
no_auth_user: anyone
"#
    );
    let path = scratch.path().join("users.conf");
    std::fs::write(&path, config).unwrap();
    let setup = NatsSetup::builder()
        .flags(vec!["--config".to_owned(), path.display().to_string()])
        .build();
    let server = Server::start(setup).await?;
    Some((server, scratch))
}

/// A client of `server` logged in as [`MALLORY`], and the errors the server
/// tells it of.
async fn log_in(server: &Server) -> (async_nats::Client, UnboundedReceiver<ServerError>) {
    let (errors, told) = unbounded_channel();
    let client =
        async_nats::ConnectOptions::with_user_and_password(MALLORY.to_owned(), MALLORY.to_owned())
            .event_callback(move |event| {
                let errors = errors.clone();
                async move {
                    if let Event::ServerError(error) = event {
                        let _test_gone = errors.send(error);
                    }
                }
            })
            .connect(server.address())
            .await
            .unwrap();
    (client, told)
}

/// Whether the server tells, within the response timeout, of a permissions
/// violation for `operation`, `Publish` or `Subscription`.
async fn violated(told: &mut UnboundedReceiver<ServerError>, operation: &str) -> bool {
    let expected = format!("permissions violation for {operation}").to_lowercase();
    tokio::time::timeout(RESPONSE_TIMEOUT, async {
        while let Some(error) = told.recv().await {
            if let ServerError::Other(message) = error
                && message.to_lowercase().contains(&expected)
            {
                return true;
            }
        }
        false
    })
    .await
    .unwrap_or(false)
}

/// Send a one-way bump of tally `key` by one with `nats` on `subject`: the
/// receipt, if one came.
async fn bump(nats: &async_nats::Client, subject: String, key: u32) -> Option<String> {
    let headers = headers::<TallyApi, Bump>("send", key);
    send(nats, subject, headers).await
}

/// Send a frame with `headers` that carries a bump by one with `nats` on
/// `subject`: the receipt, if one came.
async fn send(nats: &async_nats::Client, subject: String, headers: HeaderMap) -> Option<String> {
    let request = Request::new()
        .headers(headers)
        .payload(body(&Bump { by: 1, failures: 0 }))
        .timeout(Some(RECEIPT));
    let answer = nats.send_request(subject, request).await.ok()?;
    receipt(&answer).map(str::to_owned)
}

/// A silo named `right` hosting tallies and another named `left`, both of
/// anonymous users.
async fn pair(server: &Server) -> (Started, Started) {
    let right = Box::pin(start(
        server,
        Plan {
            hosts: true,
            link: LinkConfig::builder().name("right").build(),
            ..Plan::default()
        },
    ))
    .await;
    let left = Box::pin(start(
        server,
        Plan {
            shared: Some(right.silo.clone()),
            link: LinkConfig::builder().name("left").build(),
            ..Plan::default()
        },
    ))
    .await;
    (left, right)
}

/// A frame is taken from the sender its subject names, so one whose subject
/// names none is refused, whatever it says.
#[rstest]
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn frames_whose_subject_names_no_sender_are_refused(#[future(awt)] nats: Option<Server>) {
    let Some(server) = nats else { return };
    let (left, right) = pair(&server).await;
    let hostile = server.connect().await;
    let inbox = format!("teatro.link.{}", token(&right.me));
    for sender in [
        format!("{}.7", left.me.name),
        format!("{}.{:016X}", left.me.name, u64::MAX),
    ] {
        let receipt = bump(&hostile, format!("{inbox}.{sender}"), 9).await;
        assert_eq!(receipt.as_deref(), Some("refused"), "{sender}");
    }
    assert_eq!(ask(&right.client, 9, Read {}).await, Ok((0, 0)));
}

/// A notice that a grain moved, from a silo that does not hold it, changes
/// nothing, though its receiver takes it: calls still go to the holder. The
/// silo it names listens and never answers: with nobody there, a call sent
/// to it would find its way back to the holder, and the test would pass.
#[rstest]
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn moved_notices_of_others_than_the_holder_are_ignored(#[future(awt)] nats: Option<Server>) {
    let Some(server) = nats else { return };
    let (left, _right) = pair(&server).await;
    let one = Bump { by: 1, failures: 0 };
    assert_eq!(ask(&left.client, 5, one.clone()).await, Ok(1));
    let hostile = server.connect().await;
    let mallory = mallory();
    let mut inbox = hostile.subscribe(listening(&mallory)).await.unwrap();
    hostile.flush().await.unwrap();
    let mut notice = headers::<TallyApi, Bump>("moved", 5);
    notice.insert("Teatro-Peer", token(&mallory));
    let receipt = send(&hostile, subject(&left.me, &mallory), notice).await;
    assert_eq!(receipt.as_deref(), Some("accepted"));
    assert_eq!(ask(&left.client, 5, one).await, Ok(2));
    hostile.flush().await.unwrap();
    assert!(inbox.next().now_or_never().is_none());
}

/// A user cannot publish frames on the subject of another silo's frames:
/// the server refuses them, and the frames it sends as itself arrive.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn users_cannot_send_as_another_silo() {
    let Some((server, _config)) = guarded().await else {
        return;
    };
    let (left, right) = pair(&server).await;
    let (hostile, mut told) = log_in(&server).await;
    let receipt = bump(&hostile, subject(&right.me, &left.me), 9).await;
    assert_eq!(receipt, None, "a frame sent as LEFT was answered");
    assert!(
        violated(&mut told, "Publish").await,
        "the server did not refuse the frame"
    );
    let receipt = bump(&hostile, subject(&right.me, &mallory()), 9).await;
    assert_eq!(receipt.as_deref(), Some("accepted"));
    assert_eq!(ask(&right.client, 9, Read {}).await, Ok((1, 0)));
}

/// A user cannot subscribe to the frames of another silo: the server
/// refuses, and they reach only that silo.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn users_cannot_read_another_silos_frames() {
    let Some((server, _config)) = guarded().await else {
        return;
    };
    let (left, right) = pair(&server).await;
    let (hostile, mut told) = log_in(&server).await;
    let mut overheard = hostile.subscribe(listening(&right.me)).await.unwrap();
    hostile.flush().await.unwrap();
    assert_eq!(
        ask(&left.client, 3, Bump { by: 1, failures: 0 }).await,
        Ok(1)
    );
    let heard = tokio::time::timeout(RECEIPT, overheard.next()).await;
    assert!(
        !matches!(heard, Ok(Some(_))),
        "MALLORY read a frame for RIGHT"
    );
    assert!(
        violated(&mut told, "Subscription").await,
        "the server did not refuse the subscription"
    );
}

/// The permissions for grains reached by name keep a user from sending as
/// another silo, from listening beside the holder instead of in its group, and
/// from the interfaces it does not host. Within its interface it gets what it
/// listens for, and may answer.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn users_reach_grains_by_name_only_as_themselves() {
    let Some((server, _config)) = guarded().await else {
        return;
    };
    let grain = "teatro.grain.0123456789abcdef.k01";
    let sender = Peer {
        name: "left".into(),
        incarnation: 1,
    };
    let anyone = server.connect().await;
    let (hostile, mut told) = log_in(&server).await;
    let group = || "holder".to_owned();

    let as_other = format!("{grain}.{}", token(&sender));
    hostile
        .publish(as_other.clone(), Bytes::new())
        .await
        .unwrap();
    assert!(violated(&mut told, "Publish").await);
    let _beside = hostile.subscribe(format!("{grain}.*.*")).await.unwrap();
    assert!(violated(&mut told, "Subscription").await);
    let other = "teatro.grain.fedcba9876543210.k01.*.*";
    let _other = hostile.queue_subscribe(other, group()).await.unwrap();
    assert!(violated(&mut told, "Subscription").await);

    let mut held = hostile
        .queue_subscribe(format!("{grain}.*.*"), group())
        .await
        .unwrap();
    // On the connection of the holder, so the server knows of the
    // subscription first.
    let as_itself = format!("{grain}.{}", token(&mallory()));
    hostile
        .publish(as_itself.clone(), Bytes::new())
        .await
        .unwrap();
    assert_eq!(held.next().await.unwrap().subject.as_str(), as_itself);
    let (answer, ()) = tokio::join!(anyone.request(as_other, Bytes::new()), async {
        let reply = held.next().await.unwrap().reply.unwrap();
        hostile.publish(reply, Bytes::new()).await.unwrap();
    });
    assert!(answer.is_ok(), "{answer:?}");
}

/// A silo whose name is not one subject token does not listen.
#[rstest]
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn names_that_are_not_one_subject_token_are_refused(#[future(awt)] nats: Option<Server>) {
    let Some(server) = nats else { return };
    for name in ["", "edge.7", "edge-*", ">", "edge 7"] {
        let settings = LinkConfig::builder().name(name).build();
        let seed = Seed::from_bytes([1; 16]);
        let bound = NatsListener::bind(server.connect().await, &settings, seed).await;
        assert!(
            matches!(bound, Err(ListenError::Name)),
            "{name:?}: {bound:?}"
        );
    }
}

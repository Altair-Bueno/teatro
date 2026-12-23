//! Who may send frames as which silo, and read whose frames: NATS does not
//! tell a subscriber who published a message, so the links carry the
//! sender in the subject, which per-user permissions guard.

use core::time::Duration;

use async_nats::Event;
use async_nats::Request;
use async_nats::ServerError;
use bytes::Bytes;
use futures_util::StreamExt as _;
use rstest::rstest;
use teatro::GrainInterface as _;
use teatro::runtime::Encode as _;
use teatro::runtime::Fingerprint;
use teatro::runtime::Postcard;
use teatro::system::Frame;
use teatro::system::Header;
use teatro::system::Kind;
use teatro_fixtures::NatsSetup;
use teatro_fixtures::Scratch;
use teatro_fixtures::ScratchSetup;
use teatro_nats::LinkConfig;
use teatro_nats::ListenError;
use teatro_nats::NatsListener;
use teatro_nats::Parcel;
use teatro_nats::Peer;
use teatro_silo::Seed;
use tokio::sync::mpsc::UnboundedReceiver;
use tokio::sync::mpsc::unbounded_channel;

use crate::server::Server;
use crate::server::nats;
use crate::silo::Plan;
use crate::silo::RESPONSE_TIMEOUT;
use crate::silo::Started;
use crate::silo::ask;
use crate::silo::encoded;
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

/// The subject a frame from `from` to `to` travels on.
fn subject(to: &Peer, from: &Peer) -> String {
    format!(
        "teatro.link.{}.{:016x}.{}.{:016x}",
        to.name, to.incarnation, from.name, from.incarnation
    )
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

/// A private nats-server on which anonymous clients may do anything, and
/// [`MALLORY`] only what [`permissions`] say, with the directory holding
/// its configuration; `None` when no nats-server binary is found.
async fn guarded() -> Option<(Server, Scratch)> {
    let scratch = Scratch::new("nats-users", &ScratchSetup::default()).unwrap();
    let (publish, subscribe) = permissions(MALLORY);
    let config = format!(
        r#"
authorization {{
  users = [
    {{ user: anyone, password: anyone }}
    {{
      user: {MALLORY}, password: {MALLORY},
      permissions: {{
        publish: {{ allow: ["{publish}"] }}
        subscribe: {{ allow: ["{subscribe}", "_INBOX.>"] }}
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

/// The frame of a one-way bump of tally `key` by one.
fn bump_frame(key: u32) -> Frame<Bytes, Peer> {
    let mut buf = [0; 64];
    let written = Postcard
        .encode(&Bump { by: 1, failures: 0 }, &mut buf)
        .unwrap();
    Frame {
        header: Header {
            interface: Fingerprint::interface::<TallyApi>(),
            version: TallyApi::VERSION,
            message: Fingerprint::message::<Bump>(),
            kind: Kind::Send,
            ttl: None,
            waits: None,
            leave: None,
            hops: 0,
            trace: None,
        },
        key: encoded(key),
        payload: Bytes::copy_from_slice(&buf[..written]),
        continuation: None,
        peer: None,
        id: None,
    }
}

/// Send `frame` with `nats` to `to`, on the subject of frames from `sender`,
/// in a parcel naming `from`; the receipt, if one came.
async fn send(
    nats: &async_nats::Client,
    to: &Peer,
    sender: &Peer,
    from: Peer,
    frame: Frame<Bytes, Peer>,
) -> Option<Bytes> {
    let mut buf = [0; 256];
    let written = Postcard.encode(&Parcel { from, frame }, &mut buf).unwrap();
    let request = Request::new()
        .payload(Bytes::copy_from_slice(&buf[..written]))
        .timeout(Some(RECEIPT));
    nats.send_request(subject(to, sender), request)
        .await
        .ok()
        .map(|answer| answer.payload)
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
            shared: Some(right.silo),
            link: LinkConfig::builder().name("left").build(),
            ..Plan::default()
        },
    ))
    .await;
    (left, right)
}

/// A frame whose parcel names a sender other than its subject is refused
/// by the silo receiving it, for when the server lets it through.
#[rstest]
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn frames_naming_a_sender_other_than_their_subject_are_refused(
    #[future(awt)] nats: Option<Server>,
) {
    let Some(server) = nats else { return };
    let (left, right) = pair(&server).await;
    let hostile = server.connect().await;
    let receipt = send(
        &hostile,
        &right.me,
        &mallory(),
        left.me.clone(),
        bump_frame(9),
    )
    .await;
    assert_eq!(receipt.as_deref(), Some(&b"refused"[..]));
    assert_eq!(ask(right.client, 9, Read {}).await, Ok((0, 0)));
}

/// A notice that a grain moved, sent as the silo holding it on a subject
/// naming another sender, is refused: calls still go to the holder.
#[rstest]
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn moved_notices_spoofed_as_the_holder_are_refused(#[future(awt)] nats: Option<Server>) {
    let Some(server) = nats else { return };
    let (left, right) = pair(&server).await;
    assert_eq!(
        ask(left.client, 5, Bump { by: 1, failures: 0 }).await,
        Ok(1)
    );
    let hostile = server.connect().await;
    let bump = bump_frame(5);
    let notice = Frame::moved(bump.header, bump.key, Bytes::new(), mallory());
    let receipt = send(&hostile, &left.me, &mallory(), right.me.clone(), notice).await;
    assert_eq!(receipt.as_deref(), Some(&b"refused"[..]));
    assert_eq!(
        ask(left.client, 5, Bump { by: 1, failures: 0 }).await,
        Ok(2)
    );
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
    let receipt = send(
        &hostile,
        &right.me,
        &left.me,
        left.me.clone(),
        bump_frame(9),
    )
    .await;
    assert_eq!(receipt, None, "a frame sent as LEFT was answered");
    assert!(
        violated(&mut told, "Publish").await,
        "the server did not refuse the frame"
    );
    let receipt = send(&hostile, &right.me, &mallory(), mallory(), bump_frame(9)).await;
    assert_eq!(receipt.as_deref(), Some(&b"accepted"[..]));
    assert_eq!(ask(right.client, 9, Read {}).await, Ok((1, 0)));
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
        ask(left.client, 3, Bump { by: 1, failures: 0 }).await,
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

/// A silo whose name is not one subject token does not listen.
#[rstest]
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn names_that_are_not_one_subject_token_are_refused(#[future(awt)] nats: Option<Server>) {
    let Some(server) = nats else { return };
    for name in ["", "edge.7", "edge-*", ">", "edge 7"] {
        let settings = LinkConfig::builder().name(name).build();
        let seed = Seed::from_bytes([1; 16]);
        let bound = NatsListener::bind(server.connect().await, Postcard, &settings, seed).await;
        assert!(
            matches!(bound, Err(ListenError::Name)),
            "{name:?}: {bound:?}"
        );
    }
}

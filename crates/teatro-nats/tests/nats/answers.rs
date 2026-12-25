//! Replies that travel in the answer to a call, counted by what crosses
//! between the silos.

use core::time::Duration;

use async_nats::Message;
use async_nats::Subscriber;
use bytes::Bytes;
use futures_util::StreamExt as _;
use rstest::rstest;
use teatro::CallError;
use teatro::GrainId;
use teatro_fixtures::NatsSetup;
use teatro_fixtures::Scratch;
use teatro_fixtures::ScratchSetup;
use teatro_nats::link::LinkConfig;
use teatro_nats::link::Peer;
use tokio::sync::oneshot;

use crate::frames::body;
use crate::frames::headers;
use crate::frames::receipt;
use crate::frames::subject;
use crate::frames::token;
use crate::gate::GateApi;
use crate::gate::Pass;
use crate::server::Server;
use crate::server::nats;
use crate::silo::Plan;
use crate::silo::Started;
use crate::silo::ask;
use crate::silo::start;
use crate::tally::Bump;
use crate::tally::Haul;
use crate::tally::TallyApi;

/// Longer than a test may take.
const LONG: Duration = Duration::from_secs(120);

/// How long a test may take.
const PATIENCE: Duration = Duration::from_secs(30);

/// How long a message that should not come has to show up.
const ROOM: Duration = Duration::from_secs(1);

/// A subject of the spy's own, behind which it has seen all that crossed.
const MARK: &str = "spy.mark";

const fn bump(by: u32) -> Bump {
    Bump { by, failures: 0 }
}

/// A silo that only calls, and one that hosts as `plan` says and holds
/// receipts back for at most `answer_within`.
async fn pair(server: &Server, answer_within: Option<Duration>, plan: Plan) -> (Started, Started) {
    let left = Box::pin(start(server, Plan::default())).await;
    let right = Box::pin(start(
        server,
        Plan {
            shared: Some(left.silo.clone()),
            link: LinkConfig::builder().answer_within(answer_within).build(),
            ..plan
        },
    ))
    .await;
    (left, right)
}

fn hosting() -> Plan {
    Plan {
        hosts: true,
        ..Plan::default()
    }
}

/// Every message on the server, of which it tells those between silos: the
/// frames and their answers.
struct Spy {
    client: async_nats::Client,
    all: Subscriber,
}

impl Spy {
    async fn new(server: &Server) -> Self {
        let client = server.connect().await;
        let all = client.subscribe(">").await.unwrap();
        let mut spy = Self { client, all };
        // Back once the server has the subscription.
        assert_eq!(spy.crossed(0).await, Vec::<String>::new());
        spy
    }

    /// What crossed since the last time, at least `count` messages: each
    /// answer as its receipt, and each frame as its kind.
    async fn crossed(&mut self, count: usize) -> Vec<String> {
        let mut seen = Vec::new();
        while seen.len() < count {
            let message = self.all.next().await.unwrap();
            seen.extend(said(&message));
        }
        // All that the silos sent before now, the server took before this.
        self.client.publish(MARK, Bytes::new()).await.unwrap();
        loop {
            let message = self.all.next().await.unwrap();
            if message.subject.as_str() == MARK {
                return seen;
            }
            seen.extend(said(&message));
        }
    }
}

/// What `message` says, if it goes between silos.
fn said(message: &Message) -> Option<String> {
    let subject = message.subject.as_str();
    if !subject.starts_with("teatro.link.") && !subject.starts_with("_INBOX.") {
        return None;
    }
    let kind = || Some(message.headers.as_ref()?.get("Teatro-Kind")?.as_str());
    Some(receipt(message).or_else(kind).unwrap_or("?").to_owned())
}

#[rstest]
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn quick_calls_take_two_messages(#[future(awt)] nats: Option<Server>) {
    let Some(server) = nats else { return };
    let (left, _right) = pair(&server, Some(LONG), hosting()).await;
    let mut spy = Spy::new(&server).await;
    let test = async {
        assert_eq!(ask(&left.client, 7, bump(2)).await, Ok(2));
        assert_eq!(spy.crossed(2).await, ["call", "replied"]);
        let failing = Bump { by: 1, failures: 1 };
        assert_eq!(ask(&left.client, 7, failing).await, Err(CallError::NoReply));
        assert_eq!(spy.crossed(2).await, ["call", "unreplied"]);
        let again = tokio::time::timeout(ROOM, spy.crossed(1)).await;
        assert!(again.is_err(), "the reply came as a frame too: {again:?}");
    };
    tokio::time::timeout(PATIENCE, test).await.unwrap();
}

/// A server that takes less in one message than the link may send refuses the
/// answer with the reply: the caller's silo still hears that its call was
/// taken.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn calls_whose_answer_the_server_refuses_were_taken() {
    let dir = Scratch::new("small", &ScratchSetup::default()).unwrap();
    let config = dir.path().join("nats.conf");
    std::fs::write(&config, "max_payload: 16384").unwrap();
    let flags = vec!["--config".to_owned(), config.display().to_string()];
    let setup = NatsSetup::builder().flags(flags).build();
    let Some(server) = Server::start(setup).await else {
        return;
    };
    let (left, _right) = pair(&server, Some(LONG), hosting()).await;
    let mut spy = Spy::new(&server).await;
    let test = async {
        let tally = GrainId::<TallyApi>::new(7);
        let _awaiting = left.client.request(&tally, Haul { len: 32_768 }).await;
        assert_eq!(spy.crossed(2).await, ["call", "accepted"]);
    };
    tokio::time::timeout(PATIENCE, test).await.unwrap();
}

#[rstest]
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn slow_calls_are_taken_before_their_reply(#[future(awt)] nats: Option<Server>) {
    let Some(server) = nats else { return };
    let (open, shut) = oneshot::channel();
    let plan = Plan {
        gate: Some(shut),
        ..Plan::default()
    };
    let answer_within = LinkConfig::default().answer_within;
    let (left, _right) = pair(&server, answer_within, plan).await;
    let mut spy = Spy::new(&server).await;
    let gate = GrainId::<GateApi>::new(1);
    let call = async {
        let awaiting = left.client.request(&gate, Pass).await.unwrap();
        awaiting.reply().await
    };
    let watch = async {
        // The gate is shut, so the receipt comes alone.
        assert_eq!(spy.crossed(2).await, ["call", "accepted"]);
        open.send(()).unwrap();
        assert_eq!(spy.crossed(2).await, ["reply", "accepted"]);
    };
    let test = async { tokio::join!(call, watch) };
    let (passed, ()) = tokio::time::timeout(PATIENCE, test).await.unwrap();
    assert_eq!(passed, Ok(()));
}

#[rstest]
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn silos_that_hold_no_receipt_back_send_replies_as_frames(
    #[future(awt)] nats: Option<Server>,
) {
    let Some(server) = nats else { return };
    let (left, _right) = pair(&server, None, hosting()).await;
    let mut spy = Spy::new(&server).await;
    let test = async {
        assert_eq!(ask(&left.client, 7, bump(2)).await, Ok(2));
        // The receipt of the call and the reply may cross either way round.
        let mut crossed = spy.crossed(4).await;
        crossed.sort_unstable();
        assert_eq!(crossed, ["accepted", "accepted", "call", "reply"]);
    };
    tokio::time::timeout(PATIENCE, test).await.unwrap();
}

/// A sender of an earlier version does not ask, and would read an answer with
/// a reply as a receipt it does not know, or lose the reply.
#[rstest]
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn senders_that_do_not_ask_get_their_reply_as_a_frame(#[future(awt)] nats: Option<Server>) {
    let Some(server) = nats else { return };
    let right = Box::pin(start(
        &server,
        Plan {
            link: LinkConfig::builder().answer_within(Some(LONG)).build(),
            ..hosting()
        },
    ))
    .await;
    let sender = Peer {
        name: "earlier".into(),
        incarnation: 1,
    };
    let old = server.connect().await;
    let frames = format!("teatro.link.{}.*.*", token(&sender));
    let mut inbox = old.subscribe(frames).await.unwrap();
    let mut call = headers::<TallyApi, Bump>("call", 9);
    call.insert("Teatro-Correlation", "1");
    let test = async {
        let to = subject(&right.me, &sender);
        let answer = old.request_with_headers(to, call, body(&bump(2)));
        let answer = answer.await.unwrap();
        assert_eq!(receipt(&answer), Some("accepted"));
        assert!(answer.payload.is_empty());
        let reply = inbox.next().await.unwrap();
        let told = reply.headers.as_ref().unwrap();
        assert_eq!(told.get("Teatro-Kind").unwrap().as_str(), "reply");
        assert_eq!(told.get("Teatro-Correlation").unwrap().as_str(), "1");
        assert_eq!(reply.payload, body(&2_u32));
    };
    tokio::time::timeout(PATIENCE, test).await.unwrap();
}

/// A receiver of an earlier version ignores what a call asks, and its link
/// sends the reply as a frame.
#[rstest]
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn receivers_that_do_not_answer_with_replies_still_reply(
    #[future(awt)] nats: Option<Server>,
) {
    let Some(server) = nats else { return };
    let (left, mut right) = pair(&server, None, hosting()).await;
    let test = async {
        assert_eq!(ask(&left.client, 5, bump(1)).await, Ok(1));
        right.hang_up();
        right.served().await;
        // Answer in the right silo's place, as an earlier version would.
        let old = server.connect().await;
        let frames = format!("teatro.link.{}.*.*", token(&right.me));
        let mut inbox = old.subscribe(frames).await.unwrap();
        // Back once the server has the subscription.
        let probe = subject(&right.me, &right.me);
        old.publish(probe, Bytes::new()).await.unwrap();
        inbox.next().await.unwrap();
        let answering = async {
            let sent = inbox.next().await.unwrap();
            let asked = sent.headers.as_ref().unwrap();
            assert_eq!(asked.get("Teatro-Answer").unwrap().as_str(), "reply");
            let mut accepted = async_nats::HeaderMap::new();
            accepted.insert("Teatro-Receipt", "accepted");
            old.publish_with_headers(sent.reply.clone().unwrap(), accepted, Bytes::new())
                .await
                .unwrap();
            let mut reply = headers::<TallyApi, Bump>("reply", 5);
            let correlation = asked.get("Teatro-Correlation").unwrap().as_str();
            reply.insert("Teatro-Correlation", correlation);
            let to = subject(&left.me, &right.me);
            let answer = old.request_with_headers(to, reply, body(&42_u32));
            assert_eq!(receipt(&answer.await.unwrap()), Some("accepted"));
        };
        let (replied, ()) = tokio::join!(ask(&left.client, 5, bump(1)), answering);
        assert_eq!(replied, Ok(42));
    };
    tokio::time::timeout(PATIENCE, test).await.unwrap();
}

/// A call that is declined is told at once, however long receipts may wait.
#[rstest]
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn full_grains_are_told_at_once(#[future(awt)] nats: Option<Server>) {
    let Some(server) = nats else { return };
    let (_open, shut) = oneshot::channel();
    let right = Box::pin(start(
        &server,
        Plan {
            response_timeout: Some(LONG),
            gate: Some(shut),
            link: LinkConfig::builder().answer_within(Some(LONG)).build(),
            ..Plan::default()
        },
    ))
    .await;
    let sender = Peer {
        name: "sender".into(),
        incarnation: 1,
    };
    let to = subject(&right.me, &sender);
    let spy = server.connect().await;
    let test = async {
        // One turn waits at the gate and the mailbox holds one more.
        for _ in 0..2 {
            let mut pass = headers::<GateApi, Pass>("send", 1);
            pass.insert("Teatro-Leave", LONG.as_nanos().to_string());
            let taken = spy.request_with_headers(to.clone(), pass, body(&Pass));
            assert_eq!(receipt(&taken.await.unwrap()), Some("accepted"));
        }
        let mut call = headers::<GateApi, Pass>("call", 1);
        call.insert("Teatro-Correlation", "1");
        call.insert("Teatro-Answer", "reply");
        let answer = spy.request_with_headers(to.clone(), call, body(&Pass));
        assert_eq!(receipt(&answer.await.unwrap()), Some("full"));
    };
    // Shorter than the time a receipt may be held back.
    tokio::time::timeout(Duration::from_secs(8), test)
        .await
        .unwrap();
}

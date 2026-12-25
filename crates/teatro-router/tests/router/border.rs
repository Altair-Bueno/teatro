//! The session core, driven with frames as a border binding hands them
//! over, against plugs the scenarios steer.

use core::num::NonZeroU16;
use core::time::Duration;

use teatro::CallError;
use teatro::ChannelId;
use teatro::Message as _;
use teatro::runtime::Fingerprint;
use teatro::system::ATTEMPT;
use teatro::system::Attempt;
use teatro::system::Entry;
use teatro::system::Kind;
use teatro_postcard::Postcard;
use teatro_router::authenticate::Credentials;
use teatro_router::authorize::Decision;
use teatro_router::authorize::GrantsFromSubject;
use teatro_router::authorize::KeyRule;
use teatro_router::border::RouterConfig;
use teatro_router::border::encoded_key;
use teatro_router::front::Answer;
use teatro_router::front::Refusal;
use teatro_silo::Capacity;
use teatro_silo::Channels;
use teatro_silo::FrameSize;
use teatro_silo::HostConfig;
use teatro_silo::SiloConfig;
use teatro_tokio::TokioChannels;
use tokio::sync::mpsc;
use tokio::time::Instant;

use crate::plugs::Asked;
use crate::plugs::Challenging;
use crate::plugs::Every;
use crate::plugs::Known;
use crate::plugs::Mute;
use crate::plugs::PerKey;
use crate::plugs::Permitting;
use crate::plugs::Question;
use crate::plugs::Steered;
use crate::plugs::alice;
use crate::plugs::table;
use crate::silo::Add;
use crate::silo::Breaks;
use crate::silo::CounterApi;
use crate::silo::Get;
use crate::silo::Hold;
use crate::silo::Reset;
use crate::silo::Started;
use crate::silo::call;
use crate::silo::continuation;
use crate::silo::encoded;
use crate::silo::frame;
use crate::silo::recv;
use crate::silo::replied;
use crate::silo::start;
use crate::silo::start_breaking;
use crate::silo::start_with;
use crate::silo::until_seen;

/// A border authenticating from the token table and letting the subject's
/// grants decide.
pub(crate) fn border(router: RouterConfig) -> Started {
    start(router, |boot| {
        (
            teatro_router_fixtures::pin_plug!(boot, HostConfig::default(), table()),
            teatro_router_fixtures::pin_plug!(
                boot,
                HostConfig::default(),
                GrantsFromSubject::new()
            ),
        )
    })
}

/// A border whose authenticator the test answers for.
pub(crate) fn steered(router: RouterConfig) -> (Started, mpsc::UnboundedReceiver<Asked>) {
    let (asked, questions) = mpsc::unbounded_channel();
    let border = start(router, |boot| {
        (
            teatro_router_fixtures::pin_plug!(boot, HostConfig::default(), Steered(asked)),
            teatro_router_fixtures::pin_plug!(
                boot,
                HostConfig::default(),
                GrantsFromSubject::new()
            ),
        )
    });
    (border, questions)
}

/// How long the settings of [`crowded`] let a session authenticate before
/// it yields its place.
const YIELDS_AFTER: Duration = Duration::from_millis(500);

/// One shard that authenticates `places` sessions at once.
fn crowded(places: usize) -> RouterConfig {
    RouterConfig::builder()
        .session_shards(NonZeroU16::MIN)
        .authenticating_per_shard(Capacity::from_const(places))
        .authenticating_yields_after(YIELDS_AFTER)
        .plug_timeout(Duration::from_secs(10))
        .build()
}

pub(crate) fn refused(refusal: Refusal) -> Answer {
    Answer::Refused(refusal)
}

#[tokio::test(start_paused = true)]
async fn unauthenticated_frames_are_refused() {
    let mut border = border(RouterConfig::default());
    let add = call(7, &Add { n: 1 });
    assert_eq!(
        border.submit("m", Some("mallory"), add.clone()).await,
        Some(refused(Refusal::Unauthenticated))
    );
    assert_eq!(
        border.submit("m", None, add).await,
        Some(refused(Refusal::Closed)),
        "a frame without credentials opened a session"
    );
    assert_eq!(border.seen(), []);
}

#[tokio::test(start_paused = true)]
async fn granted_calls_and_sends_are_served() {
    let mut border = border(RouterConfig::default());
    assert_eq!(
        border
            .submit("a", Some("alice"), call(7, &Add { n: 2 }))
            .await,
        Some(replied(&2_u32))
    );
    let send = frame(7, Kind::Send, &Add { n: 3 });
    assert_eq!(
        border.submit("a", Some("alice"), send).await,
        Some(Answer::Taken)
    );
    assert_eq!(
        border.submit("a", Some("alice"), call(7, &Get)).await,
        Some(replied(&5_u32))
    );
    assert_eq!(
        border.seen(),
        [(7, Add::NAME), (7, Add::NAME), (7, Get::NAME)]
    );
}

#[tokio::test(start_paused = true)]
async fn calls_not_granted_are_refused_unseen() {
    let mut border = border(RouterConfig::default());
    assert_eq!(
        border
            .submit("b", Some("bob"), call(8, &Add { n: 1 }))
            .await,
        Some(refused(Refusal::Denied))
    );
    assert_eq!(border.seen(), [], "a counter saw a call bob may not make");
    assert_eq!(
        border.submit("b", Some("bob"), call(8, &Get)).await,
        Some(replied(&0_u32))
    );
}

#[tokio::test(start_paused = true)]
async fn a_token_for_one_key_cannot_reach_another() {
    let mut border = border(RouterConfig::default());
    assert_eq!(
        border
            .submit("a", Some("alice"), call(8, &Add { n: 1 }))
            .await,
        Some(refused(Refusal::Denied))
    );
    assert_eq!(border.seen(), [], "counter 8 saw a call for device 7");
    assert_eq!(
        border
            .submit("a", Some("alice"), call(7, &Add { n: 1 }))
            .await,
        Some(replied(&1_u32))
    );
}

#[tokio::test(start_paused = true)]
async fn messages_the_border_does_not_export_are_refused_whatever_is_granted() {
    let mut border = border(RouterConfig::default());
    assert_eq!(
        border.submit("a", Some("alice"), call(7, &Reset)).await,
        Some(refused(Refusal::Denied))
    );
    assert_eq!(
        border.seen(),
        [],
        "a counter saw a message the border does not export"
    );
}

/// An attempt settles messages for a channel, which is no business of a peer
/// outside the domain.
#[tokio::test(start_paused = true)]
async fn attempts_are_refused_though_every_message_is_permitted() {
    let (asked, _questions) = mpsc::unbounded_channel();
    let mut border = start(RouterConfig::default(), |boot| {
        (
            teatro_router_fixtures::pin_plug!(boot, HostConfig::default(), table()),
            teatro_router_fixtures::pin_plug!(boot, HostConfig::default(), Permitting(asked)),
        )
    });
    assert_eq!(
        border.submit("a", Some("alice"), call(7, &Get)).await,
        Some(replied(&0_u32))
    );
    for kind in [Kind::Call(1), Kind::Send] {
        let mut attempt = frame(7, kind, &Add { n: 1 });
        attempt.header.message = ATTEMPT;
        attempt.payload = Attempt {
            channel: ChannelId::from_bytes([7; 16]),
            limit: Duration::MAX,
            entries: vec![Entry {
                position: 1,
                message: Fingerprint::message::<Add>(),
                payload: attempt.payload,
                ttl: None,
            }],
        }
        .to_bytes()
        .unwrap();
        assert_eq!(
            border.submit("a", Some("alice"), attempt).await,
            Some(refused(Refusal::Denied))
        );
    }
    assert_eq!(border.seen(), [(7, Get::NAME)]);
}

#[tokio::test(start_paused = true)]
async fn sessions_with_different_grants_do_not_share_them() {
    let mut border = border(RouterConfig::default());
    assert_eq!(
        border
            .submit("a", Some("alice"), call(7, &Add { n: 1 }))
            .await,
        Some(replied(&1_u32))
    );
    assert_eq!(
        border
            .submit("b", Some("bob"), call(7, &Add { n: 1 }))
            .await,
        Some(refused(Refusal::Denied))
    );
    assert_eq!(
        border
            .submit("b", Some("alice"), call(7, &Add { n: 1 }))
            .await,
        Some(refused(Refusal::Denied)),
        "another token opened bob's session as alice"
    );
    assert_eq!(border.seen(), [(7, Add::NAME)]);
}

#[tokio::test(start_paused = true)]
async fn a_plug_that_never_answers_refuses() {
    let mut border = border(
        RouterConfig::builder()
            .plug_timeout(Duration::from_secs(1))
            .build(),
    );
    assert_eq!(
        border.submit("s", Some("silent"), call(7, &Get)).await,
        Some(refused(Refusal::Unauthenticated))
    );
    assert_eq!(border.seen(), []);
}

#[tokio::test(start_paused = true)]
async fn an_expired_session_answers_what_it_admitted_and_refuses_the_rest() {
    let mut border = border(RouterConfig::default());
    let held = border.post("s", Some("short"), call(7, &Hold)).await;
    until_seen(&mut border, Hold::NAME).await;
    tokio::time::advance(Duration::from_secs(11)).await;
    assert_eq!(
        border.submit("s", None, call(7, &Get)).await,
        Some(refused(Refusal::Closed)),
        "an expired session admitted a call"
    );
    assert!(border.gate.send(5).is_ok());
    assert_eq!(
        recv(held).await,
        Some(replied(&5_u32)),
        "a call admitted before the expiry lost its answer"
    );
    assert_eq!(border.seen(), []);
}

#[tokio::test(start_paused = true)]
async fn the_grace_keeps_a_session_open_past_its_expiry() {
    let mut border = border(
        RouterConfig::builder()
            .refresh_grace(Duration::from_secs(5))
            .build(),
    );
    assert_eq!(
        border.submit("s", Some("short"), call(7, &Get)).await,
        Some(replied(&0_u32))
    );
    tokio::time::advance(Duration::from_secs(12)).await;
    assert_eq!(
        border.submit("s", None, call(7, &Get)).await,
        Some(replied(&0_u32))
    );
    tokio::time::advance(Duration::from_secs(4)).await;
    assert_eq!(
        border.submit("s", None, call(7, &Get)).await,
        Some(refused(Refusal::Closed))
    );
    assert_eq!(border.seen(), [(7, Get::NAME), (7, Get::NAME)]);
}

#[tokio::test(start_paused = true)]
async fn a_refresh_that_narrows_grants_takes_effect_at_once() {
    let mut border = border(RouterConfig::default());
    assert_eq!(
        border
            .submit("s", Some("alice"), call(7, &Add { n: 1 }))
            .await,
        Some(replied(&1_u32))
    );
    assert_eq!(border.refresh("s", "narrow").await, Some(Answer::Taken));
    assert_eq!(
        border.submit("s", None, call(7, &Add { n: 1 })).await,
        Some(refused(Refusal::Denied)),
        "the refresh left the wider grants"
    );
    assert_eq!(
        border.submit("s", None, call(7, &Get)).await,
        Some(replied(&1_u32))
    );
    assert_eq!(border.seen(), [(7, Add::NAME), (7, Get::NAME)]);
}

#[tokio::test(start_paused = true)]
async fn a_refresh_extends_the_session() {
    let border = border(RouterConfig::default());
    assert_eq!(
        border.submit("s", Some("short"), call(7, &Get)).await,
        Some(replied(&0_u32))
    );
    tokio::time::advance(Duration::from_secs(9)).await;
    assert_eq!(border.refresh("s", "alice").await, Some(Answer::Taken));
    tokio::time::advance(Duration::from_secs(9)).await;
    assert_eq!(
        border.submit("s", None, call(7, &Get)).await,
        Some(replied(&0_u32))
    );
}

#[tokio::test(start_paused = true)]
async fn a_refresh_as_someone_else_is_refused() {
    let mut border = border(RouterConfig::default());
    assert_eq!(
        border
            .submit("s", Some("alice"), call(7, &Add { n: 1 }))
            .await,
        Some(replied(&1_u32))
    );
    assert_eq!(
        border.refresh("s", "bob").await,
        Some(refused(Refusal::Unauthenticated))
    );
    assert_eq!(
        border.refresh("s", "mallory").await,
        Some(refused(Refusal::Unauthenticated))
    );
    assert_eq!(
        border.refresh("nobody", "alice").await,
        Some(refused(Refusal::Closed))
    );
    assert_eq!(
        border.submit("s", None, call(7, &Add { n: 1 })).await,
        Some(replied(&2_u32))
    );
    assert_eq!(border.seen(), [(7, Add::NAME), (7, Add::NAME)]);
}

#[tokio::test(start_paused = true)]
async fn the_peer_a_frame_names_is_never_followed() {
    let mut border = border(RouterConfig::default());
    let mut add = call(7, &Add { n: 1 });
    add.peer = Some(b"third".to_vec());
    assert_eq!(
        border.submit("a", Some("alice"), add).await,
        Some(replied(&1_u32))
    );
    assert_eq!(border.seen(), [(7, Add::NAME)]);
}

#[tokio::test(start_paused = true)]
async fn replies_from_outside_complete_no_call() {
    let mut border = border(RouterConfig::default());
    let held = border.post("a", Some("alice"), call(7, &Hold)).await;
    until_seen(&mut border, Hold::NAME).await;
    for id in 0..32 {
        for kind in [
            Kind::Reply(id),
            Kind::NoReply(id, CallError::Refused(teatro::messaging::Refusal::Other)),
        ] {
            let mut forged = frame(7, kind, &Hold);
            forged.payload = encoded(&99_u32);
            assert_eq!(
                border.submit("m", Some("alice"), forged).await,
                Some(refused(Refusal::NotAccepted))
            );
        }
    }
    assert!(border.gate.send(5).is_ok());
    assert_eq!(
        recv(held).await,
        Some(replied(&5_u32)),
        "a forged reply completed the call"
    );
}

#[tokio::test(start_paused = true)]
async fn outcomes_and_moved_notices_from_outside_are_refused() {
    let mut border = border(RouterConfig::default());
    for kind in [
        Kind::Outcome,
        Kind::NoOutcome(CallError::Refused(teatro::messaging::Refusal::Other)),
        Kind::Moved,
    ] {
        let mut forged = frame(7, kind, &Add { n: 42 });
        forged.continuation = Some(continuation(7));
        forged.peer = Some(b"third".to_vec());
        assert_eq!(
            border.submit("a", Some("alice"), forged).await,
            Some(refused(Refusal::NotAccepted))
        );
    }
    assert_eq!(border.seen(), [], "a forged outcome reached a counter");
}

#[tokio::test(start_paused = true)]
async fn continuations_from_outside_are_not_followed() {
    let mut border = border(RouterConfig::default());
    assert_eq!(
        border
            .submit("a", Some("alice"), call(7, &Add { n: 3 }))
            .await,
        Some(replied(&3_u32))
    );
    let mut send = frame(7, Kind::Send, &Get);
    send.continuation = Some(continuation(8));
    assert_eq!(
        border.submit("a", Some("alice"), send).await,
        Some(refused(Refusal::NotAccepted))
    );
    let mut called = call(7, &Get);
    called.continuation = Some(continuation(8));
    assert_eq!(
        border.submit("a", Some("alice"), called).await,
        Some(refused(Refusal::NotAccepted))
    );
    assert_eq!(
        border.seen(),
        [(7, Add::NAME)],
        "counter 7's count went to counter 8"
    );
}

/// `token`, over a transport that lets a third party replay it.
fn replayable(token: &str) -> Credentials {
    Credentials {
        replay_protected: false,
        ..Credentials::bearer(token.as_bytes().to_vec())
    }
}

#[tokio::test(start_paused = true)]
async fn a_replayable_frame_opens_no_session() {
    let (mut border, mut questions) = steered(crowded(1));
    let get = || call(7, &Get);
    let refusal = border.post_as("s", Some(replayable("alice")), get()).await;
    assert_eq!(recv(refusal).await, Some(refused(Refusal::Unauthenticated)));
    let opened = border.post("a", Some("alice"), get()).await;
    let (_, answer) = questions.recv().await.unwrap();
    assert!(answer.send(Ok(alice())).is_ok());
    assert_eq!(
        recv(opened).await,
        Some(replied(&0_u32)),
        "the refused session took the only place"
    );
    assert!(
        questions.try_recv().is_err(),
        "the plug was asked about a frame that may be replayed"
    );
    assert_eq!(border.seen(), [(7, Get::NAME)]);
}

#[tokio::test(start_paused = true)]
async fn a_replayable_frame_neither_enters_nor_disturbs_an_open_session() {
    let mut border = border(RouterConfig::default());
    let add = || call(7, &Add { n: 1 });
    assert_eq!(
        border.submit("s", Some("alice"), add()).await,
        Some(replied(&1_u32))
    );
    let refusal = border.post_as("s", Some(replayable("alice")), add()).await;
    assert_eq!(recv(refusal).await, Some(refused(Refusal::Unauthenticated)));
    assert_eq!(
        border.submit("s", None, add()).await,
        Some(replied(&2_u32)),
        "the refused frame ran, or closed the session"
    );
    assert_eq!(border.seen(), [(7, Add::NAME), (7, Add::NAME)]);
}

#[tokio::test(start_paused = true)]
async fn a_replayable_refresh_leaves_the_session_as_it_was() {
    let (border, mut questions) = steered(RouterConfig::default());
    let add = || call(7, &Add { n: 1 });
    let opened = border.post("s", Some("alice"), add()).await;
    let (_, answer) = questions.recv().await.unwrap();
    assert!(answer.send(Ok(alice())).is_ok());
    assert_eq!(recv(opened).await, Some(replied(&1_u32)));
    let mut refusal = border.post_refresh_as("s", replayable("alice")).await;
    assert_eq!(
        border.submit("s", None, add()).await,
        Some(replied(&2_u32)),
        "the refused refresh disturbed the session"
    );
    assert_eq!(
        refusal.try_recv(),
        Ok(refused(Refusal::Unauthenticated)),
        "the refresh was not refused at once"
    );
    assert!(
        questions.try_recv().is_err(),
        "the plug was asked about a refresh that may be replayed"
    );
}

/// A border whose authoriser the test answers for.
fn every(router: RouterConfig) -> (Started, mpsc::UnboundedReceiver<Question>) {
    let (asked, questions) = mpsc::unbounded_channel();
    let border = start(router, |boot| {
        (
            teatro_router_fixtures::pin_plug!(boot, HostConfig::default(), table()),
            teatro_router_fixtures::pin_plug!(boot, HostConfig::default(), Every(asked)),
        )
    });
    (border, questions)
}

#[tokio::test(start_paused = true)]
async fn a_plug_that_asks_each_is_asked_once_about_each_message() {
    let (mut border, mut questions) = every(RouterConfig::default());
    let first = border.post("s", Some("alice"), call(7, &Get)).await;
    let (key, about_the_type) = questions.recv().await.unwrap();
    assert_eq!(key, None);
    let second = border.post("s", Some("alice"), call(7, &Get)).await;
    let third = border.post("s", Some("alice"), call(8, &Get)).await;
    assert!(about_the_type.send(Decision::AskEach).is_ok());
    let (seven, eight) = (encoded(&7_u32), encoded(&8_u32));
    let mut keys = Vec::new();
    for _ in 0..3 {
        let (key, answer) = questions.recv().await.unwrap();
        let decision = if key.as_ref() == Some(&eight) {
            Decision::Deny
        } else {
            Decision::Permit(KeyRule::Any)
        };
        assert!(answer.send(decision).is_ok());
        keys.push(key);
    }
    keys.sort();
    let each = [Some(seven.clone()), Some(seven.clone()), Some(eight)];
    assert_eq!(keys, each);
    assert_eq!(recv(first).await, Some(replied(&0_u32)));
    assert_eq!(recv(second).await, Some(replied(&0_u32)));
    assert_eq!(recv(third).await, Some(refused(Refusal::Denied)));

    let next = border.post("s", Some("alice"), call(7, &Get)).await;
    let (key, answer) = questions.recv().await.unwrap();
    assert_eq!(key, Some(seven));
    assert!(answer.send(Decision::Permit(KeyRule::Any)).is_ok());
    assert_eq!(recv(next).await, Some(replied(&0_u32)));
    assert!(
        questions.try_recv().is_err(),
        "a message was asked about twice"
    );
    assert_eq!(border.seen(), [(7, Get::NAME); 3]);
}

/// Nothing of an answer about one message is kept: each case asks again.
#[tokio::test(start_paused = true)]
async fn an_answer_about_one_message_that_admits_nothing_refuses_it() {
    let (mut border, mut questions) = every(RouterConfig::default());
    let first = border.post("s", Some("alice"), call(7, &Get)).await;
    let (_, about_the_type) = questions.recv().await.unwrap();
    assert!(about_the_type.send(Decision::AskEach).is_ok());
    let (_, answer) = questions.recv().await.unwrap();
    assert!(answer.send(Decision::Deny).is_ok());
    assert_eq!(recv(first).await, Some(refused(Refusal::Denied)));
    let others = KeyRule::OneOf(vec![encoded(&8_u32)]);
    for (decision, refusal) in [
        (Decision::AskEach, Refusal::Denied),
        (Decision::Challenge, Refusal::Challenged),
        (Decision::Permit(others), Refusal::Denied),
    ] {
        let answered = border.post("s", Some("alice"), call(7, &Get)).await;
        let (key, answer) = questions.recv().await.unwrap();
        assert_eq!(key, Some(encoded(&7_u32)));
        assert!(answer.send(decision).is_ok());
        assert_eq!(recv(answered).await, Some(refused(refusal)));
    }
    let unanswered = border.post("s", Some("alice"), call(7, &Get)).await;
    let _held = questions.recv().await.unwrap();
    assert_eq!(recv(unanswered).await, Some(refused(Refusal::Denied)));
    assert_eq!(border.seen(), []);
}

#[tokio::test(start_paused = true)]
async fn a_challenge_of_a_message_type_is_kept_until_the_subject_is_replaced() {
    let (mut border, mut questions) = every(RouterConfig::default());
    let first = border.post("s", Some("alice"), call(7, &Get)).await;
    let (_, answer) = questions.recv().await.unwrap();
    assert!(answer.send(Decision::Challenge).is_ok());
    assert_eq!(recv(first).await, Some(refused(Refusal::Challenged)));
    assert_eq!(
        border.submit("s", Some("alice"), call(8, &Get)).await,
        Some(refused(Refusal::Challenged))
    );
    assert!(
        questions.try_recv().is_err(),
        "a kept answer was asked again"
    );
    assert_eq!(border.refresh("s", "alice").await, Some(Answer::Taken));
    let after = border.post("s", Some("alice"), call(7, &Get)).await;
    let (key, answer) = questions.recv().await.unwrap();
    assert_eq!(key, None);
    assert!(answer.send(Decision::Permit(KeyRule::Any)).is_ok());
    assert_eq!(recv(after).await, Some(replied(&0_u32)));
    assert_eq!(border.seen(), [(7, Get::NAME)]);
}

#[tokio::test(start_paused = true)]
async fn a_challenge_reaches_the_peer_with_and_without_a_key() {
    for keyed in [false, true] {
        let mut border = start(RouterConfig::default(), |boot| {
            (
                teatro_router_fixtures::pin_plug!(boot, HostConfig::default(), table()),
                teatro_router_fixtures::pin_plug!(
                    boot,
                    HostConfig::default(),
                    Challenging { keyed }
                ),
            )
        });
        assert_eq!(
            border.submit("s", Some("alice"), call(7, &Get)).await,
            Some(refused(Refusal::Challenged)),
            "keyed: {keyed}"
        );
        assert_eq!(border.seen(), []);
    }
}

#[tokio::test(start_paused = true)]
async fn frames_beyond_the_decision_backlog_of_one_message_each_are_busy() {
    let router = RouterConfig::builder()
        .decision_backlog(Capacity::ONE)
        .build();
    let (mut border, mut questions) = every(router);
    let first = border.post("s", Some("alice"), call(7, &Get)).await;
    let (_, about_the_type) = questions.recv().await.unwrap();
    assert!(about_the_type.send(Decision::AskEach).is_ok());
    let (_, answer) = questions.recv().await.unwrap();
    assert_eq!(
        border.submit("s", Some("alice"), call(8, &Get)).await,
        Some(refused(Refusal::Busy))
    );
    assert!(answer.send(Decision::Permit(KeyRule::Any)).is_ok());
    assert_eq!(recv(first).await, Some(replied(&0_u32)));
    let next = border.post("s", Some("alice"), call(8, &Get)).await;
    let (key, answer) = questions.recv().await.unwrap();
    assert_eq!(key, Some(encoded(&8_u32)));
    assert!(answer.send(Decision::Deny).is_ok());
    assert_eq!(recv(next).await, Some(refused(Refusal::Denied)));
    assert_eq!(border.seen(), [(7, Get::NAME)]);
}

#[tokio::test(start_paused = true)]
async fn one_session_cannot_take_the_room_of_another() {
    let pending = Capacity::from_const(1);
    let mut border = border(RouterConfig::builder().pending_per_session(pending).build());
    let held = border.post("a", Some("alice"), call(7, &Hold)).await;
    until_seen(&mut border, Hold::NAME).await;
    assert_eq!(
        border.submit("a", Some("alice"), call(7, &Get)).await,
        Some(refused(Refusal::Busy))
    );
    let other = border.post("b", Some("bob"), call(8, &Get)).await;
    assert!(border.gate.send(1).is_ok());
    assert_eq!(recv(held).await, Some(replied(&1_u32)));
    assert_eq!(
        recv(other).await,
        Some(replied(&0_u32)),
        "a full session refused another's call"
    );
    let mut answer = None;
    for _ in 0..100 {
        answer = border.submit("a", Some("alice"), call(7, &Get)).await;
        if answer != Some(refused(Refusal::Busy)) {
            break;
        }
        tokio::time::sleep(Duration::from_millis(1)).await;
    }
    assert_eq!(
        answer,
        Some(replied(&0_u32)),
        "an answered call kept its room"
    );
}

/// One shard for one session, which may have `pending` messages unanswered.
fn single(pending: usize) -> RouterConfig {
    RouterConfig::builder()
        .session_shards(NonZeroU16::MIN)
        .sessions_per_shard(Capacity::ONE)
        .pending_per_session(Capacity::from_const(pending))
        .build()
}

/// Open the session `a` with `token` and have it admit a call that waits for
/// the gate.
async fn holding(
    border: &mut Started,
    token: &str,
) -> <TokioChannels as Channels>::Receiver<Answer> {
    let held = border.post("a", Some(token), call(7, &Hold)).await;
    assert_eq!(border.seen.recv().await, Some((7, Hold::NAME)));
    held
}

#[tokio::test(start_paused = true)]
async fn a_session_opened_again_has_no_new_room_for_messages() {
    let mut border = border(single(1));
    let get = || call(7, &Get);
    let held = holding(&mut border, "alice").await;
    for _ in 0..3 {
        border.close("a").await;
        assert_eq!(
            border.submit("a", Some("alice"), get()).await,
            Some(refused(Refusal::Busy)),
            "closing the session made room beside its unanswered call"
        );
    }
    assert!(border.gate.send(5).is_ok());
    assert_eq!(recv(held).await, Some(replied(&5_u32)));
    assert_eq!(
        border.submit("a", None, get()).await,
        Some(replied(&0_u32)),
        "the answered call kept its place, or the session did not open"
    );
    assert_eq!(border.seen(), [(7, Get::NAME)]);
}

#[tokio::test(start_paused = true)]
async fn a_closed_session_keeps_its_place_until_its_messages_are_answered() {
    let mut border = border(single(1));
    let get = || call(7, &Get);
    let held = holding(&mut border, "alice").await;
    border.close("a").await;
    for _ in 0..2 {
        assert_eq!(
            border.submit("b", Some("bob"), get()).await,
            Some(refused(Refusal::Busy)),
            "another session took the place of one that owes an answer"
        );
        border.close("b").await;
        border.close("a").await;
    }
    assert!(border.gate.send(5).is_ok());
    assert_eq!(recv(held).await, Some(replied(&5_u32)));
    assert_eq!(
        border.submit("b", Some("bob"), get()).await,
        Some(replied(&0_u32)),
        "a closed session that owes nothing kept its place"
    );
    assert_eq!(border.seen(), [(7, Get::NAME)]);
}

/// The shard notices the expiry either at a frame of the session or when it
/// looks for room for another one.
#[tokio::test(start_paused = true)]
async fn an_expired_session_keeps_its_place_until_its_messages_are_answered() {
    let get = || call(7, &Get);
    for noticed in [true, false] {
        for (session, token) in [("a", "alice"), ("b", "bob")] {
            let mut border = border(single(1));
            let held = holding(&mut border, "short").await;
            tokio::time::advance(Duration::from_secs(11)).await;
            if noticed {
                assert_eq!(
                    border.submit("a", None, get()).await,
                    Some(refused(Refusal::Closed))
                );
            }
            for _ in 0..2 {
                assert_eq!(
                    border.submit(session, Some(token), get()).await,
                    Some(refused(Refusal::Busy)),
                    "{session} had room beside the unanswered call"
                );
            }
            assert!(border.gate.send(5).is_ok());
            assert_eq!(recv(held).await, Some(replied(&5_u32)));
            assert_eq!(
                border.submit(session, Some(token), get()).await,
                Some(replied(&0_u32)),
                "{session} had no room after the call was answered"
            );
            assert_eq!(border.seen(), [(7, Get::NAME)]);
        }
    }
}

/// Answer one of two calls while their session is closed, and the others
/// after it was opened and closed again.
#[tokio::test(start_paused = true)]
async fn an_answer_gives_back_its_place_wherever_the_session_went() {
    let mut border = border(single(2));
    let hold = || call(7, &Hold);
    let busy = || Some(refused(Refusal::Busy));
    let first = holding(&mut border, "alice").await;
    let second = border.post("a", None, hold()).await;
    border.close("a").await;
    assert!(border.gate.send(1).is_ok());
    assert_eq!(recv(first).await, Some(replied(&1_u32)));
    assert_eq!(
        border.submit("b", Some("bob"), call(7, &Get)).await,
        busy(),
        "a closed session lost its place with a call unanswered"
    );
    let third = border.post("a", Some("alice"), hold()).await;
    assert_eq!(
        border.submit("a", Some("alice"), hold()).await,
        busy(),
        "a session opened again forgot the call it still owes"
    );
    border.close("a").await;
    assert_eq!(border.submit("a", Some("alice"), hold()).await, busy());
    for (held, count) in [(second, 2_u32), (third, 3)] {
        assert!(border.gate.send(count).is_ok());
        assert_eq!(recv(held).await, Some(replied(&count)));
    }
    border.close("a").await;
    assert_eq!(
        border.submit("b", Some("bob"), call(7, &Get)).await,
        Some(replied(&0_u32)),
        "a session whose calls were all answered kept its place"
    );
}

/// Other credentials replaced those of the session and expired first, so it
/// is kept, refusing, when it closes.
#[tokio::test(start_paused = true)]
async fn a_session_kept_for_its_old_credentials_still_owes_once_closed() {
    let mut border = border(single(1));
    let get = || call(7, &Get);
    let held = holding(&mut border, "alice").await;
    let short = Credentials::bearer(b"short".to_vec());
    let refreshed = border.post_refresh_for("a", short, false).await;
    assert_eq!(recv(refreshed).await, Some(Answer::Taken));
    tokio::time::advance(Duration::from_secs(11)).await;
    assert_eq!(
        border.submit("a", Some("alice"), get()).await,
        Some(refused(Refusal::Closed))
    );
    border.close("a").await;
    assert_eq!(
        border.submit("b", Some("bob"), get()).await,
        Some(refused(Refusal::Busy)),
        "another session took the place of one that owes an answer"
    );
    assert!(border.gate.send(5).is_ok());
    assert_eq!(recv(held).await, Some(replied(&5_u32)));
    assert_eq!(
        border.submit("b", Some("bob"), get()).await,
        Some(replied(&0_u32))
    );
}

/// [`border`], with some exports in a codec that panics on `breaks`.
pub(crate) fn breaking(router: RouterConfig, breaks: Breaks) -> Started {
    start_breaking(router, breaks, |boot| {
        (
            teatro_router_fixtures::pin_plug!(boot, HostConfig::default(), table()),
            teatro_router_fixtures::pin_plug!(
                boot,
                HostConfig::default(),
                GrantsFromSubject::new()
            ),
        )
    })
}

/// Decode a key or a message with a codec that panics, for a call and for a
/// one-way message, then go on with the peer's session and with another one
/// of the same shard. Neither presents credentials again, so neither could
/// be opened anew.
#[tokio::test(start_paused = true)]
async fn a_codec_that_panics_on_decoding_costs_only_its_message() {
    let get = || call(7, &Get);
    let config = RouterConfig::builder()
        .session_shards(NonZeroU16::MIN)
        .pending_per_session(Capacity::ONE)
        .build();
    for breaks in [Breaks::Key, Breaks::Message] {
        for broken in [call(7, &Reset), frame(7, Kind::Send, &Add { n: 1 })] {
            let border = breaking(config, breaks);
            for (session, token) in [("a", "alice"), ("b", "bob")] {
                assert_eq!(
                    border.submit(session, Some(token), get()).await,
                    Some(replied(&0_u32))
                );
            }
            assert_eq!(
                border.submit("a", None, broken).await,
                None,
                "a message that could not be decoded was answered"
            );
            for session in ["a", "b"] {
                assert_eq!(
                    border.submit(session, None, get()).await,
                    Some(replied(&0_u32)),
                    "the session {session} did not go on after {breaks:?}"
                );
            }
        }
    }
}

#[tokio::test(start_paused = true)]
async fn a_message_whose_task_panicked_gives_its_place_back() {
    let pending = Capacity::from_const(1);
    let config = RouterConfig::builder().pending_per_session(pending).build();
    let mut border = breaking(config, Breaks::Reply);
    assert_eq!(
        border.submit("a", Some("alice"), call(7, &Reset)).await,
        None,
        "a reply that could not be encoded was answered"
    );
    assert_eq!(
        border.submit("a", Some("alice"), call(7, &Get)).await,
        Some(replied(&0_u32)),
        "the message whose task panicked kept its place"
    );
    assert_eq!(border.seen(), [(7, Reset::NAME), (7, Get::NAME)]);
}

#[tokio::test(start_paused = true)]
async fn frames_beyond_the_admission_backlog_are_refused() {
    let config = RouterConfig::builder()
        .admission_backlog(Capacity::from_const(1))
        .plug_timeout(Duration::from_secs(1))
        .build();
    let mut border = border(config);
    let first = border.post("s", Some("silent"), call(7, &Get)).await;
    assert_eq!(
        border.submit("s", Some("silent"), call(7, &Get)).await,
        Some(refused(Refusal::Busy))
    );
    assert_eq!(recv(first).await, Some(refused(Refusal::Unauthenticated)));
    assert_eq!(border.seen(), []);
}

#[tokio::test(start_paused = true)]
async fn a_call_the_border_silo_cannot_take_is_told_apart_from_no_reply() {
    let hosted = HostConfig::builder()
        .mailbox(Capacity::from_const(1))
        .build();
    let mut border = start_with(RouterConfig::default(), hosted, |boot| {
        (
            teatro_router_fixtures::pin_plug!(boot, HostConfig::default(), table()),
            teatro_router_fixtures::pin_plug!(
                boot,
                HostConfig::default(),
                GrantsFromSubject::new()
            ),
        )
    });
    let held = border.post("a", Some("alice"), call(7, &Hold)).await;
    until_seen(&mut border, Hold::NAME).await;
    let queued = border.post("a", Some("alice"), call(7, &Get)).await;
    tokio::time::sleep(Duration::from_millis(10)).await;
    assert_eq!(
        border.submit("a", Some("alice"), call(7, &Get)).await,
        Some(Answer::Undelivered),
        "a call no mailbox had room for came back as no reply"
    );
    assert_eq!(
        recv(held).await,
        Some(Answer::NoReply),
        "a call that timed out came back as something else"
    );
    drop(queued);
}

#[tokio::test(start_paused = true)]
async fn an_authoriser_that_never_answers_denies() {
    let config = RouterConfig::builder()
        .plug_timeout(Duration::from_secs(1))
        .build();
    let mut border = start(config, |boot| {
        (
            teatro_router_fixtures::pin_plug!(boot, HostConfig::default(), table()),
            teatro_router_fixtures::pin_plug!(boot, HostConfig::default(), Mute),
        )
    });
    assert_eq!(
        border.submit("a", Some("alice"), call(7, &Get)).await,
        Some(refused(Refusal::Denied))
    );
    assert_eq!(border.seen(), []);
}

/// The next question, which fails the test when it does not come.
async fn asked(questions: &mut mpsc::UnboundedReceiver<Question>) -> Question {
    // The paused clock would otherwise wait for ever.
    let soon = tokio::time::timeout(Duration::from_hours(1), questions.recv());
    soon.await.unwrap().unwrap()
}

/// The time limit of the plug comes first, or that of every call of the silo.
#[tokio::test(start_paused = true)]
async fn a_plug_that_did_not_answer_is_asked_again() {
    let call_limit = SiloConfig::default().response_timeout;
    for (plug_timeout, ended) in [
        (Duration::from_secs(1), Duration::from_secs(1)),
        (call_limit * 2, call_limit),
    ] {
        let router = RouterConfig::builder().plug_timeout(plug_timeout).build();
        let (mut border, mut questions) = every(router);
        let posted = Instant::now();
        let first = border.post("s", Some("alice"), call(7, &Get)).await;
        let (_, late) = asked(&mut questions).await;
        let second = border.post("s", Some("alice"), call(8, &Get)).await;
        assert_eq!(recv(first).await, Some(refused(Refusal::Denied)));
        assert_eq!(recv(second).await, Some(refused(Refusal::Denied)));
        assert_eq!(posted.elapsed().as_secs(), ended.as_secs());

        let third = border.post("s", Some("alice"), call(7, &Get)).await;
        let (key, answer) = asked(&mut questions).await;
        assert_eq!(key, None);
        assert!(late.send(Decision::Deny).is_ok());
        assert!(answer.send(Decision::Permit(KeyRule::Any)).is_ok());
        assert_eq!(recv(third).await, Some(replied(&0_u32)));
        assert_eq!(
            border.submit("s", None, call(7, &Get)).await,
            Some(replied(&0_u32))
        );
        assert!(
            questions.try_recv().is_err(),
            "a kept answer was asked for again"
        );
        assert_eq!(border.seen(), [(7, Get::NAME); 2]);
    }
}

#[tokio::test(start_paused = true)]
async fn a_plug_that_could_not_be_asked_is_asked_later() {
    let (mut border, mut questions) = every(RouterConfig::default());
    let opened = border.post("s", Some("alice"), call(7, &Get)).await;
    let (_, answer) = asked(&mut questions).await;
    assert!(answer.send(Decision::Permit(KeyRule::Any)).is_ok());
    assert_eq!(recv(opened).await, Some(replied(&0_u32)));
    let add = || call(7, &Add { n: 1 });
    border.refuse_tasks();
    for _ in 0..2 {
        assert_eq!(
            border.submit("s", None, add()).await,
            Some(refused(Refusal::Denied))
        );
    }
    border.take_tasks();
    let served = border.post("s", None, add()).await;
    let (key, answer) = asked(&mut questions).await;
    assert_eq!(key, None);
    assert!(answer.send(Decision::Permit(KeyRule::Any)).is_ok());
    assert_eq!(recv(served).await, Some(replied(&1_u32)));
    assert_eq!(border.seen(), [(7, Get::NAME), (7, Add::NAME)]);
}

#[tokio::test(start_paused = true)]
async fn a_denial_of_a_message_type_is_kept() {
    let (mut border, mut questions) = every(RouterConfig::default());
    let first = border.post("s", Some("alice"), call(7, &Get)).await;
    let (_, answer) = asked(&mut questions).await;
    assert!(answer.send(Decision::Deny).is_ok());
    assert_eq!(recv(first).await, Some(refused(Refusal::Denied)));
    assert_eq!(
        border.submit("s", None, call(8, &Get)).await,
        Some(refused(Refusal::Denied))
    );
    assert!(
        questions.try_recv().is_err(),
        "a denial was asked for again"
    );
    assert_eq!(border.seen(), []);
}

#[tokio::test(start_paused = true)]
async fn a_session_waiting_for_a_decision_is_not_idle() {
    let idle = Duration::from_millis(1);
    let config = RouterConfig::builder()
        .session_shards(NonZeroU16::MIN)
        .session_idle(idle)
        .build();
    let border = start(config, |boot| {
        (
            teatro_router_fixtures::pin_plug!(boot, HostConfig::default(), table()),
            teatro_router_fixtures::pin_plug!(boot, HostConfig::default(), Mute),
        )
    });
    let held = border.post("a", Some("alice"), call(7, &Get)).await;
    tokio::time::sleep(idle * 2).await;
    assert_eq!(
        border.submit("nobody", None, call(7, &Get)).await,
        Some(refused(Refusal::Closed))
    );
    assert_eq!(
        recv(held).await,
        Some(refused(Refusal::Denied)),
        "the session was dropped with the frame it held"
    );
}

#[tokio::test(start_paused = true)]
async fn sessions_being_opened_do_not_keep_others_out() {
    let config = RouterConfig::builder()
        .session_shards(NonZeroU16::MIN)
        .sessions_per_shard(Capacity::from_const(1))
        .plug_timeout(Duration::from_secs(10))
        .build();
    let border = border(config);
    let _stuck = border.post("x", Some("silent"), call(7, &Get)).await;
    assert_eq!(
        border.submit("a", Some("alice"), call(7, &Get)).await,
        Some(replied(&0_u32)),
        "a session nobody could authenticate kept a real peer out"
    );
}

#[tokio::test(start_paused = true)]
async fn silent_peers_yield_their_places_to_new_ones() {
    let mut border = border(crowded(2));
    let first = border.post("x", Some("silent"), call(7, &Get)).await;
    let queued = border.post("x", Some("silent"), call(7, &Get)).await;
    tokio::time::advance(Duration::from_millis(1)).await;
    let second = border.post("y", Some("silent"), call(7, &Get)).await;
    tokio::time::advance(YIELDS_AFTER).await;
    assert_eq!(
        border.submit("a", Some("alice"), call(7, &Get)).await,
        Some(replied(&0_u32)),
        "silent peers kept a real one out"
    );
    for evicted in [first, queued] {
        assert_eq!(
            recv(evicted).await,
            Some(refused(Refusal::Busy)),
            "a frame of the session that yielded was not told to come back"
        );
    }
    assert_eq!(
        recv(second).await,
        Some(refused(Refusal::Unauthenticated)),
        "more than the oldest session yielded"
    );
    assert_eq!(border.seen(), [(7, Get::NAME)]);
}

#[tokio::test(start_paused = true)]
async fn a_session_keeps_its_place_until_it_has_to_yield() {
    let (border, mut questions) = steered(crowded(1));
    let first = border.post("a", Some("alice"), call(7, &Get)).await;
    let (_, answer) = questions.recv().await.unwrap();
    tokio::time::advance(YIELDS_AFTER.saturating_sub(Duration::from_millis(1))).await;
    assert_eq!(
        border.submit("b", Some("bob"), call(7, &Get)).await,
        Some(refused(Refusal::Busy))
    );
    assert!(answer.send(Ok(alice())).is_ok());
    assert_eq!(
        recv(first).await,
        Some(replied(&0_u32)),
        "a newcomer disturbed a session being authenticated"
    );
}

#[tokio::test(start_paused = true)]
async fn every_end_of_an_authentication_frees_its_place() {
    let config = RouterConfig {
        authenticating_yields_after: Duration::from_hours(1),
        ..crowded(1)
    };
    let border = border(config);
    let get = || call(7, &Get);
    assert_eq!(
        border.submit("a", Some("alice"), get()).await,
        Some(replied(&0_u32))
    );
    assert_eq!(
        border.submit("m", Some("mallory"), get()).await,
        Some(refused(Refusal::Unauthenticated)),
        "an accepted session kept its place"
    );
    assert_eq!(
        border.submit("s", Some("silent"), get()).await,
        Some(refused(Refusal::Unauthenticated)),
        "a refused session kept its place"
    );
    let closed = border.post("t", Some("silent"), get()).await;
    border.close("t").await;
    assert_eq!(
        recv(closed).await,
        Some(refused(Refusal::Closed)),
        "a session the plug never answered kept its place"
    );
    assert_eq!(
        border.submit("b", Some("bob"), get()).await,
        Some(replied(&0_u32)),
        "a closed session kept its place"
    );
}

#[tokio::test(start_paused = true)]
async fn a_session_authenticated_into_a_full_shard_is_refused() {
    let config = RouterConfig {
        sessions_per_shard: Capacity::from_const(1),
        ..crowded(1)
    };
    let border = border(config);
    let get = || call(7, &Get);
    assert_eq!(
        border.submit("a", Some("alice"), get()).await,
        Some(replied(&0_u32))
    );
    for _ in 0..2 {
        assert_eq!(
            border.submit("b", Some("bob"), get()).await,
            Some(refused(Refusal::Busy))
        );
    }
    assert_eq!(
        border.submit("a", None, get()).await,
        Some(replied(&0_u32)),
        "a session without room disturbed the open one"
    );
    border.close("a").await;
    assert_eq!(
        border.submit("b", Some("bob"), get()).await,
        Some(replied(&0_u32)),
        "the room of a closed session was not given to the next"
    );
}

#[tokio::test(start_paused = true)]
async fn authenticated_sessions_go_on_while_no_other_can_authenticate() {
    let border = border(crowded(1));
    let get = || call(7, &Get);
    assert_eq!(
        border.submit("a", Some("alice"), get()).await,
        Some(replied(&0_u32))
    );
    let stuck = border.post("x", Some("silent"), get()).await;
    assert_eq!(
        border.submit("b", Some("bob"), get()).await,
        Some(refused(Refusal::Busy))
    );
    assert_eq!(border.submit("a", None, get()).await, Some(replied(&0_u32)));
    assert_eq!(border.refresh("a", "narrow").await, Some(Answer::Taken));
    assert_eq!(border.submit("a", None, get()).await, Some(replied(&0_u32)));
    assert_eq!(recv(stuck).await, Some(refused(Refusal::Unauthenticated)));
}

/// Wait until the runtime runs `count` tasks, without letting time pass,
/// and hand back how many it runs.
pub(crate) async fn until_tasks(count: usize) -> usize {
    let runtime = tokio::runtime::Handle::current().metrics();
    for _ in 0..1000 {
        if runtime.num_alive_tasks() == count {
            break;
        }
        tokio::task::yield_now().await;
    }
    runtime.num_alive_tasks()
}

#[tokio::test(start_paused = true)]
async fn a_session_that_leaves_ends_its_authentication() {
    let (border, mut questions) = steered(crowded(1));
    let mut held = border.post("0", Some("bob"), call(7, &Get)).await;
    let mut unanswered = vec![questions.recv().await.unwrap()];
    let one = tokio::runtime::Handle::current()
        .metrics()
        .num_alive_tasks();
    for session in ["1", "2", "3"] {
        tokio::time::advance(YIELDS_AFTER).await;
        let next = border.post(session, Some("bob"), call(7, &Get)).await;
        assert_eq!(recv(held).await, Some(refused(Refusal::Busy)));
        unanswered.push(questions.recv().await.unwrap());
        held = next;
    }
    assert_eq!(
        until_tasks(one).await,
        one,
        "sessions that yielded left their tasks behind"
    );
    border.close("3").await;
    assert_eq!(recv(held).await, Some(refused(Refusal::Closed)));
    assert_eq!(
        until_tasks(one - 1).await,
        one - 1,
        "a session that closed left its task behind"
    );
}

/// How many tasks the runtime runs now.
pub(crate) fn tasks() -> usize {
    tokio::runtime::Handle::current()
        .metrics()
        .num_alive_tasks()
}

#[tokio::test(start_paused = true)]
async fn a_session_that_closes_ends_the_decision_it_asks() {
    let (asked, mut questions) = mpsc::unbounded_channel();
    let border = start(crowded(1), |boot| {
        (
            teatro_router_fixtures::pin_plug!(boot, HostConfig::default(), table()),
            teatro_router_fixtures::pin_plug!(boot, HostConfig::default(), Permitting(asked)),
        )
    });
    let idle = tasks();
    let held = border
        .post("s", Some("alice"), call(7, &Add { n: 1 }))
        .await;
    let _unanswered = questions.recv().await.unwrap();
    border.close("s").await;
    assert_eq!(recv(held).await, Some(refused(Refusal::Closed)));
    assert_eq!(
        until_tasks(idle).await,
        idle,
        "a session that closed left its task behind"
    );
}

#[tokio::test(start_paused = true)]
async fn a_session_that_closes_ends_the_decision_about_a_message() {
    let (asked, mut questions) = mpsc::unbounded_channel();
    let border = start(RouterConfig::default(), |boot| {
        (
            teatro_router_fixtures::pin_plug!(boot, HostConfig::default(), table()),
            teatro_router_fixtures::pin_plug!(boot, HostConfig::default(), PerKey(asked)),
        )
    });
    let idle = tasks();
    let held = border.post("s", Some("alice"), call(7, &Get)).await;
    let _unanswered = questions.recv().await.unwrap();
    border.close("s").await;
    assert_eq!(recv(held).await, Some(refused(Refusal::Closed)));
    assert_eq!(
        until_tasks(idle).await,
        idle,
        "a session that closed left its task behind"
    );
}

#[tokio::test(start_paused = true)]
async fn a_session_that_closes_ends_its_refresh() {
    let (asked, mut questions) = mpsc::unbounded_channel();
    let border = start(crowded(1), |boot| {
        (
            teatro_router_fixtures::pin_plug!(boot, HostConfig::default(), Known(asked)),
            teatro_router_fixtures::pin_plug!(
                boot,
                HostConfig::default(),
                GrantsFromSubject::new()
            ),
        )
    });
    let idle = tasks();
    assert_eq!(
        border.submit("s", Some("alice"), call(7, &Get)).await,
        Some(replied(&0_u32))
    );
    let refresh = border.post_refresh("s", "ask").await;
    let _unanswered = questions.recv().await.unwrap();
    border.close("s").await;
    assert_eq!(recv(refresh).await, Some(refused(Refusal::Closed)));
    assert_eq!(
        until_tasks(idle).await,
        idle,
        "a session that closed left its task behind"
    );
}

#[tokio::test(start_paused = true)]
async fn a_refresh_ends_the_decisions_it_asks_again() {
    let (asked, mut questions) = mpsc::unbounded_channel();
    let border = start(crowded(1), |boot| {
        (
            teatro_router_fixtures::pin_plug!(boot, HostConfig::default(), table()),
            teatro_router_fixtures::pin_plug!(boot, HostConfig::default(), Permitting(asked)),
        )
    });
    let idle = tasks();
    let _held = border
        .post("s", Some("alice"), call(7, &Add { n: 1 }))
        .await;
    let _dropped = questions.recv().await.unwrap();
    assert_eq!(border.refresh("s", "alice").await, Some(Answer::Taken));
    let _asked_again = questions.recv().await.unwrap();
    assert_eq!(
        until_tasks(idle + 1).await,
        idle + 1,
        "a refresh left the task of a dropped decision behind"
    );
}

/// The plug's answer and what ends the session are both queued before any
/// task runs. The shard then ends and reopens the session in one go, before
/// the task that asked the plug reads the answer and reports it.
#[tokio::test(start_paused = true)]
async fn a_late_answer_does_not_open_a_session_opened_again() {
    for evict in [true, false] {
        let (border, mut questions) = steered(crowded(1));
        let get = || call(7, &Get);
        let left = border.post("s", Some("bob"), get()).await;
        let (_, late) = questions.recv().await.unwrap();
        tokio::time::advance(YIELDS_AFTER).await;
        assert!(late.send(Ok(alice())).is_ok());
        let refusal = if evict {
            let _other = border.post("o", Some("bob"), get()).await;
            border.close("o").await;
            Refusal::Busy
        } else {
            border.close("s").await;
            Refusal::Closed
        };
        let mut again = border.post("s", Some("bob"), get()).await;
        assert_eq!(recv(left).await, Some(refused(refusal)));
        // The question about `o`, which closed at once, need not have left.
        tokio::time::sleep(Duration::from_millis(1)).await;
        let mut asked = questions.try_recv().unwrap();
        while let Ok(newer) = questions.try_recv() {
            asked = newer;
        }
        assert_eq!(
            border.refresh("s", "alice").await,
            Some(refused(Refusal::Closed)),
            "a late answer opened the session"
        );
        assert!(again.try_recv().is_err(), "a late answer was acted on");
        assert!(asked.1.send(Ok(alice())).is_ok());
        assert_eq!(recv(again).await, Some(replied(&0_u32)));
    }
}

#[test]
fn a_key_is_encoded_as_frames_name_it() {
    let key = 70_000_u32;
    let size = FrameSize { first: 1, limit: 8 };
    let own = encoded_key::<CounterApi, _>(&Postcard, &key, size);
    assert_eq!(own, Ok(call(key, &Get).key));
    let small = FrameSize { first: 1, limit: 2 };
    assert!(encoded_key::<CounterApi, _>(&Postcard, &key, small).is_err());
}

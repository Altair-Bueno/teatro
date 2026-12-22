//! The session core, driven with frames as a border binding hands them
//! over, against plugs the scenarios steer.

use core::time::Duration;

use teatro::Message as _;
use teatro::system::Kind;
use teatro_router::Answer;
use teatro_router::GrantsFromSubject;
use teatro_router::Refusal;
use teatro_router::RouterConfig;
use teatro_silo::Capacity;
use teatro_silo::HostConfig;
use teatro_silo::shared;

use crate::plugs::Mute;
use crate::plugs::PerMessage;
use crate::plugs::table;
use crate::silo::Add;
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
use crate::silo::start_with;

/// A border authenticating from the token table and letting the subject's
/// grants decide.
fn border(router: RouterConfig) -> Started {
    start(router, |boot| {
        (
            shared::pin_all(boot, HostConfig::default(), table()),
            shared::pin_all(boot, HostConfig::default(), GrantsFromSubject),
        )
    })
}

fn refused(refusal: Refusal) -> Answer {
    Answer::Refused(refusal)
}

/// Wait until the counters saw `name`, and hand back what they saw.
async fn until_seen(border: &mut Started, name: &str) -> Vec<(u32, &'static str)> {
    let mut seen = Vec::new();
    for _ in 0..1000 {
        seen.extend(border.seen());
        if seen.iter().any(|(_, seen)| *seen == name) {
            break;
        }
        tokio::time::sleep(Duration::from_millis(1)).await;
    }
    assert!(
        seen.iter().any(|(_, seen)| *seen == name),
        "the counters never saw {name}: {seen:?}"
    );
    seen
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
        for kind in [Kind::Reply(id), Kind::NoReply(id)] {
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
    for kind in [Kind::Outcome, Kind::NoOutcome, Kind::Moved] {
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

#[tokio::test(start_paused = true)]
#[ignore = "open: a frame a peer sends twice runs twice; bearer tokens replay until they expire, and the HTTP front-end runs over TLS, so no window is kept (router lane 4)"]
async fn replayed_frames_run_once() {
    let border = border(RouterConfig::default());
    let send = frame(7, Kind::Send, &Add { n: 1 });
    for _ in 0..2 {
        assert_eq!(
            border.submit("a", Some("alice"), send.clone()).await,
            Some(Answer::Taken)
        );
    }
    assert_eq!(
        border.submit("a", Some("alice"), call(7, &Get)).await,
        Some(replied(&1_u32)),
        "the replayed send ran twice"
    );
}

#[tokio::test(start_paused = true)]
async fn answers_asked_per_message_need_the_setting() {
    let plugs = |boot: &mut _| {
        (
            shared::pin_all(boot, HostConfig::default(), table()),
            shared::pin_all(boot, HostConfig::default(), PerMessage),
        )
    };
    let mut cached = start(RouterConfig::default(), plugs);
    assert_eq!(
        cached.submit("a", Some("alice"), call(7, &Get)).await,
        Some(refused(Refusal::Denied))
    );
    assert_eq!(cached.seen(), []);
    let mut asked = start(
        RouterConfig::builder().per_message_decisions(true).build(),
        plugs,
    );
    assert_eq!(
        asked.submit("a", Some("alice"), call(7, &Get)).await,
        Some(replied(&0_u32))
    );
    assert_eq!(
        asked.submit("a", Some("alice"), call(8, &Get)).await,
        Some(refused(Refusal::Denied))
    );
    assert_eq!(asked.seen(), [(7, Get::NAME)]);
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
            shared::pin_all(boot, HostConfig::default(), table()),
            shared::pin_all(boot, HostConfig::default(), GrantsFromSubject),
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
            shared::pin_all(boot, HostConfig::default(), table()),
            shared::pin_all(boot, HostConfig::default(), Mute),
        )
    });
    assert_eq!(
        border.submit("a", Some("alice"), call(7, &Get)).await,
        Some(refused(Refusal::Denied))
    );
    assert_eq!(border.seen(), []);
}

#[tokio::test(start_paused = true)]
#[ignore = "open: sessions being authenticated count against sessions_per_shard, so peers presenting tokens a slow authenticator never accepts keep real peers out for plug_timeout; no bound per source exists yet"]
async fn sessions_being_opened_do_not_keep_others_out() {
    let config = RouterConfig::builder()
        .session_shards(core::num::NonZeroU16::MIN)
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

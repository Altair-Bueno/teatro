//! A drain of the border silo leaves no peer without the answer to what the
//! shards took from it, and lets nothing new in.

use alloc::rc::Rc;
use core::future::Future;
use core::pin::Pin;
use core::pin::pin;
use core::time::Duration;

use teatro::Message as _;
use teatro_router::authenticate::Refused;
use teatro_router::authenticate::Subject;
use teatro_router::authorize::Decision;
use teatro_router::authorize::KeyRule;
use teatro_router::border::RouterConfig;
use teatro_router::front::Answer;
use teatro_router::front::Refusal;
use teatro_silo::DrainConfig;
use teatro_silo::Drained;
use teatro_silo::HostConfig;
use tokio::sync::mpsc;
use tokio::sync::oneshot;

use crate::border::border;
use crate::border::breaking;
use crate::plugs::Known;
use crate::plugs::Permitting;
use crate::plugs::alice;
use crate::silo::Add;
use crate::silo::Breaks;
use crate::silo::Get;
use crate::silo::Hold;
use crate::silo::Started;
use crate::silo::call;
use crate::silo::recv;
use crate::silo::replied;
use crate::silo::start;
use crate::silo::until_seen;

const DRAINING: Answer = Answer::Refused(Refusal::Draining);

/// A border whose plugs ask the test.
struct Asking {
    border: Started,
    who: mpsc::UnboundedReceiver<oneshot::Sender<Result<Subject, Refused>>>,
    may: mpsc::UnboundedReceiver<oneshot::Sender<Decision>>,
}

fn asking() -> Asking {
    let (asked, who) = mpsc::unbounded_channel();
    let (decide, may) = mpsc::unbounded_channel();
    let border = start(RouterConfig::default(), |boot| {
        (
            teatro_router_fixtures::pin_plug!(boot, HostConfig::default(), Known(asked)),
            teatro_router_fixtures::pin_plug!(boot, HostConfig::default(), Permitting(decide)),
        )
    });
    Asking { border, who, may }
}

/// Run `drain` until nothing on the paused runtime can go on without the
/// test, and check that it still waits.
async fn waits(drain: &mut Pin<&mut impl Future<Output = Drained>>) {
    let idle = Duration::from_millis(1);
    assert!(
        tokio::time::timeout(idle, drain).await.is_err(),
        "the drain ended before every peer was answered"
    );
}

#[tokio::test(start_paused = true)]
async fn a_drain_waits_for_the_answers_to_admitted_messages() {
    let mut border = border(RouterConfig::default());
    let held = border.post("a", Some("alice"), call(7, &Hold)).await;
    until_seen(&mut border, Hold::NAME).await;
    let mut drain = pin!(border.running.drain(DrainConfig::default()));
    waits(&mut drain).await;
    assert!(border.gate.send(5).is_ok());
    assert!(drain.await.is_clean());
    assert_eq!(recv(held).await, Some(replied(&5_u32)));
}

#[tokio::test(start_paused = true)]
async fn a_drain_waits_for_a_frame_being_authenticated_and_serves_it() {
    let mut asking = asking();
    let held = asking.border.post("n", Some("ask"), call(7, &Get)).await;
    let subject = asking.who.recv().await.unwrap();
    let mut drain = pin!(asking.border.running.drain(DrainConfig::default()));
    waits(&mut drain).await;
    assert!(subject.send(Ok(alice())).is_ok());
    assert!(drain.await.is_clean());
    assert_eq!(recv(held).await, Some(replied(&0_u32)));
}

#[tokio::test(start_paused = true)]
async fn a_drain_waits_for_a_frame_being_decided_and_serves_it() {
    let mut asking = asking();
    let add = call(7, &Add { n: 1 });
    let held = asking.border.post("s", Some("any"), add).await;
    let decision = asking.may.recv().await.unwrap();
    let mut drain = pin!(asking.border.running.drain(DrainConfig::default()));
    waits(&mut drain).await;
    let permit = Decision::Permit(KeyRule::Any);
    assert!(decision.send(permit).is_ok());
    assert!(drain.await.is_clean());
    assert_eq!(recv(held).await, Some(replied(&1_u32)));
}

#[tokio::test(start_paused = true)]
async fn a_drain_waits_for_a_refresh() {
    let mut asking = asking();
    let get = call(7, &Get);
    assert_eq!(
        asking.border.submit("s", Some("any"), get).await,
        Some(replied(&0_u32))
    );
    let refreshed = asking.border.post_refresh("s", "ask").await;
    let subject = asking.who.recv().await.unwrap();
    let mut drain = pin!(asking.border.running.drain(DrainConfig::default()));
    waits(&mut drain).await;
    assert!(subject.send(Ok(alice())).is_ok());
    assert!(drain.await.is_clean());
    assert_eq!(recv(refreshed).await, Some(Answer::Taken));
}

#[tokio::test(start_paused = true)]
async fn a_draining_shard_refuses_everything_new() {
    let mut border = border(RouterConfig::default());
    let held = border.post("a", Some("alice"), call(7, &Hold)).await;
    let mut seen = until_seen(&mut border, Hold::NAME).await;
    let running = Rc::clone(&border.running);
    let mut drain = pin!(running.drain(DrainConfig::default()));
    waits(&mut drain).await;
    let get = || call(7, &Get);
    assert_eq!(
        border.submit("a", None, get()).await,
        Some(DRAINING),
        "an open session admitted a message"
    );
    assert_eq!(
        border.submit("b", Some("bob"), get()).await,
        Some(DRAINING),
        "a session opened"
    );
    assert_eq!(border.refresh("a", "narrow").await, Some(DRAINING));
    assert!(border.gate.send(5).is_ok());
    assert!(drain.await.is_clean());
    assert_eq!(recv(held).await, Some(replied(&5_u32)));
    assert_eq!(border.submit("a", None, get()).await, Some(DRAINING));
    seen.extend(border.seen());
    assert_eq!(seen, [(7, Hold::NAME)], "a refused message ran");
}

#[tokio::test(start_paused = true)]
async fn a_drain_whose_window_passes_says_so() {
    let mut border = border(RouterConfig::default());
    let held = border.post("a", Some("alice"), call(7, &Hold)).await;
    until_seen(&mut border, Hold::NAME).await;
    let window = Some(Duration::from_secs(1));
    let drained = border
        .running
        .drain(DrainConfig::builder().window(window).build())
        .await;
    assert!(drained.cut_short, "a message was still unanswered");
    assert!(border.gate.send(5).is_ok());
    assert_eq!(recv(held).await, Some(replied(&5_u32)));
}

#[tokio::test(start_paused = true)]
async fn a_drain_waits_for_the_messages_of_a_session_that_closed() {
    let mut border = border(RouterConfig::default());
    let held = border.post("a", Some("alice"), call(7, &Hold)).await;
    until_seen(&mut border, Hold::NAME).await;
    border.close("a").await;
    let mut drain = pin!(border.running.drain(DrainConfig::default()));
    waits(&mut drain).await;
    assert!(border.gate.send(5).is_ok());
    assert!(drain.await.is_clean());
    assert_eq!(recv(held).await, Some(replied(&5_u32)));
}

/// Its peer hears at once, but the plug still runs the query, although nobody
/// awaits it any more.
#[tokio::test(start_paused = true)]
async fn a_session_closed_during_a_drain_lets_it_go() {
    let mut asking = asking();
    let held = asking.border.post("n", Some("ask"), call(7, &Get)).await;
    let unanswered = asking.who.recv().await.unwrap();
    let mut drain = pin!(asking.border.running.drain(DrainConfig::default()));
    waits(&mut drain).await;
    asking.border.close("n").await;
    assert_eq!(recv(held).await, Some(Answer::Refused(Refusal::Closed)));
    waits(&mut drain).await;
    drop(unanswered);
    let soon = Duration::from_millis(1);
    let drained = tokio::time::timeout(soon, drain).await;
    assert!(drained.unwrap().is_clean());
}

#[tokio::test(start_paused = true)]
async fn a_query_of_a_plug_that_never_ends_cuts_a_drain_short() {
    let mut asking = asking();
    let held = asking.border.post("n", Some("ask"), call(7, &Get)).await;
    let _unanswered = asking.who.recv().await.unwrap();
    let drained = asking.border.running.drain(DrainConfig::default()).await;
    assert!(drained.cut_short, "{drained:?}");
    let refused = Answer::Refused(Refusal::Unauthenticated);
    assert_eq!(recv(held).await, Some(refused));
}

#[tokio::test(start_paused = true)]
async fn a_peer_that_hung_up_does_not_hold_a_drain() {
    let mut border = border(RouterConfig::default());
    drop(border.post("a", Some("alice"), call(7, &Hold)).await);
    until_seen(&mut border, Hold::NAME).await;
    let mut drain = pin!(border.running.drain(DrainConfig::default()));
    waits(&mut drain).await;
    assert!(border.gate.send(5).is_ok());
    assert!(drain.await.is_clean());
}

#[tokio::test(start_paused = true)]
async fn every_drain_waits_also_after_one_was_given_up() {
    let mut border = border(RouterConfig::default());
    let held = border.post("a", Some("alice"), call(7, &Hold)).await;
    until_seen(&mut border, Hold::NAME).await;
    {
        let mut given_up = pin!(border.running.drain(DrainConfig::default()));
        waits(&mut given_up).await;
    }
    let mut second = pin!(border.running.drain(DrainConfig::default()));
    waits(&mut second).await;
    let mut third = pin!(border.running.drain(DrainConfig::default()));
    waits(&mut third).await;
    waits(&mut second).await;
    assert!(border.gate.send(5).is_ok());
    let (second, third) = tokio::join!(second, third);
    assert!(second.is_clean() && third.is_clean());
    assert_eq!(recv(held).await, Some(replied(&5_u32)));
    assert!(
        border
            .running
            .drain(DrainConfig::default())
            .await
            .is_clean(),
        "a border that drained does not drain again"
    );
}

/// The task of the message panics while it encodes the reply, so nobody but
/// the drain wakes the shard.
#[tokio::test(start_paused = true)]
async fn a_message_whose_task_panicked_does_not_hold_a_drain() {
    let mut border = breaking(RouterConfig::default(), Breaks::Reply);
    let held = border.post("a", Some("alice"), call(7, &Hold)).await;
    until_seen(&mut border, Hold::NAME).await;
    let mut drain = pin!(border.running.drain(DrainConfig::default()));
    waits(&mut drain).await;
    assert!(border.gate.send(5).is_ok());
    let drained = tokio::time::timeout(Duration::from_hours(1), drain).await;
    assert!(drained.unwrap().is_clean());
    assert_eq!(recv(held).await, None);
}

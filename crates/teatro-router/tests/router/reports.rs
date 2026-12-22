//! What the tasks of a shard report reaches it although its mailbox, which
//! holds one message, stays full until their posts gave up.
//!
//! The border's clock stands still, so a post gives up exactly when the
//! test lets its wait lapse. A shard's turn lasts as long as the test holds
//! its [`Stall`]: the turn answers a [`Slow`] peer.

use alloc::sync::Arc;
use alloc::task::Wake;
use core::convert::Infallible;
use core::future::Future;
use core::num::NonZeroU16;
use core::task::Context;
use core::task::Waker;
use core::time::Duration;

use teatro::Dispatch;
use teatro::Grain;
use teatro::Pinned;
use teatro::Query;
use teatro_router::Answer;
use teatro_router::Authenticate;
use teatro_router::AuthenticateApi;
use teatro_router::AuthorizeApi;
use teatro_router::Cache;
use teatro_router::Decide;
use teatro_router::Decision;
use teatro_router::KeyRule;
use teatro_router::Refusal;
use teatro_router::Refused;
use teatro_router::RouterConfig;
use teatro_router::Subject;
use teatro_silo::Capacity;
use teatro_silo::Channels;
use teatro_silo::HostConfig;
use teatro_silo::Silo as _;
use teatro_silo::shared;
use teatro_tokio::TokioChannels;
use tokio::sync::mpsc;
use tokio::sync::oneshot;

use crate::plugs::alice;
use crate::silo::Add;
use crate::silo::Get;
use crate::silo::Hold;
use crate::silo::Started;
use crate::silo::Wait;
use crate::silo::call;
use crate::silo::recv;
use crate::silo::replied;
use crate::silo::start_still;

/// Knows every peer as alice; the token `"ask"` is the test's to answer.
#[derive(Dispatch)]
struct Known(mpsc::UnboundedSender<oneshot::Sender<Result<Subject, Refused>>>);

impl Grain for Known {
    type Interface = AuthenticateApi;
    type Error = Infallible;
}

impl Pinned for Known {}

impl<C: Send> Query<Authenticate, C> for Known {
    fn query(
        &self,
        msg: Authenticate,
        _: &mut C,
    ) -> impl Future<Output = Result<Result<Subject, Refused>, Infallible>> + Send {
        let (answer, answered) = oneshot::channel();
        if msg.credentials.presented == b"ask" {
            let _test_gone = self.0.send(answer);
        } else {
            let _asker_gone = answer.send(Ok(alice()));
        }
        async move { Ok(answered.await.unwrap_or(Err(Refused))) }
    }
}

/// Permits everything; whether `add` is permitted is the test's to answer.
#[derive(Dispatch)]
struct Permitting(mpsc::UnboundedSender<oneshot::Sender<Decision>>);

impl Grain for Permitting {
    type Interface = AuthorizeApi;
    type Error = Infallible;
}

impl Pinned for Permitting {}

impl<C: Send> Query<Decide, C> for Permitting {
    fn query(
        &self,
        msg: Decide,
        _: &mut C,
    ) -> impl Future<Output = Result<Decision, Infallible>> + Send {
        let (answer, answered) = oneshot::channel();
        if msg.resource.message == call(7, &Add { n: 1 }).header.message {
            let _test_gone = self.0.send(answer);
        } else {
            let _asker_gone = answer.send(Decision::Permit {
                keys: KeyRule::Any,
                cache: Cache::Session,
            });
        }
        async move { Ok(answered.await.unwrap_or(Decision::Deny)) }
    }
}

/// Holds up whoever answered a [`Slow`] peer, until dropped.
type Stall = std::sync::mpsc::Sender<Infallible>;

/// A peer that holds up whoever hands it something, until the test, which
/// it hands a [`Stall`], lets go of that.
struct Slow(mpsc::UnboundedSender<Stall>);

impl Wake for Slow {
    fn wake(self: Arc<Self>) {
        let (stall, stalled) = std::sync::mpsc::channel();
        let _test_gone = self.0.send(stall);
        let _let_go = stalled.recv();
    }
}

/// Make the peer waiting for `answered` a [`Slow`] one, which hands its
/// [`Stall`] to the channel returned.
fn slow_down(
    answered: &mut <TokioChannels as Channels>::Receiver<Answer>,
) -> mpsc::UnboundedReceiver<Stall> {
    let (slow, stalls) = mpsc::unbounded_channel();
    let slow = Waker::from(Arc::new(Slow(slow)));
    let polled = answered.poll_recv(&mut Context::from_waker(&slow));
    assert!(
        polled.is_pending(),
        "the answer came before the test let it"
    );
    stalls
}

/// A border of one shard, whose mailbox holds one message, and whose
/// sessions admit one message at a time.
struct Cramped {
    border: Started,
    /// Every wait of the border.
    waits: mpsc::UnboundedReceiver<Wait>,
    /// Authentications the test answers.
    who: mpsc::UnboundedReceiver<oneshot::Sender<Result<Subject, Refused>>>,
    /// Decisions the test answers.
    may: mpsc::UnboundedReceiver<oneshot::Sender<Decision>>,
    /// How many tasks run while no session waits for anything.
    tasks: usize,
}

/// A shard in the middle of a turn, its mailbox full.
struct Stuck {
    stall: Stall,
    next: <TokioChannels as Channels>::Receiver<Answer>,
}

impl Stuck {
    /// Let the shard go on, until it handled the message that filled its
    /// mailbox.
    async fn release(self) {
        drop(self.stall);
        assert_eq!(
            recv(self.next).await,
            Some(Answer::Refused(Refusal::Closed)),
            "the message that filled the mailbox was not handled"
        );
    }
}

impl Cramped {
    /// Start the border, with the session `"s"` open and `get` and `hold`
    /// decided for it.
    async fn start() -> Self {
        let (asked, who) = mpsc::unbounded_channel();
        let (decide, may) = mpsc::unbounded_channel();
        let router = RouterConfig::builder()
            .session_shards(NonZeroU16::MIN)
            .pending_per_session(Capacity::ONE)
            .build();
        let hosted = HostConfig::builder().mailbox(Capacity::ONE).build();
        let (border, waits) = start_still(router, hosted, |boot| {
            (
                shared::pin_all(boot, HostConfig::default(), Known(asked)),
                shared::pin_all(boot, HostConfig::default(), Permitting(decide)),
            )
        });
        let cramped = Self {
            tasks: tasks(),
            border,
            waits,
            who,
            may,
        };
        assert_eq!(cramped.get().await, Some(replied(&0_u32)));
        cramped.settled().await;
        assert!(cramped.border.gate.send(1).is_ok());
        assert_eq!(
            cramped.border.submit("s", None, call(7, &Hold)).await,
            Some(replied(&1_u32))
        );
        cramped.settled().await;
        cramped
    }

    async fn get(&self) -> Option<Answer> {
        self.border.submit("s", Some("any"), call(7, &Get)).await
    }

    /// Wait until every task a shard spawned ended.
    async fn settled(&self) {
        for _ in 0..10_000 {
            if tasks() == self.tasks {
                return;
            }
            tokio::time::sleep(Duration::from_millis(1)).await;
        }
        assert_eq!(tasks(), self.tasks, "a shard's task never ended");
    }

    /// The next wait of the length of the silo's response timeout that is
    /// not over: with every other task settled, the one of the only task
    /// left.
    async fn waiting(&mut self) -> Wait {
        let timeout = self.border.silo.config().response_timeout;
        loop {
            let mut wait = self.waits.recv().await.unwrap();
            if wait.wanted == timeout && !wait.is_over() {
                return wait;
            }
        }
    }

    /// Hold the shard in a turn, and fill its mailbox.
    async fn stick(&self) -> Stuck {
        let (answer, mut answered) = TokioChannels::channel(Capacity::ONE);
        let mut stalls = slow_down(&mut answered);
        let get = call(7, &Get);
        self.border.post_for("nobody", None, get, answer).await;
        let stall = stalls.recv().await.unwrap();
        let next = self.border.post("nobody", None, call(7, &Get)).await;
        Stuck { stall, next }
    }

    /// Hold the shard in a turn with its mailbox full, `answer` what its
    /// only task awaits, and let the shard go on once the task's post to it
    /// gave up.
    async fn report_in_vain(&mut self, answer: impl FnOnce(&Self)) {
        let awaited = self.waiting().await;
        let stuck = self.stick().await;
        answer(self);
        awaited.over().await;
        self.waiting().await.lapse().await;
        stuck.release().await;
    }
}

fn tasks() -> usize {
    tokio::runtime::Handle::current()
        .metrics()
        .num_alive_tasks()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_answered_message_gives_its_place_back() {
    let mut cramped = Cramped::start().await;
    let held = cramped.border.post("s", None, call(7, &Hold)).await;
    cramped
        .report_in_vain(|cramped| assert!(cramped.border.gate.send(5).is_ok()))
        .await;
    assert_eq!(recv(held).await, Some(replied(&5_u32)));
    assert_eq!(
        cramped.get().await,
        Some(replied(&0_u32)),
        "an answered message kept its place"
    );
}

/// The task that answers the peer is held up right after the answer left.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_peer_with_its_answer_finds_the_place_free() {
    let cramped = Cramped::start().await;
    let mut held = cramped.border.post("s", None, call(7, &Hold)).await;
    let mut stalls = slow_down(&mut held);
    assert!(cramped.border.gate.send(5).is_ok());
    let stall = stalls.recv().await.unwrap();
    assert_eq!(held.try_recv(), Ok(replied(&5_u32)));
    assert_eq!(
        cramped.get().await,
        Some(replied(&0_u32)),
        "the answer left before the message gave its place back"
    );
    drop(stall);
    cramped.settled().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_decision_reaches_the_frames_waiting_for_it() {
    let mut cramped = Cramped::start().await;
    let add = call(7, &Add { n: 1 });
    let mut held = cramped.border.post("s", None, add).await;
    let decision = cramped.may.recv().await.unwrap();
    cramped
        .report_in_vain(|_| assert!(decision.send(Decision::Deny).is_ok()))
        .await;
    assert_eq!(
        held.try_recv(),
        Ok(Answer::Refused(Refusal::Denied)),
        "the frame still waits for the decision"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_authentication_reaches_the_frames_of_a_new_session() {
    let mut cramped = Cramped::start().await;
    let mut held = cramped.border.post("n", Some("ask"), call(7, &Get)).await;
    let subject = cramped.who.recv().await.unwrap();
    cramped
        .report_in_vain(|_| assert!(subject.send(Err(Refused)).is_ok()))
        .await;
    assert_eq!(
        held.try_recv(),
        Ok(Answer::Refused(Refusal::Unauthenticated)),
        "the frame still waits for the session to open"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_authentication_ends_the_refresh_it_is_for() {
    let mut cramped = Cramped::start().await;
    let mut refreshed = cramped.border.post_refresh("s", "ask").await;
    let subject = cramped.who.recv().await.unwrap();
    cramped
        .report_in_vain(|_| assert!(subject.send(Ok(alice())).is_ok()))
        .await;
    assert_eq!(
        refreshed.try_recv(),
        Ok(Answer::Taken),
        "the refresh still waits for its answer"
    );
    assert_eq!(
        cramped.border.refresh("s", "any").await,
        Some(Answer::Taken),
        "the refresh that ended refuses the next"
    );
}

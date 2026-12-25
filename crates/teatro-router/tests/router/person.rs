//! Messages that a person has to confirm: the caller waits for that, and
//! nobody is asked twice about one message.

use alloc::rc::Rc;
use core::future::Future;
use core::num::NonZeroU16;
use core::pin::Pin;
use core::pin::pin;
use core::task::Context;
use core::task::Poll;
use core::task::Waker;
use core::time::Duration;

use teatro::Message as _;
use teatro_router::authenticate::Credentials;
use teatro_router::authenticate::Refused;
use teatro_router::authenticate::Subject;
use teatro_router::authorize::Decision;
use teatro_router::authorize::KeyRule;
use teatro_router::border::Reauthenticate;
use teatro_router::border::RouterConfig;
use teatro_router::border::reauthenticate;
use teatro_router::front::Answer;
use teatro_router::front::Refusal;
use teatro_silo::Capacity;
use teatro_silo::Channels;
use teatro_silo::DrainConfig;
use teatro_silo::Drained;
use teatro_silo::HostConfig;
use teatro_silo::SendTask;
use teatro_tokio::TokioChannels;
use tokio::sync::mpsc;
use tokio::sync::oneshot;
use tokio::time::Instant;

use crate::border::refused;
use crate::plugs::Asked;
use crate::plugs::Check;
use crate::plugs::Polkit;
use crate::plugs::Steered;
use crate::plugs::alice;
use crate::reports::Stall;
use crate::reports::slow_down;
use crate::silo::Add;
use crate::silo::Get;
use crate::silo::Hold;
use crate::silo::Plant;
use crate::silo::Started;
use crate::silo::call;
use crate::silo::recv;
use crate::silo::replied;
use crate::silo::start;

type Answered = <TokioChannels as Channels>::Receiver<Answer>;

/// How long the borders here go by one answer of the authenticator.
const EVERY: Duration = Duration::from_secs(20);
const PERMIT: Decision = Decision::Permit(KeyRule::Any);

fn router() -> RouterConfig {
    RouterConfig::builder()
        .reauthenticate_every(Some(EVERY))
        .build()
}

/// The next of `questions`, which fails the test when none comes.
async fn next<T>(questions: &mut mpsc::UnboundedReceiver<T>) -> T {
    // The paused clock would otherwise wait for ever.
    let soon = tokio::time::timeout(Duration::from_hours(1), questions.recv());
    soon.await.unwrap().unwrap()
}

/// Let everything run that can without time passing.
async fn settle() {
    tokio::time::sleep(Duration::from_millis(1)).await;
}

/// A border on a bus: the test says who a peer is, and answers for polkit.
pub(crate) struct Bus {
    pub(crate) border: Started,
    pub(crate) who: mpsc::UnboundedReceiver<Asked>,
    pub(crate) checks: mpsc::UnboundedReceiver<Check>,
}

impl Bus {
    pub(crate) fn start(router: RouterConfig) -> Self {
        let (ask, who) = mpsc::unbounded_channel();
        let (check, checks) = mpsc::unbounded_channel();
        let border = start(router, |boot| {
            (
                teatro_router_fixtures::pin_plug!(boot, HostConfig::default(), Steered(ask)),
                teatro_router_fixtures::pin_plug!(boot, HostConfig::default(), Polkit(check)),
            )
        });
        Self {
            border,
            who,
            checks,
        }
    }

    /// A border with the open session `s` of `peer`, whose `add` is asked
    /// about message by message.
    async fn open(router: RouterConfig, peer: Subject) -> Self {
        let mut bus = Self::start(router);
        let opened = bus.border.post("s", Some("s"), add(7)).await;
        bus.know(Ok(peer)).await;
        bus.answer(None, Decision::AskEach).await;
        bus.answer(Some(7), Decision::Deny).await;
        assert_eq!(recv(opened).await, Some(refused(Refusal::Denied)));
        bus
    }

    /// Say who the next peer that authenticates is.
    pub(crate) async fn know(&mut self, peer: Result<Subject, Refused>) {
        let (_, answer) = next(&mut self.who).await;
        assert!(answer.send(peer).is_ok(), "nobody waits for who it is");
    }

    /// The next question, which must be about `key`, and one that a person
    /// may be asked about only if `interactive`.
    async fn check(&mut self, key: Option<u32>, interactive: bool) -> oneshot::Sender<Decision> {
        let (asked, answer) = next(&mut self.checks).await;
        let key = key.map(|key| crate::silo::encoded(&key));
        assert_eq!(asked.resource.key, key);
        assert_eq!(asked.context.interactive, interactive, "about {key:?}");
        answer
    }

    /// Answer the next question, which must be about `key` and none for a
    /// person.
    async fn answer(&mut self, key: Option<u32>, decision: Decision) {
        let answer = self.check(key, false).await;
        assert!(answer.send(decision).is_ok());
    }

    /// Post an `add` to counter `key` that a person is asked about, and where
    /// the person answers.
    async fn prompt(&mut self, key: u32) -> (Answered, oneshot::Sender<Decision>) {
        let answered = self.border.post_waiting("s", "s", add(key)).await;
        let person = self.check(Some(key), true).await;
        (answered, person)
    }

    /// Check that no question came that the test did not see.
    async fn not_asked(&mut self) {
        settle().await;
        assert!(self.checks.try_recv().is_err(), "polkit was asked");
    }

    async fn reauthenticate(&self) {
        let silo = &self.border.silo;
        let everyone = Reauthenticate::Everyone;
        let told = reauthenticate::<Plant, _>(silo, &silo.router, everyone).await;
        assert_eq!(told, Ok(()));
    }

    async fn refresh(&self, extends: bool) -> Answered {
        let fresh = Credentials::bearer(b"fresh".to_vec());
        self.border.post_refresh_for("s", fresh, extends).await
    }
}

fn add(key: u32) -> teatro_router::front::OutsideFrame {
    call(key, &Add { n: 1 })
}

/// A subject whose credentials are good for longer than any test here.
fn forever() -> Subject {
    Subject {
        renew_after: None,
        ..alice()
    }
}

/// What ends the wait of a message for a person.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Cut {
    /// Another frame finds the session stale.
    Renewal,
    /// The operator has the session authenticate again.
    Operator,
    /// A refresh that extends the session, or one that does not.
    Refresh {
        extends: bool,
    },
    Closed,
    /// A frame finds the credentials expired.
    Expired,
    /// A frame of another session does.
    Swept,
}

const CUTS: [Cut; 7] = [
    Cut::Renewal,
    Cut::Operator,
    Cut::Refresh { extends: true },
    Cut::Refresh { extends: false },
    Cut::Closed,
    Cut::Expired,
    Cut::Swept,
];

impl Bus {
    /// Have `cut` happen to the session `s`.
    async fn cut(&mut self, cut: Cut) {
        match cut {
            Cut::Renewal => {
                tokio::time::advance(EVERY).await;
                drop(self.border.post("s", Some("s"), call(7, &Get)).await);
                self.know(Ok(forever())).await;
                self.answer(None, PERMIT).await;
            }
            Cut::Operator => self.reauthenticate().await,
            Cut::Refresh { extends } => {
                let refreshed = self.refresh(extends).await;
                self.know(Ok(forever())).await;
                assert_eq!(recv(refreshed).await, Some(Answer::Taken));
            }
            Cut::Closed => self.border.close("s").await,
            Cut::Expired => {
                tokio::time::advance(Duration::from_secs(10)).await;
                let late = self.border.submit("s", None, add(7)).await;
                assert_eq!(late, Some(refused(Refusal::Closed)));
            }
            Cut::Swept => {
                tokio::time::advance(Duration::from_secs(10)).await;
                // Of the same shard, as there is only one.
                let other = self.border.submit("other", None, add(7)).await;
                assert_eq!(other, Some(refused(Refusal::Closed)));
            }
        }
    }
}

#[tokio::test(start_paused = true)]
async fn one_message_prompts_once() {
    for cut in CUTS {
        let shards = RouterConfig {
            session_shards: NonZeroU16::MIN,
            session_idle: Duration::from_secs(1),
            ..router()
        };
        let peer = match cut {
            Cut::Expired | Cut::Swept => Subject {
                renew_after: Some(Duration::from_secs(10)),
                ..alice()
            },
            Cut::Renewal | Cut::Operator | Cut::Refresh { .. } | Cut::Closed => forever(),
        };
        let mut bus = Bus::open(shards, peer).await;
        let (answered, person) = bus.prompt(8).await;
        bus.cut(cut).await;
        assert_eq!(
            recv(answered).await,
            Some(refused(Refusal::Challenged)),
            "{cut:?}"
        );
        assert!(person.send(PERMIT).is_ok());
        bus.not_asked().await;
        let ran = bus.border.seen();
        assert!(!ran.contains(&(8, Add::NAME)), "{cut:?}");
    }
}

/// The question is a task of its own, which may first run after the shard gave
/// its message up.
#[tokio::test(start_paused = true)]
async fn nobody_is_asked_about_a_message_given_up_before_the_question_left() {
    let mut bus = Bus::start(router());
    let answered = bus.border.post_waiting("s", "s", add(8)).await;
    bus.know(Ok(forever())).await;
    let kind = bus.check(None, false).await;
    bus.border.delay_tasks();
    assert!(kind.send(Decision::AskEach).is_ok());
    settle().await;
    bus.border.close("s").await;
    assert_eq!(recv(answered).await, Some(refused(Refusal::Challenged)));
    assert_eq!(bus.border.run_tasks(), 1, "no question was about to leave");
    bus.not_asked().await;
}

/// A person who confirmed a message is not told that there is no room for it.
#[tokio::test(start_paused = true)]
async fn all_messages_that_people_confirm_are_served() {
    let config = RouterConfig {
        pending_per_session: Capacity::from_const(1),
        ..router()
    };
    let mut bus = Bus::open(config, forever()).await;
    let mut confirmed = Vec::new();
    for key in [8, 9] {
        let answered = bus.border.post_waiting("s", "s", call(key, &Hold)).await;
        if key == 8 {
            bus.answer(None, Decision::AskEach).await;
        }
        confirmed.push((answered, bus.check(Some(key), true).await));
    }
    let mut answers = Vec::new();
    for (answered, person) in confirmed {
        assert!(person.send(PERMIT).is_ok());
        settle().await;
        answers.push(answered);
    }
    for answered in &mut answers {
        assert_eq!(TokioChannels::try_recv(answered), None);
    }
    for answered in answers {
        // Each counts all the same, for what comes after it.
        let full = bus.border.post_waiting("s", "s", call(10, &Hold)).await;
        assert_eq!(recv(full).await, Some(refused(Refusal::Busy)));
        assert!(bus.border.gate.send(5).is_ok());
        assert_eq!(recv(answered).await, Some(replied(&5_u32)));
        settle().await;
    }
    bus.not_asked().await;
}

#[tokio::test(start_paused = true)]
async fn nobody_is_asked_for_a_caller_that_does_not_wait() {
    let mut bus = Bus::open(router(), forever()).await;
    let answered = bus.border.post("s", Some("s"), add(8)).await;
    let _dropped = bus.check(Some(8), false).await;
    bus.reauthenticate().await;
    bus.know(Ok(forever())).await;
    // It is asked about again, still without a person.
    bus.answer(None, Decision::AskEach).await;
    bus.answer(Some(8), PERMIT).await;
    assert_eq!(recv(answered).await, Some(replied(&1_u32)));
    bus.not_asked().await;
}

/// The first question about a message type stands for many messages, so no
/// person is asked at it, whoever waits.
#[tokio::test(start_paused = true)]
async fn a_person_is_asked_only_about_one_message() {
    let mut bus = Bus::start(router());
    let first = bus.border.post_waiting("s", "s", add(7)).await;
    let second = bus.border.post("s", Some("s"), add(8)).await;
    bus.know(Ok(forever())).await;
    bus.answer(None, Decision::AskEach).await;
    let mut asked = Vec::new();
    for _ in 0..2 {
        let (question, answer) = next(&mut bus.checks).await;
        asked.push((question.resource.key, question.context.interactive));
        assert!(answer.send(PERMIT).is_ok());
    }
    asked.sort();
    let key = |key: u32| Some(crate::silo::encoded(&key));
    assert_eq!(asked, [(key(7), true), (key(8), false)]);
    assert_eq!(recv(first).await, Some(replied(&1_u32)));
    assert_eq!(recv(second).await, Some(replied(&1_u32)));
}

#[tokio::test(start_paused = true)]
async fn a_person_has_longer_than_a_plug() {
    let config = RouterConfig {
        person_timeout: Duration::from_secs(12),
        reauthenticate_every: None,
        ..router()
    };
    let mut bus = Bus::open(config, forever()).await;
    let (confirmed, person) = bus.prompt(8).await;
    tokio::time::advance(Duration::from_secs(11)).await;
    assert!(person.send(PERMIT).is_ok());
    assert_eq!(recv(confirmed).await, Some(replied(&1_u32)));

    let (declined, person) = bus.prompt(8).await;
    assert!(person.send(Decision::Deny).is_ok());
    assert_eq!(recv(declined).await, Some(refused(Refusal::Denied)));

    let posted = Instant::now();
    let (ignored, _nobody) = bus.prompt(8).await;
    assert_eq!(recv(ignored).await, Some(refused(Refusal::Denied)));
    assert_eq!(posted.elapsed().as_secs(), 12);

    // Without a person, the limit is that of any plug.
    let posted = Instant::now();
    let alone = bus.border.post("s", Some("s"), add(8)).await;
    let _nobody = bus.check(Some(8), false).await;
    assert_eq!(recv(alone).await, Some(refused(Refusal::Denied)));
    assert_eq!(posted.elapsed(), config.plug_timeout);
}

#[tokio::test(start_paused = true)]
async fn a_refused_refresh_leaves_the_person_time() {
    let mut bus = Bus::open(router(), forever()).await;
    let (confirmed, person) = bus.prompt(8).await;
    let refreshed = bus.refresh(true).await;
    bus.know(Err(Refused)).await;
    let refusal = refused(Refusal::Unauthenticated);
    assert_eq!(recv(refreshed).await, Some(refusal));
    assert!(person.send(PERMIT).is_ok());
    assert_eq!(recv(confirmed).await, Some(replied(&1_u32)));
    bus.not_asked().await;
}

/// The renewal starts once the refresh was refused, not when the frame that
/// finds the session stale comes.
#[tokio::test(start_paused = true)]
async fn a_renewal_after_a_refused_refresh_gives_the_message_up() {
    let mut bus = Bus::open(router(), forever()).await;
    tokio::time::advance(EVERY.saturating_sub(Duration::from_secs(1))).await;
    let (given_up, _person) = bus.prompt(8).await;
    let refreshed = bus.refresh(true).await;
    let (_, refresh) = next(&mut bus.who).await;
    tokio::time::advance(Duration::from_secs(1)).await;
    let held = bus.border.post("s", Some("s"), add(9)).await;
    settle().await;
    assert!(refresh.send(Err(Refused)).is_ok());
    assert_eq!(
        recv(refreshed).await,
        Some(refused(Refusal::Unauthenticated))
    );
    assert_eq!(recv(given_up).await, Some(refused(Refusal::Challenged)));
    bus.know(Ok(forever())).await;
    bus.answer(None, PERMIT).await;
    assert_eq!(recv(held).await, Some(replied(&1_u32)));
    bus.not_asked().await;
}

#[tokio::test(start_paused = true)]
async fn a_person_is_not_asked_when_there_is_no_room_for_the_message() {
    let config = RouterConfig {
        pending_per_session: Capacity::from_const(1),
        ..router()
    };
    let mut bus = Bus::open(config, forever()).await;
    let admitted = bus.border.post("s", Some("s"), call(7, &Hold)).await;
    bus.answer(None, PERMIT).await;
    assert_eq!(next(&mut bus.border.seen).await, (7, Hold::NAME));
    let full = bus.border.post_waiting("s", "s", add(8)).await;
    assert_eq!(recv(full).await, Some(refused(Refusal::Busy)));
    bus.not_asked().await;
    assert!(bus.border.gate.send(5).is_ok());
    assert_eq!(recv(admitted).await, Some(replied(&5_u32)));
    let (confirmed, person) = bus.prompt(8).await;
    assert!(person.send(PERMIT).is_ok());
    assert_eq!(recv(confirmed).await, Some(replied(&1_u32)));
}

/// Messages that wait for a person count among those that wait for a decision
/// about them alone.
#[tokio::test(start_paused = true)]
async fn messages_that_wait_for_a_person_are_bounded() {
    let config = RouterConfig {
        decision_backlog: Capacity::from_const(1),
        ..router()
    };
    let mut bus = Bus::open(config, forever()).await;
    let (confirmed, person) = bus.prompt(8).await;
    let full = bus.border.post_waiting("s", "s", add(9)).await;
    assert_eq!(recv(full).await, Some(refused(Refusal::Busy)));
    bus.not_asked().await;
    assert!(person.send(PERMIT).is_ok());
    assert_eq!(recv(confirmed).await, Some(replied(&1_u32)));
}

type Draining<'a> = Pin<&'a mut dyn Future<Output = Drained>>;

/// Run `drain` for `time`, and check that it still waits.
async fn waits(drain: &mut Draining<'_>, time: Duration) {
    assert!(
        tokio::time::timeout(time, drain).await.is_err(),
        "the drain ended before every peer was answered"
    );
}

#[tokio::test(start_paused = true)]
async fn a_message_confirmed_early_in_a_drain_is_served() {
    let mut bus = Bus::open(router(), forever()).await;
    let (confirmed, person) = bus.prompt(8).await;
    let drain = pin!(bus.border.running.drain(DrainConfig::default()));
    let mut drain: Draining<'_> = drain;
    waits(&mut drain, Duration::from_secs(4)).await;
    assert!(person.send(PERMIT).is_ok());
    assert!(drain.await.is_clean());
    assert_eq!(recv(confirmed).await, Some(replied(&1_u32)));
}

#[tokio::test(start_paused = true)]
async fn a_drain_does_not_wait_for_a_slow_person() {
    let mut bus = Bus::open(router(), forever()).await;
    let (given_up, person) = bus.prompt(8).await;
    let began = Instant::now();
    let running = Rc::clone(&bus.border.running);
    let drain = pin!(running.drain(DrainConfig::default()));
    let mut drain: Draining<'_> = drain;
    let limit = router().plug_timeout;
    waits(&mut drain, limit.saturating_sub(Duration::from_millis(1))).await;
    waits(&mut drain, Duration::from_millis(2)).await;
    let answer = tokio::time::timeout(Duration::from_millis(1), recv(given_up)).await;
    assert_eq!(answer, Ok(Some(refused(Refusal::Challenged))));
    // The plug ends its prompt, for which the drain waits too.
    drop(person);
    assert!(drain.await.is_clean());
    assert!(began.elapsed() < limit + Duration::from_millis(10));
    bus.not_asked().await;
}

/// The limit is that of the first drain, even when nobody awaits that one any
/// more.
#[tokio::test(start_paused = true)]
async fn another_drain_gives_the_person_no_more_time() {
    for given_up in [false, true] {
        let mut bus = Bus::open(router(), forever()).await;
        let (answered, person) = bus.prompt(8).await;
        let began = Instant::now();
        let limit = router().plug_timeout;
        let mut first = Some(Box::pin(bus.border.running.drain(DrainConfig::default())));
        if let Some(first) = first.as_mut() {
            let mut first: Draining<'_> = first.as_mut();
            waits(&mut first, limit.saturating_sub(Duration::from_secs(1))).await;
        }
        if given_up {
            first = None;
            tokio::time::advance(Duration::from_secs(1)).await;
        }
        let second = pin!(bus.border.running.drain(DrainConfig::default()));
        let answer = recv(answered);
        let both = async {
            match first {
                Some(first) => drop(tokio::join!(first, second)),
                None => drop(second.await),
            }
        };
        let answered = async {
            let answer = answer.await;
            let after = began.elapsed();
            drop(person);
            (answer, after)
        };
        let ((), (answer, after)) = tokio::join!(both, answered);
        assert_eq!(answer, Some(refused(Refusal::Challenged)));
        assert_eq!(after.as_secs(), limit.as_secs(), "given up: {given_up}");
    }
}

#[tokio::test(start_paused = true)]
async fn nobody_is_asked_once_the_border_drains() {
    let mut bus = Bus::start(router());
    let waiting = bus.border.post_waiting("s", "s", add(8)).await;
    let other = bus.border.post("s", Some("s"), add(9)).await;
    bus.know(Ok(forever())).await;
    let kind = bus.check(None, false).await;
    let drain = pin!(bus.border.running.drain(DrainConfig::default()));
    let mut drain: Draining<'_> = drain;
    waits(&mut drain, Duration::from_millis(1)).await;
    assert!(kind.send(Decision::AskEach).is_ok());
    waits(&mut drain, Duration::from_millis(1)).await;
    assert_eq!(recv(waiting).await, Some(refused(Refusal::Challenged)));
    let (question, answer) = next(&mut bus.checks).await;
    assert_eq!(question.resource.key, Some(crate::silo::encoded(&9_u32)));
    assert!(answer.send(PERMIT).is_ok());
    assert!(drain.await.is_clean());
    assert_eq!(recv(other).await, Some(replied(&1_u32)));
}

/// Two sessions, each with a message that a person is asked about and a
/// refresh. The plug accepted both refreshes, but the tasks that asked it read
/// that only while the shard is in the middle of a turn: the first one that
/// refuses one of the messages.
struct Late {
    bus: Bus,
    refreshed: Vec<Answered>,
    /// Told once the tasks ended, in that turn.
    reported: std::sync::mpsc::Receiver<()>,
    _prompted: Vec<(Answered, oneshot::Sender<Decision>)>,
}

impl Late {
    /// How long the credentials that open the sessions are good for.
    const GOOD: Duration = Duration::from_secs(10);

    async fn start() -> Self {
        let mut bus = Bus::start(RouterConfig {
            session_shards: NonZeroU16::MIN,
            ..router()
        });
        let mut prompted = Vec::new();
        for (session, key) in [("s", 8), ("t", 9)] {
            let answered = bus.border.post_waiting(session, session, add(key)).await;
            let peer = Subject {
                renew_after: Some(Self::GOOD),
                ..alice()
            };
            bus.know(Ok(peer)).await;
            bus.answer(None, Decision::AskEach).await;
            prompted.push((answered, bus.check(Some(key), true).await));
        }
        bus.border.delay_tasks();
        let mut refreshed = Vec::new();
        for session in ["s", "t"] {
            let fresh = Credentials::bearer(b"fresh".to_vec());
            refreshed.push(bus.border.post_refresh_for(session, fresh, true).await);
        }
        settle().await;
        let mut asking = bus.border.take_late();
        assert_eq!(asking.len(), 2, "not one question for each refresh");
        for task in &mut asking {
            assert!(poll(task).is_pending());
        }
        for _ in &asking {
            bus.know(Ok(forever())).await;
        }
        settle().await;

        let (report, reported) = std::sync::mpsc::channel();
        let (stall, stalled) = std::sync::mpsc::channel::<Stall>();
        for (answered, _) in &mut prompted {
            let mut stalls = slow_down(answered);
            let stall = stall.clone();
            std::thread::spawn(move || stalls.blocking_recv().map(|held| stall.send(held)));
        }
        std::thread::spawn(move || {
            let _held = stalled.recv();
            let ended = asking.iter_mut().all(|task| poll(task).is_ready());
            assert!(ended, "a task did not report");
            let _test_gone = report.send(());
            // Later turns are not held up.
            drop(stalled);
        });
        Self {
            bus,
            refreshed,
            reported,
            _prompted: prompted,
        }
    }

    /// Check that the late answers came in the middle of a turn, and that
    /// those to a question given up had no effect.
    async fn reported(&mut self) {
        settle().await;
        assert!(self.reported.try_recv().is_ok(), "no turn was held up");
        self.bus.not_asked().await;
    }
}

fn poll(task: &mut SendTask) -> Poll<()> {
    task.as_mut().poll(&mut Context::from_waker(Waker::noop()))
}

/// One turn ends the session, whose credentials expired, and opens it again.
#[tokio::test(start_paused = true)]
async fn an_answer_reported_while_the_session_ends_does_not_open_the_next_one() {
    let mut late = Late::start().await;
    tokio::time::advance(Late::GOOD).await;
    let again = late.bus.border.post("s", Some("bob"), call(7, &Get)).await;
    late.reported().await;
    late.bus.know(Err(Refused)).await;
    assert_eq!(recv(again).await, Some(refused(Refusal::Unauthenticated)));
}

/// One turn has both sessions ask again. In which order is open, but the
/// second still waits for its first question while the shard is held up.
#[tokio::test(start_paused = true)]
async fn an_answer_reported_while_the_session_asks_again_does_not_count() {
    let mut late = Late::start().await;
    late.bus.reauthenticate().await;
    late.reported().await;
    for _ in 0..2 {
        late.bus.know(Err(Refused)).await;
    }
    for refreshed in late.refreshed {
        assert_eq!(
            recv(refreshed).await,
            Some(refused(Refusal::Unauthenticated))
        );
    }
}

//! Sessions that authenticate again while the border runs, so that a peer
//! that was cut off, or may do less, is so from then on.

use core::pin::pin;
use core::time::Duration;

use teatro::Message as _;
use teatro_router::authenticate::Credentials;
use teatro_router::authenticate::Identity;
use teatro_router::authenticate::Refused;
use teatro_router::authenticate::Subject;
use teatro_router::authorize::Decision;
use teatro_router::authorize::Grant;
use teatro_router::authorize::GrantsFromSubject;
use teatro_router::authorize::KeyRule;
use teatro_router::border::Reauthenticate;
use teatro_router::border::RouterConfig;
use teatro_router::border::reauthenticate;
use teatro_router::front::Answer;
use teatro_router::front::Refusal;
use teatro_silo::Capacity;
use teatro_silo::Channels;
use teatro_silo::DrainConfig;
use teatro_silo::HostConfig;
use teatro_tokio::TokioChannels;
use tokio::sync::mpsc;
use tokio::sync::oneshot;

use crate::border::refused;
use crate::border::steered;
use crate::border::tasks;
use crate::border::until_tasks;
use crate::plugs::Asked;
use crate::plugs::PerKey;
use crate::plugs::Permitting;
use crate::plugs::Steered;
use crate::plugs::alice;
use crate::plugs::subject;
use crate::silo::Add;
use crate::silo::CounterApi;
use crate::silo::Get;
use crate::silo::Hold;
use crate::silo::Plant;
use crate::silo::Started;
use crate::silo::call;
use crate::silo::recv;
use crate::silo::replied;
use crate::silo::start;

type Answered = <TokioChannels as Channels>::Receiver<Answer>;

/// How long the borders here go by one answer of the plug.
const EVERY: Duration = Duration::from_secs(20);

fn router() -> RouterConfig {
    RouterConfig::builder()
        .reauthenticate_every(Some(EVERY))
        .build()
}

/// Alice, who may only read counters now.
fn narrower() -> Subject {
    let reads = vec![Grant::call::<CounterApi, Get>(KeyRule::Any)];
    subject("alice", 7, reads, None)
}

fn bob() -> Subject {
    Subject {
        identity: Identity(b"bob".to_vec()),
        ..alice()
    }
}

fn get() -> teatro_router::front::OutsideFrame {
    call(7, &Get)
}

fn add() -> teatro_router::front::OutsideFrame {
    call(7, &Add { n: 1 })
}

/// A border whose plug the test answers for.
struct Peers {
    border: Started,
    questions: mpsc::UnboundedReceiver<Asked>,
}

impl Peers {
    fn start(router: RouterConfig) -> Self {
        let (border, questions) = steered(router);
        Self { border, questions }
    }

    /// Answer the next question, which must be about `token`.
    async fn answer(&mut self, token: &str, answer: Result<Subject, Refused>) {
        let answering = self.asked(token).await;
        assert!(answering.send(answer).is_ok(), "nobody waits for {token}");
    }

    /// Where the answer to the next question goes, which must be about
    /// `token`.
    async fn asked(&mut self, token: &str) -> oneshot::Sender<Result<Subject, Refused>> {
        let (about, answer) = self.question().await;
        assert_eq!(about, token.as_bytes());
        answer
    }

    /// The next question.
    async fn question(&mut self) -> Asked {
        // The paused clock would otherwise wait for ever.
        let soon = tokio::time::timeout(Duration::from_hours(1), self.questions.recv());
        soon.await.unwrap().unwrap()
    }

    /// Check that the plug was not asked again.
    fn not_asked(&mut self) {
        assert!(self.questions.try_recv().is_err(), "the plug was asked");
    }

    /// Open `session` as `who`, which counts as one `get`.
    async fn open(&mut self, session: &str, who: Subject) {
        let opened = self.border.post(session, Some(session), get()).await;
        self.answer(session, Ok(who)).await;
        assert!(matches!(recv(opened).await, Some(Answer::Replied(_))));
        self.border.seen();
    }

    /// Post `frame` for `session` with its token.
    async fn post(&self, session: &str, frame: teatro_router::front::OutsideFrame) -> Answered {
        self.border.post(session, Some(session), frame).await
    }

    /// Refresh `session` with `token`.
    async fn refresh(&self, session: &str, token: &str, extends: bool) -> Answered {
        let credentials = Credentials::bearer(token.as_bytes().to_vec());
        let refreshing = self.border.post_refresh_for(session, credentials, extends);
        refreshing.await
    }

    /// Tell the shards about `who`, as the operator's code does.
    async fn tell(&self, who: Reauthenticate) {
        let silo = &self.border.silo;
        assert_eq!(
            reauthenticate::<Plant, _>(silo, &silo.router, who).await,
            Ok(())
        );
    }

    /// Have alice's sessions go stale, as `by` says.
    async fn go_stale(&self, by: By) {
        match by {
            By::Word => self.tell(Reauthenticate::Peer(alice().identity)).await,
            By::Time => tokio::time::advance(EVERY).await,
        }
    }
}

/// Why a session has to authenticate again.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum By {
    /// The operator's code told the shards.
    Word,
    /// Nobody did, but time passed.
    Time,
}

const BOTH: [By; 2] = [By::Word, By::Time];

#[tokio::test(start_paused = true)]
async fn a_revoked_peer_is_cut_off_mid_session() {
    for by in BOTH {
        let mut peers = Peers::start(router());
        peers.open("a", alice()).await;
        let admitted = peers.post("a", call(7, &Hold)).await;
        assert_eq!(peers.border.seen.recv().await, Some((7, Hold::NAME)));
        peers.go_stale(by).await;
        for _ in 0..2 {
            let cut_off = peers.post("a", get()).await;
            peers.answer("a", Err(Refused)).await;
            assert_eq!(
                recv(cut_off).await,
                Some(refused(Refusal::Unauthenticated)),
                "{by:?}"
            );
        }
        assert_eq!(
            peers.border.submit("a", None, get()).await,
            Some(refused(Refusal::Closed)),
            "the session is still open, by {by:?}"
        );
        assert!(peers.border.gate.send(5).is_ok());
        assert_eq!(
            recv(admitted).await,
            Some(replied(&5_u32)),
            "what the session had admitted lost its answer, by {by:?}"
        );
        assert_eq!(peers.border.seen(), []);
    }
}

#[tokio::test(start_paused = true)]
async fn narrower_grants_hold_from_the_next_frame_on() {
    for by in BOTH {
        let mut peers = Peers::start(router());
        peers.open("a", alice()).await;
        let before = peers.post("a", add()).await;
        assert_eq!(recv(before).await, Some(replied(&1_u32)));
        peers.go_stale(by).await;
        let after = peers.post("a", add()).await;
        peers.answer("a", Ok(narrower())).await;
        assert_eq!(recv(after).await, Some(refused(Refusal::Denied)), "{by:?}");
        assert_eq!(
            peers.border.submit("a", None, get()).await,
            Some(replied(&1_u32)),
            "{by:?}"
        );
        peers.not_asked();
        assert_eq!(peers.border.seen(), [(7, Add::NAME), (7, Get::NAME)]);
    }
}

#[tokio::test(start_paused = true)]
async fn a_session_goes_by_its_answer_until_the_period_passed() {
    let mut peers = Peers::start(router());
    peers.open("a", alice()).await;
    tokio::time::advance(EVERY.saturating_sub(Duration::from_millis(1))).await;
    assert_eq!(
        peers.border.submit("a", None, get()).await,
        Some(replied(&0_u32))
    );
    let mut never = Peers::start(RouterConfig {
        reauthenticate_every: None,
        ..router()
    });
    let forever = Subject {
        renew_after: None,
        ..alice()
    };
    never.open("a", forever).await;
    for _ in 0..30 {
        tokio::time::advance(Duration::from_mins(4)).await;
        assert_eq!(
            never.border.submit("a", None, get()).await,
            Some(replied(&0_u32))
        );
    }
}

/// The period counts from the question: what the plug read then may have
/// changed right after.
#[tokio::test(start_paused = true)]
async fn the_period_counts_from_the_question() {
    let mut peers = Peers::start(router());
    let slow = Duration::from_secs(3);
    let opened = peers.post("a", get()).await;
    let answer = peers.asked("a").await;
    tokio::time::advance(slow).await;
    assert!(answer.send(Ok(alice())).is_ok());
    assert_eq!(recv(opened).await, Some(replied(&0_u32)));
    tokio::time::advance(EVERY.saturating_sub(slow)).await;
    let renewed = peers.post("a", get()).await;
    peers.answer("a", Ok(alice())).await;
    assert_eq!(recv(renewed).await, Some(replied(&0_u32)));
}

#[tokio::test(start_paused = true)]
async fn a_plug_that_does_not_answer_closes_the_session() {
    for by in BOTH {
        let mut peers = Peers::start(router());
        peers.open("a", alice()).await;
        peers.go_stale(by).await;
        let held = peers.post("a", get()).await;
        let _unanswered = peers.asked("a").await;
        assert_eq!(
            recv(held).await,
            Some(refused(Refusal::Unauthenticated)),
            "{by:?}"
        );
        assert_eq!(
            peers.border.submit("a", None, get()).await,
            Some(refused(Refusal::Closed)),
            "{by:?}"
        );
        assert_eq!(peers.border.seen(), []);
    }
}

#[tokio::test(start_paused = true)]
async fn a_session_does_not_become_another_peers() {
    let mut peers = Peers::start(router());
    peers.open("a", alice()).await;
    peers.go_stale(By::Word).await;
    let held = peers.post("a", get()).await;
    peers.answer("a", Ok(bob())).await;
    assert_eq!(recv(held).await, Some(refused(Refusal::Unauthenticated)));
    assert_eq!(peers.border.seen(), []);
}

#[tokio::test(start_paused = true)]
async fn the_sessions_of_other_peers_are_left_alone() {
    let mut peers = Peers::start(router());
    peers.open("a", alice()).await;
    peers.open("b", bob()).await;
    peers.tell(Reauthenticate::Peer(alice().identity)).await;
    assert_eq!(
        peers.border.submit("b", None, get()).await,
        Some(replied(&0_u32))
    );
    peers.not_asked();
    assert_eq!(
        peers.border.submit("a", None, get()).await,
        Some(refused(Refusal::Closed)),
        "a frame without credentials got past a stale session"
    );
}

#[tokio::test(start_paused = true)]
async fn everyone_is_told_on_every_shard() {
    let mut peers = Peers::start(router());
    let sessions: Vec<String> = (0..32).map(|n| n.to_string()).collect();
    for session in &sessions {
        peers.open(session, alice()).await;
    }
    peers.tell(Reauthenticate::Everyone).await;
    for session in &sessions {
        assert_eq!(
            peers.border.submit(session, None, get()).await,
            Some(refused(Refusal::Closed)),
            "nobody told the session {session}"
        );
    }
}

#[tokio::test(start_paused = true)]
async fn a_burst_at_a_stale_session_is_held_and_served() {
    for by in BOTH {
        let backlog = Capacity::from_const(3);
        let mut peers = Peers::start(RouterConfig {
            admission_backlog: backlog,
            ..router()
        });
        peers.open("a", alice()).await;
        peers.go_stale(by).await;
        let mut held = Vec::new();
        for _ in 0..3 {
            held.push(peers.post("a", add()).await);
        }
        let beyond = peers.post("a", add()).await;
        assert_eq!(recv(beyond).await, Some(refused(Refusal::Busy)), "{by:?}");
        peers.answer("a", Ok(alice())).await;
        for held in held {
            assert!(matches!(recv(held).await, Some(Answer::Replied(_))));
        }
        peers.not_asked();
        assert_eq!(peers.border.seen(), [(7, Add::NAME); 3], "{by:?}");
    }
}

#[tokio::test(start_paused = true)]
async fn a_drain_waits_for_a_session_that_authenticates_again() {
    for accepted in [true, false] {
        let mut peers = Peers::start(router());
        peers.open("a", alice()).await;
        peers.go_stale(By::Word).await;
        let mut held = peers.post("a", get()).await;
        let answer = peers.asked("a").await;
        let mut drain = pin!(peers.border.running.drain(DrainConfig::default()));
        let idle = Duration::from_millis(1);
        assert!(
            tokio::time::timeout(idle, &mut drain).await.is_err(),
            "the drain ended before the peer was answered"
        );
        let (answer_with, expected) = if accepted {
            (Ok(alice()), replied(&0_u32))
        } else {
            (Err(Refused), refused(Refusal::Unauthenticated))
        };
        assert!(answer.send(answer_with).is_ok());
        assert!(drain.await.is_clean());
        assert_eq!(held.try_recv(), Ok(expected), "the drain did not wait");
    }
}

/// The plug may have answered from what the operator just replaced, so an
/// answer to a question from before counts for nothing.
#[tokio::test(start_paused = true)]
async fn an_answer_to_an_older_question_admits_nothing() {
    for opened_before in [false, true] {
        let mut peers = Peers::start(router());
        if opened_before {
            peers.open("a", alice()).await;
            peers.go_stale(By::Word).await;
        }
        let held = peers.post("a", get()).await;
        let outdated = peers.asked("a").await;
        peers.tell(Reauthenticate::Everyone).await;
        assert!(outdated.send(Ok(alice())).is_ok());
        peers.answer("a", Err(Refused)).await;
        assert_eq!(recv(held).await, Some(refused(Refusal::Unauthenticated)));
        assert_eq!(peers.border.seen(), [], "opened before: {opened_before}");
    }
}

#[tokio::test(start_paused = true)]
async fn a_refresh_under_way_is_asked_about_again() {
    let mut peers = Peers::start(router());
    peers.open("a", alice()).await;
    let refresh = peers.refresh("a", "fresh", true).await;
    let outdated = peers.asked("fresh").await;
    peers.go_stale(By::Word).await;
    let held = peers.post("a", add()).await;
    assert!(outdated.send(Ok(alice())).is_ok());
    peers.answer("fresh", Ok(narrower())).await;
    assert_eq!(recv(refresh).await, Some(Answer::Taken));
    assert_eq!(recv(held).await, Some(refused(Refusal::Denied)));
    assert_eq!(
        peers.border.submit("a", None, get()).await,
        Some(replied(&0_u32)),
        "a refresh from after the word did not count"
    );
    peers.not_asked();
    assert_eq!(peers.border.seen(), [(7, Get::NAME)]);
}

/// The frame that came meanwhile brought credentials of its own.
#[tokio::test(start_paused = true)]
async fn a_refresh_that_is_refused_leaves_the_stale_session_to_its_next_frame() {
    for by in BOTH {
        let mut peers = Peers::start(router());
        peers.open("a", alice()).await;
        if by == By::Time {
            peers.go_stale(by).await;
        }
        let refresh = peers.refresh("a", "bad", true).await;
        let mut bad = peers.asked("bad").await;
        if by == By::Word {
            peers.go_stale(by).await;
            bad = peers.asked("bad").await;
        }
        let held = peers.post("a", get()).await;
        assert!(bad.send(Err(Refused)).is_ok());
        peers.answer("a", Ok(alice())).await;
        assert_eq!(
            recv(refresh).await,
            Some(refused(Refusal::Unauthenticated)),
            "{by:?}"
        );
        assert_eq!(recv(held).await, Some(replied(&0_u32)), "{by:?}");
    }
}

#[tokio::test(start_paused = true)]
async fn a_refresh_is_busy_beside_a_session_authenticating_again() {
    let mut peers = Peers::start(router());
    peers.open("a", alice()).await;
    peers.go_stale(By::Word).await;
    let held = peers.post("a", get()).await;
    let answer = peers.asked("a").await;
    let refresh = peers.refresh("a", "fresh", true).await;
    assert_eq!(recv(refresh).await, Some(refused(Refusal::Busy)));
    assert!(answer.send(Ok(alice())).is_ok());
    assert_eq!(recv(held).await, Some(replied(&0_u32)));
}

/// A border whose authenticator and whose decisions about `add` the test
/// answers for.
fn deciding() -> (Peers, mpsc::UnboundedReceiver<oneshot::Sender<Decision>>) {
    let (asked, questions) = mpsc::unbounded_channel();
    let (decide, decisions) = mpsc::unbounded_channel();
    // Longer than a session goes by one answer, so that a decision can still
    // be open then.
    let config = RouterConfig {
        plug_timeout: EVERY * 2,
        ..router()
    };
    let border = start(config, |boot| {
        (
            teatro_router_fixtures::pin_plug!(boot, HostConfig::default(), Steered(asked)),
            teatro_router_fixtures::pin_plug!(boot, HostConfig::default(), Permitting(decide)),
        )
    });
    (Peers { border, questions }, decisions)
}

fn permit() -> Decision {
    Decision::Permit(KeyRule::Any)
}

/// No frame has to come after it: the one that waits brought credentials.
#[tokio::test(start_paused = true)]
async fn a_frame_waiting_for_a_decision_authenticates_again() {
    let (mut peers, mut decisions) = deciding();
    peers.open("a", alice()).await;
    let held = peers.post("a", add()).await;
    let outdated = decisions.recv().await.unwrap();
    peers.go_stale(By::Word).await;
    assert!(outdated.send(permit()).is_ok());
    peers.answer("a", Ok(alice())).await;
    let anew = decisions.recv().await.unwrap();
    assert!(anew.send(Decision::Deny).is_ok());
    assert_eq!(recv(held).await, Some(refused(Refusal::Denied)));

    let bare = peers.border.post("a", None, get()).await;
    assert_eq!(recv(bare).await, Some(replied(&0_u32)));
    assert_eq!(peers.border.seen(), [(7, Get::NAME)]);
}

/// Nothing can authenticate it, and it must not wait for a frame that may
/// never come.
#[tokio::test(start_paused = true)]
async fn a_frame_waiting_for_a_decision_without_credentials_is_refused() {
    let (mut peers, mut decisions) = deciding();
    peers.open("a", alice()).await;
    let held = peers.border.post("a", None, add()).await;
    let _outdated = decisions.recv().await.unwrap();
    peers.go_stale(By::Word).await;
    assert_eq!(recv(held).await, Some(refused(Refusal::Closed)));
    peers.not_asked();
}

#[tokio::test(start_paused = true)]
async fn a_retired_session_does_not_come_back() {
    for by in BOTH {
        let mut peers = Peers::start(router());
        peers.open("a", alice()).await;
        let refresh = peers.refresh("a", "narrow", false).await;
        peers.answer("narrow", Ok(narrower())).await;
        assert_eq!(recv(refresh).await, Some(Answer::Taken));
        let narrowed = peers.post("a", add()).await;
        assert_eq!(recv(narrowed).await, Some(refused(Refusal::Denied)));
        peers.go_stale(by).await;
        for _ in 0..2 {
            let old = peers.post("a", add()).await;
            assert_eq!(recv(old).await, Some(refused(Refusal::Closed)), "{by:?}");
        }
        let refresh = peers.refresh("a", "narrow", false).await;
        assert_eq!(recv(refresh).await, Some(refused(Refusal::Closed)));
        peers.not_asked();
        assert_eq!(peers.border.seen(), [], "{by:?}");
    }
}

/// What an authoriser is asked next.
async fn next_decision(
    decisions: &mut mpsc::UnboundedReceiver<oneshot::Sender<Decision>>,
) -> oneshot::Sender<Decision> {
    // The paused clock would otherwise wait for ever.
    let soon = tokio::time::timeout(Duration::from_hours(1), decisions.recv());
    soon.await.unwrap().unwrap()
}

/// A frame from before the refresh still waits for its decision as the session
/// goes stale. The refresh moved the peer to device 8, or its first
/// credentials are good no more.
#[tokio::test(start_paused = true)]
async fn a_session_goes_on_with_what_its_refresh_brought() {
    let own = || Decision::Permit(KeyRule::EqualsAttribute(b"device".to_vec()));
    let moved = || subject("alice", 8, Vec::new(), None);
    let cases = [
        (Ok(alice()), moved(), refused(Refusal::Denied)),
        (Err(Refused), alice(), replied(&1_u32)),
    ];
    for by in BOTH {
        for (old, fresh, expected) in cases.clone() {
            let (mut peers, mut decisions) = deciding();
            peers.open("a", alice()).await;
            let held = peers.post("a", add()).await;
            let _dropped = next_decision(&mut decisions).await;
            let refresh = peers.refresh("a", "fresh", true).await;
            peers.answer("fresh", Ok(fresh.clone())).await;
            assert_eq!(recv(refresh).await, Some(Answer::Taken));
            let _dropped = next_decision(&mut decisions).await;
            peers.go_stale(by).await;
            if by == By::Time {
                let _next = peers.border.post("a", Some("fresh"), get()).await;
            }
            let (about, answer) = peers.question().await;
            let known = if about == b"fresh" { Ok(fresh) } else { old };
            assert!(answer.send(known).is_ok());
            tokio::spawn(async move {
                assert!(next_decision(&mut decisions).await.send(own()).is_ok());
            });
            assert_eq!(recv(held).await, Some(expected), "{by:?}");
        }
    }
}

/// The newest frame that brought credentials has those the peer goes by now,
/// also while the session is being opened.
#[tokio::test(start_paused = true)]
async fn the_newest_credentials_are_asked_about() {
    for opened in [false, true] {
        let mut peers = Peers::start(router());
        if opened {
            peers.open("a", alice()).await;
            peers.go_stale(By::Word).await;
        }
        let first = peers.post("a", get()).await;
        let _outdated = peers.asked("a").await;
        let newer = peers.border.post("a", Some("newer"), get()).await;
        let bare = peers.border.post("a", None, get()).await;
        peers.tell(Reauthenticate::Everyone).await;
        peers.answer("newer", Ok(alice())).await;
        for held in [first, newer, bare] {
            assert_eq!(recv(held).await, Some(replied(&0_u32)), "{opened}");
        }
    }
}

/// Once nothing waits, the shard has no credentials to go on with.
#[tokio::test(start_paused = true)]
async fn credentials_are_forgotten_once_nothing_waits() {
    let (mut peers, mut decisions) = deciding();
    peers.open("a", alice()).await;
    let decided = peers.post("a", add()).await;
    let decision = next_decision(&mut decisions).await;
    assert!(decision.send(permit()).is_ok());
    assert_eq!(recv(decided).await, Some(replied(&1_u32)));
    let refresh = peers.refresh("a", "fresh", true).await;
    peers.answer("fresh", Ok(alice())).await;
    assert_eq!(recv(refresh).await, Some(Answer::Taken));

    let bare = peers.border.post("a", None, add()).await;
    let _outdated = next_decision(&mut decisions).await;
    peers.go_stale(By::Word).await;
    assert_eq!(recv(bare).await, Some(refused(Refusal::Closed)));
    peers.not_asked();
}

#[tokio::test(start_paused = true)]
async fn a_frame_decided_alone_authenticates_again() {
    let (asked, questions) = mpsc::unbounded_channel();
    let (decide, mut decisions) = mpsc::unbounded_channel();
    let border = start(router(), |boot| {
        (
            teatro_router_fixtures::pin_plug!(boot, HostConfig::default(), Steered(asked)),
            teatro_router_fixtures::pin_plug!(boot, HostConfig::default(), PerKey(decide)),
        )
    });
    let mut peers = Peers { border, questions };
    let held = peers.post("a", get()).await;
    peers.answer("a", Ok(alice())).await;
    let outdated = next_decision(&mut decisions).await;
    peers.go_stale(By::Word).await;
    let _nobody_waits = outdated.send(permit());
    peers.answer("a", Ok(alice())).await;
    let anew = next_decision(&mut decisions).await;
    assert!(anew.send(Decision::Deny).is_ok());
    assert_eq!(recv(held).await, Some(refused(Refusal::Denied)));
    assert_eq!(peers.border.seen(), []);
}

/// Its credentials are the ones that were replaced.
#[tokio::test(start_paused = true)]
async fn a_frame_of_a_retired_session_waiting_for_a_decision_is_refused() {
    let (mut peers, mut decisions) = deciding();
    peers.open("a", alice()).await;
    let refresh = peers.refresh("a", "narrow", false).await;
    peers.answer("narrow", Ok(narrower())).await;
    assert_eq!(recv(refresh).await, Some(Answer::Taken));
    let held = peers.post("a", add()).await;
    let _unanswered = decisions.recv().await.unwrap();
    peers.go_stale(By::Word).await;
    assert_eq!(recv(held).await, Some(refused(Refusal::Closed)));
    peers.not_asked();
}

/// The credentials that name the session were not asked about again, only
/// those that replace them.
#[tokio::test(start_paused = true)]
async fn a_session_that_retires_while_stale_closes() {
    let mut peers = Peers::start(router());
    peers.open("a", alice()).await;
    peers.go_stale(By::Word).await;
    let refresh = peers.refresh("a", "narrow", false).await;
    let narrow = peers.asked("narrow").await;
    let held = peers.post("a", get()).await;
    assert!(narrow.send(Ok(narrower())).is_ok());
    assert_eq!(recv(refresh).await, Some(Answer::Taken));
    assert_eq!(recv(held).await, Some(refused(Refusal::Closed)));
    let old = peers.post("a", add()).await;
    assert_eq!(recv(old).await, Some(refused(Refusal::Closed)));
    peers.not_asked();
    assert_eq!(peers.border.seen(), []);
}

#[tokio::test(start_paused = true)]
async fn a_session_that_closes_ends_its_authentication() {
    let mut peers = Peers::start(router());
    peers.open("a", alice()).await;
    let idle = until_tasks(tasks()).await;
    peers.go_stale(By::Word).await;
    let held = peers.post("a", get()).await;
    let _unanswered = peers.asked("a").await;
    peers.border.close("a").await;
    assert_eq!(recv(held).await, Some(refused(Refusal::Closed)));
    assert_eq!(
        until_tasks(idle).await,
        idle,
        "a session that closed left its task behind"
    );
}

/// Every message the border admits goes by what the plug says after the
/// operator was answered, however close the frame came.
#[tokio::test(start_paused = true)]
async fn a_frame_posted_right_after_the_word_is_held() {
    let border = start(router(), |boot| {
        (
            teatro_router_fixtures::pin_plug!(boot, HostConfig::default(), crate::plugs::table()),
            teatro_router_fixtures::pin_plug!(
                boot,
                HostConfig::default(),
                GrantsFromSubject::new()
            ),
        )
    });
    let served = border.submit("s", Some("alice"), get()).await;
    assert_eq!(served, Some(replied(&0_u32)));
    let told =
        reauthenticate::<Plant, _>(&border.silo, &border.silo.router, Reauthenticate::Everyone)
            .await;
    assert_eq!(told, Ok(()));
    let next = border.submit("s", Some("mallory"), get()).await;
    assert_eq!(next, Some(refused(Refusal::Unauthenticated)));
}

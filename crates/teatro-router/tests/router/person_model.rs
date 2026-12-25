//! A model of the frames that wait at a border, checked against a real shard
//! in every order of events up to a small depth: what each frame is answered,
//! what the plugs are asked, and when a drain ends.

use alloc::collections::BTreeMap;
use alloc::collections::VecDeque;
use alloc::rc::Rc;
use core::future::Future;
use core::future::poll_fn;
use core::mem::take;
use core::pin::Pin;
use core::task::Poll;
use core::time::Duration;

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
use teatro_tokio::TokioChannels;
use tokio::runtime::Builder;
use tokio::sync::oneshot;

use crate::border::refused;
use crate::person::Bus;
use crate::plugs::alice;
use crate::silo::Hold;
use crate::silo::Plant;
use crate::silo::call;
use crate::silo::encoded;
use crate::silo::replied;

/// The times below are in milliseconds. `PLUG` and `WAIT` add up to `PERSON`,
/// but the time each step takes to settle keeps those limits apart.
const PLUG: u64 = 5_000;
const PERSON: u64 = 11_000;
/// How long an answer of the authenticator is good for.
const EVERY: u64 = 5_500;
/// How long the credentials are good for.
const GOOD: u64 = 9_000;
/// How long [`Event::Wait`] takes: longer than a plug may.
const WAIT: u64 = 6_000;
/// How long the shard gets to settle after each step.
const SETTLE: u64 = 10;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Event {
    /// A frame comes, of a caller that waits for a person, or of one that
    /// does not.
    Post { interactive: bool },
    /// The authenticator answers all it was asked, the newest last.
    Who { accepts: bool },
    /// The authoriser answers all questions about the message type.
    AskEach,
    /// The authoriser, or its person, permits every message it was asked
    /// about, one after the other.
    Permit,
    /// The message that a grain runs is answered.
    Finish,
    /// The operator has everyone authenticate again.
    Reauthenticate,
    /// The peer brings fresh credentials.
    Refresh,
    /// The peer goes away.
    Close,
    /// Time passes.
    Wait,
    /// A drain begins, beside those that did before.
    Drain,
}

const EVENTS: [Event; 12] = [
    Event::Post { interactive: true },
    Event::Post { interactive: false },
    Event::Who { accepts: true },
    Event::Who { accepts: false },
    Event::AskEach,
    Event::Permit,
    Event::Finish,
    Event::Reauthenticate,
    Event::Refresh,
    Event::Close,
    Event::Wait,
    Event::Drain,
];

/// What the authoriser was asked: the key, if any, and whether it may ask a
/// person.
type Asked = (Option<usize>, bool);

/// What a session asks the authenticator for.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Purpose {
    Renew,
    /// The refresh that waits for its answer as this.
    Refresh(usize),
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Kind {
    Unknown,
    Asking { since: u64 },
    AskEach,
}

/// Where an unanswered frame is, once its session is open.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum State {
    Held,
    Typed,
    Alone { since: u64 },
    Prompted { since: u64 },
}

#[derive(Debug)]
struct Open {
    /// `None` once the operator had it authenticate again.
    asked: Option<u64>,
    good_until: u64,
    question: Option<(u64, Purpose)>,
    kind: Kind,
}

#[derive(Debug)]
enum Session {
    None,
    Opening { since: u64 },
    Open(Open),
}

/// The table of states and events, for one session.
#[derive(Debug)]
struct Model {
    now: u64,
    session: Session,
    /// The frames that wait, and whether their callers wait for a person.
    waiting: BTreeMap<usize, (bool, State)>,
    /// The frames admitted, of which the grain runs the first: there is room
    /// for one, and for what people confirmed.
    running: VecDeque<usize>,
    /// When the frames that wait for a person are given up, once the silo
    /// drains.
    limit: Option<u64>,
    /// What became of each frame and refresh.
    answers: Vec<Option<Answer>>,
    /// What the authoriser was asked since the last comparison.
    asked: Vec<Asked>,
    /// How often the authenticator was asked since.
    authenticated: usize,
}

impl Model {
    const fn new() -> Self {
        Self {
            now: 0,
            session: Session::None,
            waiting: BTreeMap::new(),
            running: VecDeque::new(),
            limit: None,
            answers: Vec::new(),
            asked: Vec::new(),
            authenticated: 0,
        }
    }

    fn answer(&mut self, at: usize, answer: Answer) {
        let before = self.answers[at].replace(answer);
        assert_eq!(before, None, "the model answers {at} twice");
    }

    fn refuse(&mut self, at: usize, refusal: Refusal) {
        self.waiting.remove(&at);
        self.answer(at, refused(refusal));
    }

    /// The frames in a state that `which` picks.
    fn those(&self, which: impl Fn(State) -> bool) -> Vec<usize> {
        let those = self.waiting.iter().filter(|(_, (_, state))| which(*state));
        those.map(|(at, _)| *at).collect()
    }

    fn refuse_prompted(&mut self) {
        for at in self.those(|state| matches!(state, State::Prompted { .. })) {
            self.refuse(at, Refusal::Challenged);
        }
    }

    /// Close the session, refusing what it holds with `refusal`.
    fn close(&mut self, refusal: Refusal) {
        let session = core::mem::replace(&mut self.session, Session::None);
        self.refuse_prompted();
        for at in self.those(|_| true) {
            self.refuse(at, refusal);
        }
        if let Session::Open(Open {
            question: Some((_, Purpose::Refresh(at))),
            ..
        }) = session
        {
            self.answer(at, refused(refusal));
        }
    }

    /// The open session, unless its credentials expired: then it closes.
    fn live(&mut self) -> Option<&mut Open> {
        if let Session::Open(open) = &self.session
            && self.now >= open.good_until
        {
            self.close(Refusal::Closed);
        }
        match &mut self.session {
            Session::Open(open) => Some(open),
            Session::None | Session::Opening { .. } => None,
        }
    }

    fn admit(&mut self, at: usize) {
        let Some((interactive, _)) = self.waiting.get(&at).copied() else {
            return;
        };
        let now = self.now;
        let Session::Open(open) = &mut self.session else {
            return;
        };
        let state = match open.kind {
            Kind::Unknown => {
                open.kind = Kind::Asking { since: now };
                self.asked.push((None, false));
                State::Typed
            }
            Kind::Asking { .. } => State::Typed,
            Kind::AskEach if interactive && self.limit.is_some() => {
                return self.refuse(at, Refusal::Challenged);
            }
            Kind::AskEach if interactive && !self.running.is_empty() => {
                return self.refuse(at, Refusal::Busy);
            }
            Kind::AskEach => {
                self.asked.push((Some(at), interactive));
                if interactive {
                    State::Prompted { since: now }
                } else {
                    State::Alone { since: now }
                }
            }
        };
        self.waiting.insert(at, (interactive, state));
    }

    /// Hold what waits, but for what a person is asked about, and forget what
    /// the authoriser said.
    fn hold(&mut self) {
        self.refuse_prompted();
        for (_, state) in self.waiting.values_mut() {
            *state = State::Held;
        }
        if let Session::Open(open) = &mut self.session {
            open.kind = Kind::Unknown;
        }
    }

    fn renew(&mut self) {
        self.hold();
        let now = self.now;
        let Session::Open(open) = &mut self.session else {
            return;
        };
        open.question = None;
        if !self.waiting.is_empty() {
            open.question = Some((now, Purpose::Renew));
            self.authenticated += 1;
        }
    }

    fn opened(&mut self, asked: u64) {
        self.session = Session::Open(Open {
            asked: Some(asked),
            good_until: self.now + GOOD,
            question: None,
            kind: Kind::Unknown,
        });
        for at in self.those(|_| true) {
            self.admit(at);
        }
    }

    /// The authenticator answers what it is being asked, or its time is up.
    fn who(&mut self, accepts: bool) {
        if let Session::Opening { since } = self.session {
            if accepts {
                return self.opened(since);
            }
            return self.close(Refusal::Unauthenticated);
        }
        let Some((since, purpose)) = self.live().and_then(|open| open.question.take()) else {
            return;
        };
        match (purpose, accepts) {
            (Purpose::Renew, false) => return self.close(Refusal::Unauthenticated),
            (Purpose::Refresh(at), false) => {
                self.answer(at, refused(Refusal::Unauthenticated));
                if !self.those(|state| state == State::Held).is_empty() {
                    self.renew();
                }
                return;
            }
            (Purpose::Refresh(at), true) => self.answer(at, Answer::Taken),
            (Purpose::Renew, true) => {}
        }
        self.hold();
        self.opened(since);
    }

    /// The authoriser answers the question about the message type, or its
    /// time is up.
    fn kind(&mut self, answered: bool) {
        let Some(open) = self.live() else {
            return;
        };
        if !matches!(open.kind, Kind::Asking { .. }) {
            return;
        }
        open.kind = if answered {
            Kind::AskEach
        } else {
            Kind::Unknown
        };
        for at in self.those(|state| state == State::Typed) {
            if answered {
                self.admit(at);
            } else {
                self.refuse(at, Refusal::Denied);
            }
        }
    }

    /// The authoriser permits the message `at`, or its time is up.
    fn decided(&mut self, at: usize, permits: bool) {
        self.live();
        let asked = |state| matches!(state, State::Alone { .. } | State::Prompted { .. });
        if !self.those(asked).contains(&at) {
            return;
        }
        if !permits {
            self.refuse(at, Refusal::Denied);
        } else if self.waiting[&at].0 || self.running.is_empty() {
            self.waiting.remove(&at);
            self.running.push_back(at);
        } else {
            self.refuse(at, Refusal::Busy);
        }
    }

    fn post(&mut self, interactive: bool) {
        let at = self.answers.len();
        self.answers.push(None);
        if self.limit.is_some() {
            return self.answer(at, refused(Refusal::Draining));
        }
        let now = self.now;
        let stale = self.live().map(|open| {
            let stale = open.asked.is_none_or(|asked| now >= asked + EVERY);
            (stale, open.question.is_some())
        });
        self.waiting.insert(at, (interactive, State::Held));
        match (stale, &self.session) {
            (Some((false, _)), _) => self.admit(at),
            (Some((true, false)), _) => self.renew(),
            (Some((true, true)), _) | (None, Session::Opening { .. }) => {}
            (None, _) => {
                self.session = Session::Opening { since: now };
                self.authenticated += 1;
            }
        }
    }

    fn refresh(&mut self) {
        let at = self.answers.len();
        self.answers.push(None);
        if self.limit.is_some() {
            return self.answer(at, refused(Refusal::Draining));
        }
        let now = self.now;
        match self.live() {
            None => self.answer(at, refused(Refusal::Closed)),
            Some(open) if open.question.is_some() => self.answer(at, refused(Refusal::Busy)),
            Some(open) => {
                open.question = Some((now, Purpose::Refresh(at)));
                self.authenticated += 1;
            }
        }
    }

    fn reauthenticate(&mut self) {
        let now = self.now;
        if let Session::Opening { since } = &mut self.session {
            *since = now;
            self.authenticated += 1;
            return;
        }
        let Some(open) = self.live() else {
            return;
        };
        open.asked = None;
        if let Some((since, Purpose::Refresh(_))) = &mut open.question {
            *since = now;
            self.authenticated += 1;
            self.hold();
        } else {
            self.renew();
        }
    }

    /// Let `time` pass, with every limit that ends in it.
    fn pass(&mut self, time: u64) {
        /// What ends.
        #[derive(Clone, Copy)]
        enum Limit {
            Who,
            Kind,
            Alone(usize),
            Drain,
        }
        let until = self.now + time;
        loop {
            let mut limits = Vec::new();
            match &self.session {
                Session::None => {}
                Session::Opening { since } => limits.push((since + PLUG, Limit::Who)),
                Session::Open(open) => {
                    if let Some((since, _)) = open.question {
                        limits.push((since + PLUG, Limit::Who));
                    }
                    if let Kind::Asking { since } = open.kind {
                        limits.push((since + PLUG, Limit::Kind));
                    }
                }
            }
            for (at, (_, state)) in &self.waiting {
                match state {
                    State::Held | State::Typed => {}
                    State::Alone { since } => limits.push((since + PLUG, Limit::Alone(*at))),
                    State::Prompted { since } => limits.push((since + PERSON, Limit::Alone(*at))),
                }
            }
            if let Some(limit) = self.limit
                && limit > self.now
            {
                limits.push((limit, Limit::Drain));
            }
            let next = limits.into_iter().min_by_key(|(at, _)| *at);
            let Some((at, limit)) = next.filter(|(at, _)| *at <= until) else {
                break;
            };
            self.now = at;
            match limit {
                Limit::Who => self.who(false),
                Limit::Kind => self.kind(false),
                Limit::Alone(at) => self.decided(at, false),
                Limit::Drain => self.refuse_prompted(),
            }
        }
        self.now = until;
    }

    /// Whether a peer waits for anything.
    fn owes(&self) -> bool {
        !self.running.is_empty() || self.answers.iter().any(Option::is_none)
    }
}

type Draining = Pin<Box<dyn Future<Output = Drained>>>;

/// The model beside a real shard.
struct Replay {
    model: Model,
    bus: Bus,
    answered: Vec<<TokioChannels as Channels>::Receiver<Answer>>,
    answers: Vec<Option<Answer>>,
    who: Vec<oneshot::Sender<Result<Subject, Refused>>>,
    kinds: Vec<oneshot::Sender<Decision>>,
    checks: BTreeMap<usize, oneshot::Sender<Decision>>,
    drains: Vec<(Draining, bool)>,
    /// What happened, for the message of a failure.
    happened: Vec<Event>,
}

impl Replay {
    fn start() -> Self {
        let config = RouterConfig {
            session_shards: core::num::NonZeroU16::MIN,
            plug_timeout: Duration::from_millis(PLUG),
            person_timeout: Duration::from_millis(PERSON),
            reauthenticate_every: Some(Duration::from_millis(EVERY)),
            refresh_grace: Duration::ZERO,
            session_idle: Duration::from_hours(1),
            pending_per_session: Capacity::from_const(1),
            ..RouterConfig::default()
        };
        Self {
            model: Model::new(),
            bus: Bus::start(config),
            answered: Vec::new(),
            answers: Vec::new(),
            who: Vec::new(),
            kinds: Vec::new(),
            checks: BTreeMap::new(),
            drains: Vec::new(),
            happened: Vec::new(),
        }
    }

    /// Let `time` pass for both, and compare them.
    async fn pass(&mut self, time: u64) {
        self.model.pass(time);
        let drains = &mut self.drains;
        let draining = poll_fn(|cx| {
            for (drain, ended) in &mut *drains {
                *ended = *ended || drain.as_mut().poll(cx).is_ready();
            }
            Poll::<()>::Pending
        });
        let passed = tokio::time::timeout(Duration::from_millis(time), draining).await;
        assert!(passed.is_err());
        self.compare();
    }

    fn compare(&mut self) {
        let happened = &self.happened;
        let mut asked = Vec::new();
        while let Ok((question, answer)) = self.bus.checks.try_recv() {
            let interactive = question.context.interactive;
            let Some(key) = question.resource.key else {
                asked.push((None, interactive));
                self.kinds.push(answer);
                continue;
            };
            let frames = 0..self.answered.len();
            let at = frames
                .into_iter()
                .find(|at| encoded(&key_of(*at)) == key)
                .unwrap();
            asked.push((Some(at), interactive));
            let before = self.checks.insert(at, answer);
            assert!(
                before.is_none() || !interactive,
                "a person was asked twice about {at} after {happened:?}"
            );
        }
        asked.sort_unstable();
        self.model.asked.sort_unstable();
        assert_eq!(
            asked,
            take(&mut self.model.asked),
            "what polkit was asked after {happened:?}"
        );

        let mut authenticated = 0;
        while let Ok((_, answer)) = self.bus.who.try_recv() {
            self.who.push(answer);
            authenticated += 1;
        }
        assert_eq!(
            authenticated,
            take(&mut self.model.authenticated),
            "how often it was asked who the peer is after {happened:?}"
        );

        for (answered, answer) in self.answered.iter_mut().zip(&mut self.answers) {
            if answer.is_none() {
                *answer = TokioChannels::try_recv(answered);
            }
        }
        assert_eq!(
            self.answers, self.model.answers,
            "the answers after {happened:?}"
        );

        // The silo also waits for the plugs, whoever waits for them.
        let asking = self.who.iter().any(|answer| !answer.is_closed())
            || self.kinds.iter().any(|answer| !answer.is_closed())
            || self.checks.values().any(|answer| !answer.is_closed());
        for (_, ended) in &self.drains {
            assert_eq!(
                *ended,
                !self.model.owes() && !asking,
                "whether the drain ended after {happened:?}"
            );
        }
    }

    /// Have the authenticator answer all it was asked, the newest last.
    async fn who(&mut self, accepts: bool) {
        let peer = || {
            let good = Subject {
                renew_after: Some(Duration::from_millis(GOOD)),
                ..alice()
            };
            if accepts { Ok(good) } else { Err(Refused) }
        };
        while self.who.len() > 1 {
            let _nobody_waits = self.who.remove(0).send(peer());
            self.pass(SETTLE).await;
        }
        let live = match &self.model.session {
            Session::Opening { .. } => true,
            Session::Open(open) => open.question.is_some(),
            Session::None => false,
        };
        let _nobody_waits = self.who.remove(0).send(peer());
        if live {
            self.model.who(accepts);
        }
    }

    /// Have the authoriser answer all questions about the message type, the
    /// newest last.
    async fn ask_each(&mut self) {
        while self.kinds.len() > 1 {
            let _nobody_waits = self.kinds.remove(0).send(Decision::AskEach);
            self.pass(SETTLE).await;
        }
        let _nobody_waits = self.kinds.remove(0).send(Decision::AskEach);
        self.model.kind(true);
    }

    /// Have the authoriser permit all it was asked about by key.
    async fn permit(&mut self) {
        while let Some((at, answer)) = self.checks.pop_first() {
            let _nobody_waits = answer.send(Decision::Permit(KeyRule::Any));
            self.model.decided(at, true);
            self.pass(SETTLE).await;
        }
    }

    /// Have `event` happen: whether it can.
    async fn step(&mut self, event: Event) -> bool {
        if self.drains.iter().any(|(_, ended)| *ended) {
            return false;
        }
        self.happened.push(event);
        let silo = &self.bus.border.silo;
        match event {
            Event::Post { interactive } => {
                let frame = call(key_of(self.answered.len()), &Hold);
                let border = &self.bus.border;
                let answered = if interactive {
                    border.post_waiting("s", "s", frame).await
                } else {
                    border.post("s", Some("s"), frame).await
                };
                self.answered.push(answered);
                self.answers.push(None);
                self.model.post(interactive);
            }
            Event::Refresh => {
                let fresh = Credentials::bearer(b"fresh".to_vec());
                let answered = self.bus.border.post_refresh_for("s", fresh, true).await;
                self.answered.push(answered);
                self.answers.push(None);
                self.model.refresh();
            }
            Event::Who { accepts } if !self.who.is_empty() => self.who(accepts).await,
            Event::AskEach if !self.kinds.is_empty() => self.ask_each().await,
            Event::Permit if !self.checks.is_empty() => self.permit().await,
            Event::Who { .. } | Event::AskEach | Event::Permit => return false,
            Event::Finish => {
                let Some(at) = self.model.running.pop_front() else {
                    return false;
                };
                assert!(self.bus.border.gate.send(1).is_ok());
                self.model.answer(at, replied(&1_u32));
            }
            Event::Reauthenticate => {
                let everyone = Reauthenticate::Everyone;
                let told = reauthenticate::<Plant, _>(silo, &silo.router, everyone).await;
                assert_eq!(told, Ok(()));
                self.model.reauthenticate();
            }
            Event::Close => {
                if matches!(self.model.session, Session::None) {
                    return false;
                }
                self.bus.border.close("s").await;
                self.model.close(Refusal::Closed);
            }
            Event::Wait => self.pass(WAIT).await,
            Event::Drain => {
                if self.drains.len() == 2 {
                    return false;
                }
                let running = Rc::clone(&self.bus.border.running);
                let drain = async move { running.drain(DrainConfig::default()).await };
                self.drains.push((Box::pin(drain), false));
                let limit = self.model.now + PLUG;
                self.model.limit.get_or_insert(limit);
            }
        }
        self.pass(SETTLE).await;
        true
    }
}

/// The counter that the frame `at` is for, which no other is.
fn key_of(at: usize) -> u32 {
    u32::try_from(at).unwrap()
}

/// Whether each of `events` can happen after the ones before.
fn replay(events: &[Event]) -> bool {
    let runtime = Builder::new_current_thread()
        .enable_time()
        .start_paused(true)
        .build()
        .unwrap();
    runtime.block_on(async {
        let mut replay = Replay::start();
        for event in events {
            if !replay.step(*event).await {
                return false;
            }
        }
        true
    })
}

fn explore(events: &mut Vec<Event>, left: usize) -> usize {
    if !replay(events) {
        return 0;
    }
    let mut replayed = 1;
    if left > 0 {
        for event in EVENTS {
            events.push(event);
            replayed += explore(events, left - 1);
            events.pop();
        }
    }
    replayed
}

/// The events after which the authoriser wants to be asked about each
/// message, and nothing waits.
const ASKS_EACH: [Event; 5] = [
    Event::Post { interactive: false },
    Event::Who { accepts: true },
    Event::AskEach,
    Event::Permit,
    Event::Finish,
];

#[test]
fn every_order_of_events_from_a_new_session() {
    assert!(explore(&mut Vec::new(), 5) > 1_000);
}

#[test]
fn every_order_of_events_from_a_session_whose_messages_are_asked_about() {
    assert!(explore(&mut ASKS_EACH.to_vec(), 4) > 1_000);
}

#[test]
fn every_order_of_events_from_a_message_that_a_person_is_asked_about() {
    let mut events = ASKS_EACH.to_vec();
    events.push(Event::Post { interactive: true });
    assert!(explore(&mut events, 4) > 1_000);
}

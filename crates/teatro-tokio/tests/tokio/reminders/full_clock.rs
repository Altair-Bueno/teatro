//! The clock of a silo running `Send` grains when it is kept from its turns,
//! so that its mailbox stays full. The conformance suite has such scenarios
//! for the local clock.

#![expect(
    clippy::unwrap_used,
    clippy::expect_used,
    reason = "test fixtures fail loudly"
)]

use core::any::Any;
use core::fmt;
use core::future::Future;
use core::hash::Hasher;
use core::pin::pin;
use core::time::Duration;

use futures_util::future::Either;
use futures_util::future::select;
use teatro::Grain;
use teatro::GrainId;
use teatro::GrainInterface;
use teatro::NoReply;
use teatro::Pinned;
use teatro::runtime::Access;
use teatro::runtime::Dispatch;
use teatro::runtime::LocalDispatch;
use teatro_silo::Binding as _;
use teatro_silo::Boot;
use teatro_silo::Capacity;
use teatro_silo::Client;
use teatro_silo::Clock;
use teatro_silo::ClockApi;
use teatro_silo::ClockConfig;
use teatro_silo::ClockFlavor;
use teatro_silo::Cx;
use teatro_silo::DrainConfig;
use teatro_silo::Drained;
use teatro_silo::Flavor;
use teatro_silo::HostConfig;
use teatro_silo::ReminderHosts;
use teatro_silo::Responder;
use teatro_silo::Running;
use teatro_silo::SendTask;
use teatro_silo::Shared;
use teatro_silo::SiloConfig;
use teatro_silo::Slots;
use teatro_silo::Told;
use teatro_silo::Wake;
use teatro_silo::WakeAt;
use teatro_silo::shared;
use teatro_tokio::Tokio;
use teatro_tokio::TokioChannels;
use tokio::sync::mpsc;
use tokio::sync::oneshot;
use tokio::time::sleep;
use tokio::time::timeout;

use super::Clocks;
use super::ticks;

/// How long a sender waits for room in the clock's mailbox, or for a reply.
const RESPONSE: Duration = Duration::from_millis(300);

/// How long after the clock had no room it is sent the same again.
const RETRY: Duration = Duration::from_millis(10);

type Tower = Clocks<Tokio, Shared>;
type Turn = Cx<Tower, ClockApi<Shared>>;
type Answer = Responder<Tower, ClockApi<Shared>>;

/// A [`Clock`] that a test can keep from its turns: once it was sent a
/// channel, it waits for a word on it before each turn and after it, from the
/// next turn on, until that channel closes.
struct Held {
    clock: Clock<Shared, TokioChannels>,
    holds: mpsc::Receiver<mpsc::UnboundedReceiver<()>>,
    until: Option<mpsc::UnboundedReceiver<()>>,
}

impl fmt::Debug for Held {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        self.clock.fmt(f)
    }
}

impl Held {
    async fn wait(&mut self) {
        if let Some(until) = &mut self.until
            && until.recv().await.is_none()
        {
            self.until = None;
        }
    }
}

impl Grain for Held {
    type Interface = ClockApi<Shared>;
    type Error = NoReply;
}

impl Pinned for Held {}

teatro_silo::tasks!(Tower {
    pinned Held,
});

impl Dispatch<Turn, Answer> for Held {
    type Mailbox = <ClockApi<Shared> as GrainInterface>::Request;

    fn access(request: &Self::Mailbox) -> Access {
        <Clock<Shared, TokioChannels> as LocalDispatch<Turn, Answer>>::access(request)
    }

    async fn dispatch(
        &mut self,
        request: Self::Mailbox,
        cx: &mut Turn,
        responder: &mut Answer,
    ) -> Result<(), NoReply> {
        if let Ok(held) = self.holds.try_recv() {
            self.until = Some(held);
        }
        self.wait().await;
        let handled = self.clock.dispatch(request, cx, responder).await;
        self.wait().await;
        handled
    }

    async fn query(
        &self,
        request: Self::Mailbox,
        cx: &mut Turn,
        responder: &mut Answer,
    ) -> Result<Result<(), NoReply>, Self::Mailbox> {
        self.clock.query(request, cx, responder).await
    }
}

/// What ends the telling of a grain, as it is dropped.
type Telling = oneshot::Sender<()>;

/// Wakes a grain that exists only in the test: each time the clock, or a
/// drain, tells it that it is due, the test gets what ends the telling.
struct Rung(u32, mpsc::UnboundedSender<Telling>);

impl Rung {
    /// Ring, and wait until the test ends the telling.
    fn ring(&self) -> impl Future<Output = ()> + Send + use<> {
        let rings = self.1.clone();
        async move {
            let (answer, answered) = oneshot::channel();
            let _heard = rings.send(answer).is_ok();
            let _ended = answered.await;
        }
    }
}

impl Wake<Shared> for Rung {
    fn due(&self, _: Duration) -> SendTask {
        Box::pin(self.ring())
    }

    fn tell(&self) -> <Shared as Flavor>::Boxed<Told> {
        let ring = self.ring();
        Box::pin(async move {
            ring.await;
            Told::Answered
        })
    }

    fn another(&self) -> Box<<Shared as ClockFlavor>::Wake> {
        Box::new(Self(self.0, self.1.clone()))
    }

    fn hash_into(&self, state: &mut dyn Hasher) {
        state.write_u32(self.0);
    }

    fn same(&self, other: &dyn Any) -> bool {
        other
            .downcast_ref::<Self>()
            .is_some_and(|other| other.0 == self.0)
    }

    fn as_any(&self) -> &dyn Any {
        self
    }
}

/// Where the grain of a [`Rung`] hears that it is told.
struct Ringing(mpsc::UnboundedReceiver<Telling>);

impl Ringing {
    /// Wait until the grain is told that it is due, and hand back what ends
    /// that.
    async fn rings(&mut self) -> Telling {
        let rang = timeout(RESPONSE * 10, self.0.recv()).await;
        rang.ok()
            .flatten()
            .expect("the clock did not wake the grain")
    }
}

/// What wakes the grain `grain` at `at`, and where it rings.
fn rung(grain: u32, at: Duration) -> (WakeAt<Shared>, Ringing) {
    let (rings, ringing) = mpsc::unbounded_channel();
    let wake = Box::new(Rung(grain, rings));
    (WakeAt { at: Some(at), wake }, Ringing(ringing))
}

/// A silo whose clock holds one request and can be kept from its turns.
struct Held1 {
    silo: &'static Tower,
    running: Running<Tower>,
    keep: mpsc::Sender<mpsc::UnboundedReceiver<()>>,
}

impl Held1 {
    fn start() -> Self {
        let mailbox = HostConfig::builder().mailbox(Capacity::ONE).build();
        let config = ClockConfig::builder().retry(RETRY).host(mailbox).build();
        let (keep, holds) = mpsc::channel(1);
        let mut boot = Boot::new();
        // Has the drains flush the clock the silo routes to, and ends as its
        // host is dropped.
        drop(shared::clock::<Tower>(&mut boot, config));
        let clock = Held {
            clock: Clock::new(&config),
            holds,
            until: None,
        };
        let (ticks, _) = ticks();
        let silo: &'static Tower = Box::leak(Box::new(Clocks {
            binding: Tokio::current().unwrap(),
            config: SiloConfig::builder().response_timeout(RESPONSE).build(),
            spawner: shared::spawner(&mut boot, HostConfig::default()),
            ticks: shared::pin_all(&mut boot, HostConfig::default(), ticks),
            clock: shared::pin_all(&mut boot, config.host, clock),
            reminders: ReminderHosts::nothing(),
        }));
        let running = boot.start(silo);
        let running = running.expect("the binding refused a grain");
        Self {
            silo,
            running,
            keep,
        }
    }

    fn now(&self) -> Duration {
        self.silo.binding.now()
    }
}

/// Keep the clock behind `keep` from its turns until what this returns is
/// dropped, each word sent on it letting it go on once.
fn hold(keep: &mpsc::Sender<mpsc::UnboundedReceiver<()>>) -> mpsc::UnboundedSender<()> {
    let (hold, until) = mpsc::unbounded_channel();
    keep.try_send(until).expect("the clock was held already");
    hold
}

/// Send the clock of `silo` a request it does not need, which takes the room
/// in its mailbox: `false` when it had none within the response timeout.
async fn fill(silo: &'static Tower) -> bool {
    let clock = GrainId::<ClockApi<Shared>>::new(());
    Client::new(silo).post(&clock, Slots).await.is_ok()
}

/// Ask the clock of `silo` to wake a grain.
async fn ask(silo: &'static Tower, wake: WakeAt<Shared>) {
    let clock = GrainId::<ClockApi<Shared>>::new(());
    let asked = Client::new(silo).request(&clock, wake).await;
    let taken = asked.expect("the clock had no room").reply().await;
    assert_eq!(taken, Ok(Ok(())), "the clock took no deadline");
}

/// How many grains the clock of `silo` holds an entry for.
async fn slots(silo: &'static Tower) -> usize {
    let clock = GrainId::<ClockApi<Shared>>::new(());
    let asked = Client::new(silo).request(&clock, Slots).await;
    let slots = asked.expect("the clock had no room").reply().await;
    slots.expect("the clock did not answer")
}

/// Drain the silo, ending every telling of the grains behind `ringing`, and
/// check that nothing is left behind.
async fn drained_clean(held: Held1, mut ringing: Vec<Ringing>) {
    let silo = held.silo;
    let drain = pin!(held.running.drain(DrainConfig::default()));
    let answering = pin!(async {
        for ringing in &mut ringing {
            drop(ringing.rings().await);
        }
    });
    let drain = match select(drain, answering).await {
        Either::Left(_) => None,
        Either::Right(((), drain)) => Some(drain),
    };
    let drain = drain.expect("the drain left the clock's grains behind");
    let drained = timeout(RESPONSE * 10, drain).await.ok();
    assert_eq!(drained, Some(Drained::default()), "the clock held it up");
    assert_eq!(slots(silo).await, 0, "the clock kept a grain");
}

/// The shared clock whose mailbox stayed full for longer than the response
/// timeout wakes its grains once it takes turns again, the one that was due
/// meanwhile and one that asks later, and its silo then drains them all.
#[tokio::test(start_paused = true)]
async fn a_shared_clock_whose_mailbox_stayed_full_wakes_its_grains() {
    let held = Held1::start();
    let silo = held.silo;
    let far = held.now() + RESPONSE * 1_000;
    let (wake, first) = rung(1, far);
    ask(silo, wake).await;
    // The grain of `asleep` keeps its entry: it is told again by the drain.
    let (wake, mut asleep) = rung(0, held.now());
    ask(silo, wake).await;
    drop(asleep.rings().await);

    let turns = hold(&held.keep);
    let clock = GrainId::<ClockApi<Shared>>::new(());
    let (wake, mut due) = rung(2, held.now());
    assert!(Client::new(silo).post(&clock, wake).await.is_ok());
    // It has room once the clock took the deadline, which waits for its turn.
    assert!(fill(silo).await);
    turns.send(()).expect("the clock is gone");
    // The sleeper, poked, asks what is due and finds no room.
    sleep(RESPONSE * 2).await;
    drop(turns);
    drop(due.rings().await);

    let (wake, mut later) = rung(3, held.now() + RETRY);
    ask(silo, wake).await;
    drop(later.rings().await);

    drained_clean(held, vec![asleep, first, due, later]).await;
}

/// Which message of a drain finds no room in the mailbox of the clock.
#[derive(Clone, Copy, PartialEq, Eq)]
enum Unheard {
    /// The one that has the clock hand over its grains.
    Flush,
    /// The one that a grain was told.
    Ended,
    /// The one that asks the clock whether every grain was told.
    Settle,
}

/// Drain a silo whose clock wakes two grains, once with a window and once
/// without, its mailbox full from before `unheard` for longer than the response
/// timeout: the drain returns once both were told, and not before, and
/// leaves nothing in the clock.
async fn drains_with_a_full_clock(unheard: Unheard) {
    for window in [None, Some(RESPONSE * 20)] {
        let held = Held1::start();
        let silo = held.silo;
        let (wake, mut ringing) = rung(1, held.now() + RESPONSE * 1_000);
        ask(silo, wake).await;
        // Once a second grain rang, the sleeper sleeps until the first is due.
        let (wake, mut asleep) = rung(0, held.now());
        ask(silo, wake).await;
        drop(asleep.rings().await);
        let turns = hold(&held.keep);
        if unheard == Unheard::Flush {
            assert!(fill(silo).await);
            assert!(fill(silo).await);
        }

        let drain = pin!(held.running.drain(DrainConfig { window }));
        let telling = async {
            let mut told = None;
            if unheard != Unheard::Flush {
                // It has room once the clock took what the drain sent it,
                // which waits for its turn.
                assert!(fill(silo).await);
                turns.send(()).expect("the clock is gone");
                told = Some((ringing.rings().await, asleep.rings().await));
            }
            if unheard == Unheard::Ended {
                told = None;
            }
            sleep(RESPONSE * 4).await;
            drop(turns);
            if unheard == Unheard::Flush {
                told = Some((ringing.rings().await, asleep.rings().await));
            }
            drop(told);
        };
        let waiting = match select(drain, pin!(telling)).await {
            Either::Left(_) => None,
            Either::Right(((), drain)) => Some(drain),
        };
        let drain = waiting.expect("the drain left the clock's grains behind");
        let drained = timeout(RESPONSE * 10, drain).await.ok();
        assert_eq!(drained, Some(Drained::default()), "the clock held it up");
        assert_eq!(slots(silo).await, 0, "the clock kept a grain");
    }
}

/// A drain that finds the shared clock without room, for longer than the
/// response timeout, as it asks for the clock's grains still tells them.
#[tokio::test(start_paused = true)]
async fn a_drain_a_full_shared_clock_did_not_hear_of_tells_its_grains() {
    drains_with_a_full_clock(Unheard::Flush).await;
}

/// A shared clock that had no room, for longer than the response timeout, to
/// hear that a grain was told as its silo drains lets go of that grain later,
/// and the drain returns.
#[tokio::test(start_paused = true)]
async fn grains_told_by_a_drain_leave_a_full_shared_clock() {
    drains_with_a_full_clock(Unheard::Ended).await;
}

/// A drain that finds the shared clock without room, for longer than the
/// response timeout, as it asks whether every grain was told waits for them
/// all the same.
#[tokio::test(start_paused = true)]
async fn a_drain_a_full_shared_clock_did_not_answer_waits_for_its_grains() {
    drains_with_a_full_clock(Unheard::Settle).await;
}

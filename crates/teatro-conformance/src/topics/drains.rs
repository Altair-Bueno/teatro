//! Drains of a silo that still offers an item of a topic.
//!
//! Each scenario publishes on [`RIGHT`], which keeps the stream and its
//! subscribers, for counters on [`LEFT`], and drains [`RIGHT`]. The link of
//! [`RIGHT`] asks the scenario about every offer, so that it knows how many
//! were made: [`RELUCTANT`] turns its items down until it is opened.

use core::future::Future;
use core::pin::pin;
use core::time::Duration;

use futures_util::future::Either;
use futures_util::future::join;
use futures_util::future::select;
use teatro::system::link::Undeliverable;
use teatro::system::topic::Unsubscribe;
use teatro_silo::binding::Binding;
use teatro_silo::binding::Channels;
use teatro_silo::binding::SpawnLocal;
use teatro_silo::cluster::ClusterConfig;
use teatro_silo::host::Capacity;
use teatro_silo::lifecycle::DrainConfig;
use teatro_silo::lifecycle::Drained;
use teatro_silo::lifecycle::Running;
use teatro_silo::silo::Client;

use crate::Add;
use crate::CounterApi;
use crate::Ear;
use crate::Harness;
use crate::Holding;
use crate::Kit;
use crate::KitDecision;
use crate::KitPeer;
#[cfg(doc)]
use crate::LEFT;
use crate::Listen;
use crate::MUTE;
use crate::OPENED;
use crate::RELUCTANT;
#[cfg(doc)]
use crate::RIGHT;
use crate::Role;
use crate::SpawnGate;
use crate::TickCounters;
use crate::Tight;
use crate::Tuning;
use crate::advertised;
use crate::ask;
use crate::count;
use crate::gated_lone_silo;
use crate::linked_cluster;
use crate::tick;

/// The stream of the scenarios.
const STREAM: u32 = 51;

/// A counter that hears whatever reaches it.
const NEAR: u32 = 81;

/// Longer than anything takes that only waits for its turn.
const SETTLED: Duration = Duration::from_millis(5);

/// Shorter than the response timeout, and time for some offers.
const WINDOW: Duration = Duration::from_millis(100);

/// Offers that go on until a subscriber takes them.
const PATIENT: Tuning = Tuning {
    delivery_attempts: Capacity::Unbounded,
    ..Tuning::LOOSE
};

type Receiver<B, T> = <<B as Binding>::Channels as Channels>::Receiver<T>;

/// The suite's two silos, with counters of [`LEFT`] listening to [`STREAM`].
struct Offering<B: Binding> {
    left: Client<Kit<B>>,
    right: Client<Kit<B>>,
    /// Drains [`RIGHT`].
    running: Running<Kit<B>>,
    /// Where the link of [`RIGHT`] asks whether it takes an offer.
    decisions: Receiver<B, KitDecision<B>>,
    /// The offer that waits at that link.
    waiting: Option<KitDecision<B>>,
    /// What [`RIGHT`] gave up.
    reports: Receiver<B, Undeliverable<KitPeer>>,
}

/// Let through the offer `waiting` and every other that `decisions` ask about,
/// for ever, and open [`RELUCTANT`] on [`LEFT`] after the first `failing`, as
/// the next is made.
async fn letting_through<B: Binding + SpawnLocal>(
    (mut waiting, decisions): (Option<KitDecision<B>>, &mut Receiver<B, KitDecision<B>>),
    left: Client<Kit<B>>,
    failing: usize,
) {
    let mut offers = 0;
    loop {
        let decide = match waiting.take() {
            Some(decide) => decide,
            None => match B::Channels::recv(decisions).await {
                Some(decide) => decide,
                None => return,
            },
        };
        if offers == failing {
            open(left).await;
        }
        offers += 1;
        let _link_gone = B::Channels::try_send(&decide, true);
    }
}

/// Have [`RELUCTANT`] take its items from now on.
async fn open<B: Binding + SpawnLocal>(client: Client<Kit<B>>) {
    let opened = ask::<_, CounterApi, _>(client, RELUCTANT, Add(OPENED)).await;
    assert_eq!(opened, Ok(OPENED));
}

/// What `drain` ends with, while `offers` go on.
async fn ended(drain: impl Future<Output = Drained>, offers: impl Future<Output = ()>) -> Drained {
    match select(pin!(drain), pin!(offers)).await {
        Either::Left((drained, _)) => drained,
        Either::Right(((), _)) => unreachable!("the link stopped asking"),
    }
}

impl<B: Binding + SpawnLocal + Clone> Offering<B> {
    /// Have `listeners` listen from [`LEFT`], their subscriptions kept on
    /// [`RIGHT`], whose spawner `gate` holds, when given.
    async fn to<H: Harness<Binding = B>>(
        binding: B,
        tuning: Tuning,
        gate: Option<SpawnGate<B>>,
        listeners: &[u32],
    ) -> Self {
        let (report, reports) = B::Channels::channel(Capacity::Unbounded);
        let (hold, decisions) = B::Channels::channel(Capacity::Unbounded);
        let holds = (None, Some(Holding::InTurn(hold, false)));
        let ((left, right, running), _wires) = linked_cluster::<H>(
            binding.clone(),
            (Role::Host, Role::Host),
            None,
            ClusterConfig::default(),
            tuning,
            (None, holds, None, None, gate),
            (None, Some(Ear::Told(report)), |_| {}),
        );
        let (left, right) = (Client::new(left), Client::new(right));
        advertised(&binding, left).await;
        // The first silo to call the grain keeping the subscribers holds it.
        let nobody = Unsubscribe { subscriber: 0 };
        let kept = ask::<_, TickCounters, _>(right, STREAM, nobody).await;
        assert_eq!(kept, Ok(()));
        for listener in listeners {
            let listen = Listen { stream: STREAM };
            let listening = ask::<_, CounterApi, _>(left, *listener, listen).await;
            assert_eq!(listening, Ok(true));
        }
        Self {
            left,
            right,
            running,
            decisions,
            waiting: None,
            reports,
        }
    }

    /// Have [`RIGHT`] learn where counter `key` lives, by calling it.
    async fn look_up(&mut self, key: u32) {
        let passing = async {
            let asked = B::Channels::recv(&mut self.decisions).await;
            let passed = asked.map(|decide| B::Channels::try_send(&decide, true));
            assert_eq!(passed, Some(Ok(())), "the link stopped asking");
        };
        let (found, ()) = join(count(self.right, key), passing).await;
        assert_eq!(found, Ok(0));
    }

    /// Publish an item, and wait until the link of [`RIGHT`] has the first
    /// offer of it to a subscriber. [`RIGHT`] makes the others too then, as
    /// the grain keeping the subscribers took the item there: a drain that
    /// begins sooner may have [`LEFT`] make them.
    async fn begin(&mut self) {
        tick(self.right, STREAM, 3).await;
        self.waiting = B::Channels::recv(&mut self.decisions).await;
        assert!(self.waiting.is_some(), "the link stopped asking");
    }

    /// Drain [`RIGHT`] as `config` says, [`letting_through`] every offer.
    async fn drained(&mut self, config: DrainConfig, failing: usize) -> Drained {
        let decisions = (self.waiting.take(), &mut self.decisions);
        let offers = letting_through::<B>(decisions, self.left, failing);
        ended(self.running.drain(config), offers).await
    }
}

/// A silo drains while an offer of an item that failed waits to be made again:
/// once the drain returns clean, the subscriber has heard the item.
///
/// Breaks when no drain knows of the tasks that offer items.
pub async fn clean_drains_leave_no_item_waiting_for_its_next_offer<H: Harness>(
    binding: H::Binding,
) {
    let mut offering = Offering::to::<H>(binding.clone(), Tuning::LOOSE, None, &[RELUCTANT]).await;
    offering.begin().await;
    let first = offering.waiting.take();
    let told = first.map(|decide| <H::Binding as Binding>::Channels::try_send(&decide, true));
    assert_eq!(told, Some(Ok(())), "the link stopped asking");
    binding.sleep(SETTLED).await;
    let drained = offering.drained(DrainConfig::default(), 0).await;
    assert!(drained.is_clean(), "the drain ended {drained:?}");
    assert_eq!(count(offering.left, RELUCTANT).await, Ok(OPENED + 3));
}

/// An item for several subscribers, each served by a task of its own, is still
/// being handed to those tasks as its silo counts what its drain waits for:
/// once the drain returns clean, all of them have heard it.
///
/// The spawner holds its first tasks one by one and has room for one more, so
/// that the last task, whose first offer fails, is started only after the
/// drain counted.
///
/// Breaks when the task that starts the others ends before they do.
pub async fn clean_drains_wait_for_offers_started_after_they_counted<H: Harness>(
    binding: H::Binding,
) {
    const LISTENERS: [u32; 6] = [NEAR, NEAR + 1, NEAR + 2, NEAR + 3, NEAR + 4, RELUCTANT];
    let (holds, held) = <H::Binding as Binding>::Channels::channel(Capacity::Unbounded);
    let (entered, mut enters) = <H::Binding as Binding>::Channels::channel(Capacity::Unbounded);
    let (release, released) = <H::Binding as Binding>::Channels::channel(Capacity::Unbounded);
    let gate = SpawnGate {
        holds: held,
        entered,
        release: released,
    };
    let tuning = Tuning {
        tight: Tight {
            spawner: Capacity::ONE,
            ..Tight::LOOSE
        },
        deliveries: (Capacity::ONE, Duration::from_secs(30)),
        ..Tuning::LOOSE
    };
    let mut offering = Offering::to::<H>(binding.clone(), tuning, Some(gate), &LISTENERS).await;
    // Looking a counter up takes the spawner, which is to hold only the tasks
    // that offer the item.
    for listener in LISTENERS {
        offering.look_up(listener).await;
    }
    let hold_next = || <H::Binding as Binding>::Channels::try_send(&holds, ());
    let next = || <H::Binding as Binding>::Channels::try_send(&release, ());

    // The task for the type of subscriber, then the one sharing the item out,
    // which serves the first subscriber, and then that of the second.
    assert_eq!(hold_next(), Ok(()));
    tick(offering.right, STREAM, 3).await;
    for _task in 0..2 {
        held_up::<H::Binding>(&mut enters).await;
        assert_eq!((hold_next(), next()), (Ok(()), Ok(())));
    }
    held_up::<H::Binding>(&mut enters).await;

    let drain = offering.running.drain(DrainConfig::default());
    let steps = async {
        // The spawner holds the task of the second and keeps that of the third:
        // the drain waits until it handled both.
        binding.sleep(SETTLED).await;
        for _task in 0..2 {
            assert_eq!((hold_next(), next()), (Ok(()), Ok(())));
            held_up::<H::Binding>(&mut enters).await;
        }
        // Now it counted the tasks of the fourth and the fifth, and that which
        // is yet to start the last.
        binding.sleep(SETTLED).await;
        assert_eq!(next(), Ok(()));
    };
    let decisions = (None, &mut offering.decisions);
    let offers = letting_through::<H::Binding>(decisions, offering.left, LISTENERS.len());
    let offered = async {
        join(steps, offers).await;
    };
    let drained = ended(drain, offered).await;
    assert!(drained.is_clean(), "the drain ended {drained:?}");
    for listener in LISTENERS {
        let held = if listener == RELUCTANT { OPENED } else { 0 };
        let heard = count(offering.left, listener).await;
        assert_eq!(heard, Ok(held + 3), "{listener}");
    }
}

/// Wait until the spawner holds a task.
async fn held_up<B: Binding>(enters: &mut Receiver<B, ()>) {
    let held = B::Channels::recv(enters).await;
    assert_eq!(held, Some(()), "the spawner is gone");
}

/// A silo drains while it offers an item to a subscriber that never answers:
/// the drain ends all the same, and tells that the item is still offered.
///
/// Breaks when a drain waits for an offer for ever, or does not count it.
pub async fn drains_end_despite_a_subscriber_that_never_takes_its_item<H: Harness>(
    binding: H::Binding,
) {
    let mut offering = Offering::to::<H>(binding, PATIENT, None, &[MUTE, NEAR]).await;
    offering.begin().await;
    let drained = offering.drained(DrainConfig::default(), usize::MAX).await;
    assert!(drained.cut_short, "{drained:?}");
    assert_eq!(drained.unfinished, 1, "{drained:?}");
    assert_eq!(count(offering.left, NEAR).await, Ok(3));
}

/// The last attempt to deliver an item fails while the drain of its silo waits
/// for it: the drain is not clean although nothing is left, and the silo hears
/// of the item once.
///
/// Breaks when a drain takes an offer that was given up for one that was taken.
pub async fn drains_tell_of_an_item_given_up_while_they_wait<H: Harness>(binding: H::Binding) {
    let tuning = Tuning {
        delivery_attempts: Capacity::from_const(3),
        ..Tuning::LOOSE
    };
    let mut offering = Offering::to::<H>(binding.clone(), tuning, None, &[MUTE]).await;
    offering.begin().await;
    let drained = offering.drained(DrainConfig::default(), usize::MAX).await;
    assert!(drained.cut_short, "{drained:?}");
    assert_eq!(drained.unfinished, 0, "{drained:?}");
    let mut reports = 0;
    while <H::Binding as Binding>::Channels::try_recv(&mut offering.reports).is_some() {
        reports += 1;
    }
    assert_eq!(reports, 1);
    // Not the instant at which the item was given up.
    binding.sleep(SETTLED).await;
    let again = offering.drained(DrainConfig::default(), usize::MAX).await;
    assert!(again.is_clean(), "a later drain ended {again:?}");
}

/// The last silo of a cluster drains while it offers an item to a subscriber
/// that only it could host: the drain ends, and is not clean.
///
/// Breaks when a drain waits for ever for another silo to join, or takes the
/// item for delivered.
pub async fn drains_of_the_last_silo_tell_of_an_item_under_way<H: Harness>(binding: H::Binding) {
    let gates = (None, None, None, None, None);
    let config = ClusterConfig::default();
    let (last, running, _late) =
        gated_lone_silo::<H>(binding.clone(), PATIENT, config, gates, None);
    advertised(&binding, last).await;
    let listening = ask::<_, CounterApi, _>(last, RELUCTANT, Listen { stream: STREAM }).await;
    assert_eq!(listening, Ok(true));
    tick(last, STREAM, 3).await;
    let drained = running.drain(DrainConfig::default()).await;
    assert!(!drained.is_clean(), "{drained:?}");
    assert_ne!(drained.unfinished, 0, "{drained:?}");
}

/// The window of a drain passes while an item is offered: the drain tells of
/// it, the offer goes on, and once the subscriber took the item, another drain
/// is clean.
///
/// Breaks when a window ends the offer, or when what one drain left keeps the
/// next from being clean.
pub async fn items_a_window_cut_off_are_heard_before_the_next_clean_drain<H: Harness>(
    binding: H::Binding,
) {
    let mut offering = Offering::to::<H>(binding, PATIENT, None, &[RELUCTANT]).await;
    offering.begin().await;
    let window = DrainConfig::builder().window(Some(WINDOW)).build();
    let drained = offering.drained(window, usize::MAX).await;
    assert!(drained.cut_short, "{drained:?}");
    assert_eq!(drained.unfinished, 1, "{drained:?}");
    open(offering.left).await;
    let drained = offering.drained(DrainConfig::default(), usize::MAX).await;
    assert!(drained.is_clean(), "a later drain ended {drained:?}");
    assert_eq!(count(offering.left, RELUCTANT).await, Ok(OPENED + 3));
}

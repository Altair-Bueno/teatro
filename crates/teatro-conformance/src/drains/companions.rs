//! Scenarios for tasks that run beside a silo: when a drain ends them, and
//! every other order in which the two may end.

use alloc::boxed::Box;
use core::pin::Pin;
use core::time::Duration;

use futures_util::future::join;
use futures_util::future::join3;
use teatro_silo::Binding;
use teatro_silo::Boot;
use teatro_silo::Capacity;
use teatro_silo::Channels as _;
use teatro_silo::DrainConfig;
use teatro_silo::HostConfig;
use teatro_silo::Local;
use teatro_silo::Silo;
use teatro_silo::SpawnLocal;
use teatro_silo::cluster::Accompanied;
use teatro_silo::cluster::Companion;
use teatro_silo::cluster::CompanionResult;
use teatro_silo::local;

use super::Kind;
use super::Port;
use super::Quay;
use super::RETIRING;
use super::Receiver;
use super::Sender;
use super::Winch;
use super::cut_short;
use super::drain_fully;
use super::let_go;
use crate::Harness;
use crate::RESPONSE_TIMEOUT;

/// How long a scenario takes to let a lingering task end.
const LINGERS: Duration = RETIRING;

/// What a task beside the silo does.
enum Act<B: Binding> {
    /// Answer pings until the silo drained.
    Serve(Receiver<B, Sender<B, ()>>),
    /// Once the silo drained, end only when released.
    Linger(Receiver<B, ()>),
    /// End at once.
    End(CompanionResult),
}

/// A task beside the silo, which tells the test each time it is asked to end.
struct Mate<B: Binding> {
    act: Act<B>,
    asked: Sender<B, ()>,
}

impl<B: Binding, S: Silo> Companion<S, Local> for Mate<B> {
    fn run(self, silo: Accompanied<S>) -> Pin<Box<dyn Future<Output = CompanionResult>>> {
        Box::pin(async move {
            let Self { act, asked } = self;
            match act {
                Act::Serve(mut pings) => {
                    let serving = async {
                        while let Some(ping) = B::Channels::recv(&mut pings).await {
                            let_go::<B>(&ping);
                        }
                    };
                    if silo.until_drained(serving).await.is_none() {
                        let_go::<B>(&asked);
                    }
                    Ok(())
                }
                Act::Linger(mut released) => {
                    silo.drained().await;
                    let_go::<B>(&asked);
                    let _released_or_gone: Option<()> = B::Channels::recv(&mut released).await;
                    Ok(())
                }
                Act::End(ended) => ended,
            }
        })
    }
}

/// The test's side of a [`Mate`] that serves.
pub(super) struct Pings<B: Binding> {
    pings: Sender<B, Sender<B, ()>>,
    asked: Receiver<B, ()>,
}

impl<B: Binding> Pings<B> {
    /// Whether the task still answers.
    pub(super) async fn answered(&self) -> bool {
        let (ping, mut answer) = B::Channels::channel(Capacity::ONE);
        B::Channels::try_send(&self.pings, ping).is_ok()
            && B::Channels::recv(&mut answer).await.is_some()
    }

    /// Whether the task was asked to end since the last look.
    pub(super) fn asked(&mut self) -> bool {
        B::Channels::try_recv(&mut self.asked).is_some()
    }
}

impl<B: Binding + SpawnLocal> Port<B> {
    /// [`open`](Self::open), with a task beside the silo that does `act`, and
    /// where it tells that it was asked to end.
    fn beside(binding: B, act: Act<B>) -> (Self, Receiver<B, ()>) {
        let (asked, asks) = B::Channels::channel(Capacity::Unbounded);
        let port = Self::hosting(binding, |boot: &mut Boot<Quay<B>>| {
            local::accompany(boot, Mate { act, asked });
            local::pin_all(boot, HostConfig::default(), Winch(None))
        });
        (port, asks)
    }

    /// [`beside`](Self::beside), with a task that answers pings.
    pub(super) fn serving(binding: B) -> (Self, Pings<B>) {
        let (pings, pinged) = B::Channels::channel(Capacity::Unbounded);
        let (port, asked) = Self::beside(binding, Act::Serve(pinged));
        (port, Pings { pings, asked })
    }

    /// [`beside`](Self::beside), with a task that ends only when released.
    fn lingering(binding: B) -> (Self, Lingers<B>) {
        let (release, released) = B::Channels::channel(Capacity::ONE);
        let (port, asked) = Self::beside(binding, Act::Linger(released));
        (port, Lingers { release, asked })
    }
}

/// The test's side of a [`Mate`] that lingers.
struct Lingers<B: Binding> {
    release: Sender<B, ()>,
    asked: Receiver<B, ()>,
}

impl<B: Binding> Lingers<B> {
    /// Let the task end [`LINGERS`] after it was asked to, by this drain or an
    /// earlier one.
    async fn release(&mut self, binding: &B) {
        let asked = B::Channels::recv(&mut self.asked).await;
        assert!(asked.is_some(), "the task ended before it was released");
        binding.sleep(LINGERS).await;
        let_go::<B>(&self.release);
    }
}

/// A drain asks the task beside the silo to end only once the turns it waits
/// for ended, and returns once the task did.
pub async fn drains_end_the_task_beside_their_silo_last<H: Harness>(binding: H::Binding) {
    let (mut port, mut pings) = Port::serving(binding.clone());
    let turn = port.send(Kind::Pinned, 1).await;
    assert_eq!(port.next().await, Some(1));
    join(drain_fully(&port.running), async {
        binding.sleep(RESPONSE_TIMEOUT / 2).await;
        assert!(pings.answered().await, "the task ended before a turn did");
        assert!(!pings.asked(), "the task was to end before a turn did");
        let_go::<H::Binding>(&turn);
    })
    .await;
    assert!(pings.asked(), "nobody asked the task to end");
    assert!(!pings.answered().await, "the task goes on");
}

/// A drain waits until the task beside the silo ended.
pub async fn drains_wait_for_the_task_beside_their_silo<H: Harness>(binding: H::Binding) {
    let (port, mut lingers) = Port::lingering(binding.clone());
    let began = binding.now();
    let (took, ()) = join(
        async {
            drain_fully(&port.running).await;
            binding.now().saturating_sub(began)
        },
        lingers.release(&binding),
    )
    .await;
    assert!(took >= LINGERS, "the drain took {took:?}");
}

/// A task beside the silo that does not end holds a drain up for its window,
/// or for a response timeout without one, and the next drain waits for it
/// again.
pub async fn drains_wait_no_longer_than_they_may_for_a_task<H: Harness>(binding: H::Binding) {
    let without = (None, RESPONSE_TIMEOUT);
    for (window, bound) in [without, (Some(RETIRING), RETIRING)] {
        let (port, mut lingers) = Port::lingering(binding.clone());
        let began = binding.now();
        let drained = port.running.drain(DrainConfig { window }).await;
        let took = binding.now().saturating_sub(began);
        assert_eq!(drained, cut_short(0), "window {window:?}");
        assert!(took >= bound, "window {window:?}: the drain took {took:?}");
        // The task is asked once, so it says so to the first drain alone.
        join(drain_fully(&port.running), lingers.release(&binding)).await;
    }
}

/// A drain after the one that ended the task beside the silo has nothing to
/// wait for, and asks nothing of it.
pub async fn second_drains_find_the_task_beside_their_silo_ended<H: Harness>(binding: H::Binding) {
    let (port, mut pings) = Port::serving(binding);
    drain_fully(&port.running).await;
    assert!(pings.asked(), "nobody asked the task to end");
    drain_fully(&port.running).await;
    assert!(!pings.asked(), "the task was asked twice");
}

/// Of two drains at once, each waits until the task beside the silo ended.
pub async fn drains_at_once_all_wait_for_the_task_beside_their_silo<H: Harness>(
    binding: H::Binding,
) {
    let (port, mut lingers) = Port::lingering(binding.clone());
    let began = binding.now();
    let drain = || async {
        drain_fully(&port.running).await;
        binding.now().saturating_sub(began)
    };
    let (first, second, ()) = join3(drain(), drain(), lingers.release(&binding)).await;
    for took in [first, second] {
        assert!(took >= LINGERS, "a drain took {took:?}");
    }
}

/// A task beside the silo that ended before the drain, well or with an error,
/// does not hold it up.
pub async fn tasks_that_ended_hold_no_drain_up<H: Harness>(binding: H::Binding) {
    for ended in [Ok(()), Err("gone".into())] {
        let (port, mut asked) = Port::beside(binding.clone(), Act::End(ended));
        let gone = <H::Binding as Binding>::Channels::recv(&mut asked).await;
        assert_eq!(gone, None, "the task was asked to end");
        drain_fully(&port.running).await;
    }
}

/// A drain that is cut short while a turn runs leaves the task beside the silo
/// running, as the turn may await replies that come through it. The next
/// drain that ends in time ends it.
pub async fn drains_cut_short_leave_the_task_beside_their_silo<H: Harness>(binding: H::Binding) {
    let (mut port, mut pings) = Port::serving(binding);
    let turn = port.send(Kind::Pinned, 1).await;
    assert_eq!(port.next().await, Some(1));
    let window = DrainConfig::builder().window(Some(RETIRING)).build();
    assert_eq!(port.running.drain(window).await, cut_short(1));
    assert!(pings.answered().await, "the drain ended the task");
    assert!(!pings.asked(), "the drain asked the task to end");
    let_go::<H::Binding>(&turn);
    drain_fully(&port.running).await;
    assert!(pings.asked(), "nobody asked the task to end");
    assert!(!pings.answered().await, "the task goes on");
}

/// A stop drops the task beside the silo that its cut-short drain left
/// running, without asking it to end.
pub async fn stops_drop_the_task_beside_their_silo_unasked<H: Harness>(binding: H::Binding) {
    let (mut port, mut pings) = Port::serving(binding);
    let _turn = port.send(Kind::Pinned, 1).await;
    assert_eq!(port.next().await, Some(1));
    let window = DrainConfig::builder().window(Some(RETIRING)).build();
    let drained = port.running.stop(window).await;
    assert!(drained.cut_short, "the stop ended {drained:?}");
    assert!(!pings.answered().await, "the task goes on");
    assert!(!pings.asked(), "the stop asked the task to end");
}

/// Neither a fence nor dropping the handle of the silo ends the task beside
/// it.
pub async fn tasks_beside_a_silo_that_is_not_drained_go_on<H: Harness>(binding: H::Binding) {
    let (port, pings) = Port::serving(binding.clone());
    port.running.fencer().fence();
    assert!(pings.answered().await, "a fence ended the task");
    drop(port);
    binding.sleep(RETIRING).await;
    assert!(pings.answered().await, "dropping the handle ended the task");
}

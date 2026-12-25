//! Offering an item until it is taken, and handing tasks to the silo's
//! spawner.

use alloc::boxed::Box;
use core::future::Future;
use core::time::Duration;

use teatro::CallError;
use teatro::GrainInterface;
use teatro::Message;
use teatro::Refusal;
use teatro::runtime::Fingerprint;
use teatro::system::Spawn as Run;
use teatro::system::SpawnApi;
use teatro::system::Wanted;

use crate::binding::Binding as _;
use crate::binding::Route;
use crate::binding::SendTask;
use crate::binding::Silo;
use crate::cluster::Loss;
use crate::config::SiloConfig;
use crate::context::Called;
use crate::delivery::Delivery as Sending;
use crate::delivery::report;
use crate::flavor::Carries;
use crate::flavor::Flavor;
use crate::flavor::Job;
use crate::flavor::Makes;
use crate::flavor::Shared;
use crate::flavor::SharedSilo;
use crate::handle::SiloHandle;
use crate::host::ChannelsOf;
use crate::host::Done;
use crate::host::Envelope;
use crate::host::Mail;
use crate::pace::Pace;
use crate::spawner::Underway;

/// The grain and the message of a delivery: the fingerprint and version of
/// the grain's interface, and the fingerprint of the message.
pub(super) type Addressee = (Fingerprint, u16, Fingerprint);

/// The [`Addressee`] of message `M` to a grain of `J`.
pub(super) fn addressee<J: GrainInterface, M: Message>() -> Addressee {
    (
        Fingerprint::interface::<J>(),
        J::VERSION,
        Fingerprint::message::<M>(),
    )
}

/// Wait for the reply to an attempt to deliver an item: [`Loss::Lost`] when
/// none came, as the grain may have taken it.
pub(super) async fn confirmed<S: Silo, R: 'static>(
    silo: &SiloHandle<S>,
    asked: Called<S, R>,
) -> Result<(), Loss> {
    match asked.reply(silo).await {
        Ok(_reply) => Ok(()),
        Err(CallError::Refused(Refusal::Full)) => Err(Loss::Full),
        Err(CallError::Refused(Refusal::Other)) => Err(Loss::Refused),
        Err(CallError::NoReply) => Err(Loss::Lost),
    }
}

/// Offer an item with `offer` until it is taken or the delivery attempts of
/// `config` run out, waiting longer after each failure.
///
/// # Errors
///
/// [`Loss::Lost`] when any attempt may have delivered the item, and why the
/// last one did not otherwise.
async fn retry<W: Future<Output = ()>, F: Future<Output = Result<(), Loss>>>(
    config: &SiloConfig,
    seed: u64,
    mut sleep: impl FnMut(Duration) -> W,
    mut offer: impl FnMut() -> F,
) -> Result<(), Loss> {
    let limit = config.delivery_attempts.limit();
    let mut pace = Pace::new(
        config.delivery_retry_every,
        config.delivery_retry_max,
        config.delivery_retry_jitter,
        seed,
    );
    let mut attempts: usize = 1;
    let mut lost = false;
    while let Err(loss) = offer().await {
        lost |= loss == Loss::Lost;
        if limit.is_some_and(|limit| attempts >= limit) {
            return Err(if lost { Loss::Lost } else { loss });
        }
        attempts = attempts.saturating_add(1);
        sleep(pace.wait()).await;
    }
    Ok(())
}

/// A flavour `F` whose tasks the spawner of a silo `S` takes.
pub(super) trait Starts<S: Silo>: Flavor {
    /// Hand `task`, which offers an item and says whether it was taken, to the
    /// silo's spawner, waiting `timeout` for room in its mailbox, or without
    /// limit when `None`. The silo's drains wait for the task from then on, and
    /// `ends` is dropped once it ended. Hands `task` back when there is no
    /// room.
    fn spawn(
        silo: &SiloHandle<S>,
        timeout: Option<Duration>,
        task: Self::Boxed<bool>,
        ends: Option<Done<S>>,
    ) -> impl Future<Output = Result<(), Self::Boxed<bool>>>;

    /// Hand `task`, which passes an item on to the grain of `to`, to the
    /// silo's spawner, and report the item lost to it when there is no room.
    fn pass_on(
        silo: &SiloHandle<S>,
        to: Addressee,
        task: Self::Boxed<bool>,
    ) -> impl Future<Output = ()> {
        let spawned = Self::spawn(silo, silo.config().spawn_timeout, task, None);
        async move {
            if spawned.await.is_err() {
                report(silo, to, Loss::Refused, None);
            }
        }
    }
}

/// The task running `task`, which says whether an item was taken, for the
/// silo's drains to wait for.
struct Counted<F: Flavor, S: Silo> {
    task: F::Boxed<bool>,
    underway: Underway<S>,
    ends: Option<Done<S>>,
}

impl<F: Flavor, S: Silo> Job<F> for Counted<F, S> {
    type Output = ();

    async fn run(self) {
        let Self {
            task,
            underway,
            ends,
        } = self;
        if task.await {
            underway.left();
        } else {
            drop(underway);
        }
        // Whoever waits for this ends after the drains can tell of a loss.
        drop(ends);
    }
}

impl<S: SharedSilo> Makes<Counted<Self, S>> for Shared {
    fn task(job: Counted<Self, S>) -> SendTask {
        Box::pin(Job::<Self>::run(job))
    }
}

/// What the spawner of `S` reads, for tasks of flavour `F`.
type Spawning<F, S> =
    Envelope<SpawnApi<<F as Flavor>::Boxed<()>>, S, Mail<SpawnApi<<F as Flavor>::Boxed<()>>, S>>;

impl<F, S> Starts<S> for F
where
    F: Flavor + Carries<Spawning<F, S>, ChannelsOf<S>> + Makes<Counted<F, S>>,
    S: Route<SpawnApi<F::Boxed<()>>>,
{
    fn spawn(
        silo: &SiloHandle<S>,
        timeout: Option<Duration>,
        task: F::Boxed<bool>,
        ends: Option<Done<S>>,
    ) -> impl Future<Output = Result<(), F::Boxed<bool>>> {
        let spawner = <S as Route<SpawnApi<F::Boxed<()>>>>::host(silo)
            .mailbox(silo, &())
            .cloned();
        async move {
            let Some(spawner) = spawner else {
                return Err(task);
            };
            Sending::<F>::offer_for(silo, spawner, timeout, task, |task| {
                let (underway, ended) = Underway::new(silo, Wanted::Reply);
                let task = F::task(Counted {
                    task,
                    underway,
                    ends,
                });
                Envelope::internal((), Run(task).into())
                    .outlasted_by(ended)
                    .into_mailbox()
            })
            .await
        }
    }
}

/// Offer an item to the grain of `to` with `offer` until it is taken or the
/// silo's delivery attempts run out, then give it up. Whether it was taken.
pub(super) async fn insist<S, W>(
    silo: &SiloHandle<S>,
    to: Addressee,
    offer: impl FnMut() -> W,
) -> bool
where
    S: Silo,
    W: Future<Output = Result<(), Loss>>,
{
    let now = silo.binding().now().as_nanos();
    let now = u64::try_from(now).unwrap_or(u64::MAX);
    let seed = silo.network().map_or(0, |network| {
        network.seed.mix(crate::seed::Domain::Pace, &[now])
    });
    let sleep = |wait| silo.binding().sleep(wait);
    match retry(silo.config(), seed, sleep, offer).await {
        Ok(()) => true,
        Err(loss) => {
            report(silo, to, loss, None);
            false
        }
    }
}

#[cfg(test)]
mod tests {
    use alloc::vec::Vec;
    use core::future::ready;
    use core::time::Duration;

    use futures_util::FutureExt as _;

    use super::retry;
    use crate::binding::Capacity;
    use crate::cluster::Loss;
    use crate::config::SiloConfig;

    const EVERY: Duration = Duration::from_millis(100);
    const MAX: Duration = Duration::from_millis(350);

    fn config(attempts: usize, jitter: bool) -> SiloConfig {
        SiloConfig::builder()
            .delivery_attempts(Capacity::from_const(attempts))
            .delivery_retry_every(EVERY)
            .delivery_retry_max(MAX)
            .delivery_retry_jitter(jitter)
            .build()
    }

    fn waits(config: &SiloConfig, taken_on: usize) -> Vec<Duration> {
        let mut waits = Vec::new();
        let mut offers = 0;
        let _given_up = retry(
            config,
            7,
            |wait| {
                waits.push(wait);
                ready(())
            },
            || {
                offers += 1;
                ready(if offers == taken_on {
                    Ok(())
                } else {
                    Err(Loss::Refused)
                })
            },
        )
        .now_or_never()
        .unwrap();
        waits
    }

    /// Why an item is given up whose attempts fail for `losses`.
    fn given_up(losses: &[Loss]) -> Result<(), Loss> {
        let mut losses = losses.iter();
        let config = config(losses.len(), false);
        let offer = || ready(losses.next().map_or(Ok(()), |loss| Err(*loss)));
        retry(&config, 7, |_wait| ready(()), offer)
            .now_or_never()
            .unwrap()
    }

    #[test]
    fn an_item_that_may_have_arrived_once_is_lost() {
        let losses = [Loss::Refused, Loss::Lost, Loss::Unserved];
        assert_eq!(given_up(&losses), Err(Loss::Lost));
    }

    #[test]
    fn an_item_that_never_arrived_is_given_up_for_its_last_failure() {
        let losses = [Loss::Unserved, Loss::Unreachable, Loss::Refused];
        assert_eq!(given_up(&losses), Err(Loss::Refused));
    }

    #[test]
    fn waits_double_up_to_the_maximum() {
        let waits = waits(&config(8, false), 8);
        assert_eq!(waits.len(), 7);
        assert_eq!(waits[0], EVERY);
        assert!(waits[1].abs_diff(EVERY * 2) < Duration::from_millis(1));
        assert!(waits[2..].iter().all(|wait| *wait == MAX), "{waits:?}");
    }

    #[test]
    fn an_item_taken_at_once_waits_for_nothing() {
        assert_eq!(waits(&config(8, true), 1).len(), 0);
    }

    #[test]
    fn every_item_starts_over_from_the_shortest_wait() {
        let config = config(8, false);
        for _item in 0..2 {
            assert_eq!(waits(&config, 5)[0], EVERY);
        }
    }

    #[test]
    fn jitter_only_stretches_waits() {
        let waits = waits(&config(8, true), 8);
        for (wait, expected) in waits
            .iter()
            .zip([EVERY, EVERY * 2, MAX, MAX, MAX, MAX, MAX])
        {
            assert!(*wait >= expected && *wait < expected * 2, "{wait:?}");
        }
    }

    #[test]
    fn the_attempts_limit_gives_up_without_a_last_wait() {
        assert_eq!(waits(&config(3, false), usize::MAX).len(), 2);
    }
}

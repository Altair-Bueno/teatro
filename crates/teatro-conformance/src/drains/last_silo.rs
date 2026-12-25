//! What the drains of the last silos of a cluster do with the outcomes of
//! calls made with `call_into`.

use core::time::Duration;

use futures_util::future::join;
use teatro::GrainId;
use teatro::LocalCallInto;
use teatro::Outcome;
use teatro_silo::Binding;
use teatro_silo::Client;
use teatro_silo::ClusterConfig;
use teatro_silo::DrainConfig;
use teatro_silo::SpawnLocal;

use crate::Add;
use crate::CounterApi;
use crate::Harness;
use crate::Kit;
use crate::LastReport;
use crate::Leases;
use crate::RESPONSE_TIMEOUT;
use crate::Reported;
use crate::Slow;
use crate::advertised;
use crate::ask;
use crate::count;
use crate::directory;
use crate::drain_fully;
use crate::eventually;
use crate::lone_silo;
use crate::report_of;
use crate::started;
use crate::told_of_a_drain;

impl Outcome<Slow> for Reported {
    type Context = u32;
}

/// The counter that hears of the call, and the one that is called.
const HEARS: u32 = 801;
const CALLED: u32 = 811;

/// What the counter called had counted.
const ANSWER: u32 = 7;

/// How long the call runs, so that the drain begins meanwhile.
const TAKES: Duration = RESPONSE_TIMEOUT.checked_div(2).unwrap();

fn config() -> ClusterConfig {
    ClusterConfig::builder()
        .fenced_retry(Duration::from_millis(20))
        .build()
}

/// Call counter `called`, active on the silo of `client`, the outcome going to
/// counter `to`.
async fn call<B: Binding + SpawnLocal>(mut client: Client<Kit<B>>, called: u32, to: u32) {
    let counted = ask::<_, CounterApi, _>(client, called, Add(ANSWER)).await;
    assert_eq!(counted, Ok(ANSWER));
    let sent = LocalCallInto::<CounterApi, Slow, CounterApi, Reported>::call_into(
        &mut client,
        &GrainId::new(called),
        Slow { duration: TAKES },
        &GrainId::new(to),
        called,
    )
    .await;
    assert!(sent.is_ok(), "the counter took no call: {sent:?}");
}

/// The drain of the only silo of a cluster hands the outcome of a call that
/// still ran as it began to a grain that retired meanwhile, and to one
/// that was never active. The grain saves the turn, and the silo leaves the
/// cluster.
pub async fn last_silos_hand_outcomes_to_their_grains<H: Harness>(binding: H::Binding) {
    for retired in [true, false] {
        let (client, running, _late) = lone_silo::<H>(binding.clone(), false, config());
        advertised(&binding, client).await;
        if retired {
            assert_eq!(count(client, HEARS).await, Ok(0));
        }
        call(client, CALLED, HEARS).await;
        drain_fully(&running).await;
        assert_eq!(report_of(client, HEARS).await, Some(Ok(ANSWER)));
        assert_eq!(directory(client, Leases).await, Ok(0));
    }
}

/// So do the last two silos of a cluster that drain at once, each for a grain
/// that lived on the other.
pub async fn last_silos_that_drain_at_once_hand_over_outcomes<H: Harness>(binding: H::Binding) {
    let (right, running, late) = lone_silo::<H>(binding.clone(), false, config());
    advertised(&binding, right).await;
    let left = Client::new(late.silo);
    let left_running = started(late.boot.start(late.silo));
    Kit::read(late.silo, late.frames, None);
    let joined = eventually(&binding, || async {
        directory(right, Leases).await == Ok(2)
    });
    assert!(joined.await, "the other silo never joined");
    let (on_left, on_right) = (HEARS, HEARS + 1);
    assert_eq!(count(left, on_left).await, Ok(0));
    assert_eq!(count(right, on_right).await, Ok(0));
    call(right, CALLED, on_left).await;
    call(left, CALLED + 1, on_right).await;
    join(drain_fully(&running), drain_fully(&left_running)).await;
    for grain in [on_left, on_right] {
        assert_eq!(report_of(right, grain).await, Some(Ok(ANSWER)), "{grain}");
    }
    assert_eq!(directory(right, Leases).await, Ok(0));
}

/// Once another silo joins a cluster whose last one drains, the outcome goes
/// to that one, which runs the grain.
pub async fn silos_joining_as_the_last_one_drains_take_its_outcomes<H: Harness>(
    binding: H::Binding,
) {
    let (right, running, late) = lone_silo::<H>(binding.clone(), false, config());
    advertised(&binding, right).await;
    assert_eq!(count(right, HEARS).await, Ok(0));
    call(right, CALLED, HEARS).await;
    let joins = async {
        told_of_a_drain(&binding, right).await;
        let left = late.join();
        advertised(&binding, left).await;
        let heard = eventually(&binding, || async {
            ask::<_, CounterApi, _>(left, HEARS, LastReport).await == Ok(Some(Ok(ANSWER)))
        });
        assert!(heard.await, "the counter never heard of the call");
    };
    join(drain_fully(&running), joins).await;
}

/// The last silo of a cluster gives up an outcome that comes once the window
/// of its drain passed: the drain says that it was cut short, and the grain
/// is not activated.
pub async fn last_silos_give_up_outcomes_past_their_window<H: Harness>(binding: H::Binding) {
    let (client, running, _late) = lone_silo::<H>(binding.clone(), false, config());
    advertised(&binding, client).await;
    call(client, CALLED, HEARS).await;
    let window = DrainConfig::builder().window(Some(Duration::ZERO)).build();
    assert!(running.drain(window).await.cut_short);
    binding.sleep(RESPONSE_TIMEOUT.saturating_mul(2)).await;
    assert_eq!(report_of(client, HEARS).await, None);
}

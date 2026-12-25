//! Messages between the grains of one silo.

use core::time::Duration;

use futures_util::future::join_all;
use teatro::CallError;
use teatro::GrainId;
use teatro::Refusal;
use teatro::Undelivered;
use teatro::system::Publish;
use teatro::system::TopicApi;
use teatro_silo::Binding;
use teatro_silo::Client;
use teatro_silo::Silo as _;
use teatro_silo::SpawnLocal;

use crate::Activations;
use crate::Add;
use crate::BUS;
use crate::CounterApi;
use crate::EchoApi;
use crate::Get;
use crate::Kit;
use crate::LastReport;
use crate::Measure;
use crate::MeterApi;
use crate::Mutate;
use crate::NobodyApi;
use crate::Poke;
use crate::Survey;
use crate::Ticks;
use crate::Total;
use crate::UNREADABLE;
use crate::Visit;
use crate::WorkerApi;
use crate::ask;
use crate::count;

/// One-way messages reach their target.
pub async fn one_way_messages_arrive<B: Binding + SpawnLocal>(binding: B) {
    let silo = Kit::start(binding, None);
    let client = Client::new(silo);
    assert_eq!(
        ask::<B, CounterApi, _>(client, 1, Poke { other: 2 }).await,
        Ok(())
    );
    silo.binding().sleep(Duration::from_millis(50)).await;
    assert_eq!(count(client, 2).await, Ok(1));
}

/// A reference to a grain calls it, hands a request over and posts one way,
/// from outside any grain and from a turn.
pub async fn references_reach_their_grain<B: Binding + SpawnLocal>(binding: B) {
    let silo = Kit::start(binding, None);
    let client = Client::new(silo);
    let mut counter = client.grain::<CounterApi>(1_u32);
    assert_eq!(counter.add(Add(2)).await, Ok(2), "the call");
    let requested = match counter.request(Add(3)).await {
        Ok(reply) => reply.await,
        Err(undelivered) => Err(undelivered.error()),
    };
    assert_eq!(requested, Ok(5), "the request");
    assert_eq!(counter.post(Add(4)).await, Ok(()), "the one-way message");
    silo.binding().sleep(Duration::from_millis(50)).await;
    assert_eq!(counter.get().await, Ok(9), "all three ran");
    let visit = Visit {
        to: 1,
        n: 1,
        bus: BUS,
    };
    assert_eq!(
        ask::<B, EchoApi, _>(client, 1, visit).await,
        Ok(Ok((10, BUS * 10))),
        "the calls of a turn"
    );
}

/// A call through a reference that teatro takes no charge of ends with the
/// error it was handed back with, in a turn too.
pub async fn references_report_calls_handed_back<B: Binding + SpawnLocal>(binding: B) {
    let client = Client::new(Kit::start(binding, None));
    let mut nobody = client.grain::<NobodyApi>(1_u32);
    assert_eq!(
        nobody.get(Get).await,
        Err(CallError::Refused(Refusal::Other))
    );
    let handed_back = Err(Undelivered::new(Get, CallError::Refused(Refusal::Other)));
    assert_eq!(nobody.request(Get).await.map(drop), handed_back);
    assert_eq!(nobody.post(Get).await, handed_back);
    let visit = Visit {
        to: 1,
        n: 1,
        bus: BUS + 1,
    };
    assert_eq!(
        ask::<B, EchoApi, _>(client, 1, visit).await,
        Ok(Err(CallError::Refused(Refusal::Other))),
        "a capability the silo lacks"
    );
}

/// The outcome of a call made with `call_into` arrives as a message, and so
/// does its failure.
pub async fn outcomes_arrive_as_messages<B: Binding + SpawnLocal>(binding: B) {
    let silo = Kit::start(binding, None);
    let client = Client::new(silo);
    assert_eq!(ask::<B, CounterApi, _>(client, 2, Add(4)).await, Ok(4));
    assert_eq!(
        ask::<B, CounterApi, _>(client, 1, Survey { other: 2 }).await,
        Ok(())
    );
    silo.binding().sleep(Duration::from_millis(50)).await;
    assert_eq!(
        ask::<B, CounterApi, _>(client, 1, LastReport).await,
        Ok(Some(Ok(4)))
    );
    assert_eq!(
        ask::<B, CounterApi, _>(client, 1, Survey { other: UNREADABLE }).await,
        Ok(())
    );
    silo.binding().sleep(Duration::from_millis(50)).await;
    assert_eq!(
        ask::<B, CounterApi, _>(client, 1, LastReport).await,
        Ok(Some(Err(CallError::Refused(Refusal::Other))))
    );
}

/// Publish `item` on stream `stream` of [`Ticks`] through `client`.
pub(crate) async fn tick<B: Binding>(client: Client<Kit<B>>, stream: u32, item: u32) {
    let published = match client
        .request_local(&GrainId::<TopicApi<Ticks>>::new(stream), Publish(item))
        .await
    {
        Ok(awaiting) => awaiting.reply().await,
        Err(_) => Err(CallError::Refused(Refusal::Other)),
    };
    assert_eq!(published, Ok(()), "the item was refused");
}

/// A stateless worker answers reads, awaiting other grains, and refuses
/// writes.
pub async fn stateless_workers_only_read<B: Binding + SpawnLocal>(binding: B) {
    let client = Client::new(Kit::start(binding, None));
    assert_eq!(ask::<B, CounterApi, _>(client, 3, Add(9)).await, Ok(9));
    assert_eq!(ask::<B, WorkerApi, _>(client, 3, Total).await, Ok(9));
    assert_eq!(
        ask::<B, WorkerApi, _>(client, 3, Mutate).await,
        Err(CallError::Refused(Refusal::Other))
    );
}

/// A grain placed next to a capability reaches the one sharing its key.
pub async fn colocated_capabilities_share_the_key<B: Binding + SpawnLocal>(binding: B) {
    let client = Client::new(Kit::start(binding, None));
    assert_eq!(
        ask::<B, MeterApi, _>(client, BUS, Measure).await,
        Ok(BUS * 10)
    );
}

/// A grain placed next to a capability the silo does not pin for its key is
/// never activated here: its messages are handed back.
pub async fn grains_are_only_activated_where_placement_allows<B: Binding + SpawnLocal>(binding: B) {
    let client = Client::new(Kit::start(binding, None));
    let undelivered = client
        .post_local(&GrainId::<MeterApi>::new(BUS + 1), Measure)
        .await;
    assert_eq!(undelivered.map_err(Undelivered::into_message), Err(Measure));
}

/// A message for an interface nobody hosts is handed back.
pub async fn unhosted_interfaces_hand_messages_back<B: Binding + SpawnLocal>(binding: B) {
    let client = Client::new(Kit::start(binding, None));
    let undelivered = client.post_local(&GrainId::<NobodyApi>::new(1), Get).await;
    assert_eq!(undelivered.map_err(Undelivered::into_message), Err(Get));
}

/// Activations retiring between bursts of writes lose no request and never
/// run twice at once: a second activation would conflict on save and
/// answer no reply.
pub async fn retiring_activations_lose_no_requests<B: Binding + SpawnLocal>(binding: B) {
    const BURST: u32 = 5;
    const ROUNDS: u32 = 20;
    let silo = Kit::start(binding, Some(Duration::from_millis(5)));
    let client = Client::new(silo);
    for round in 0..ROUNDS {
        let burst = join_all((0..BURST).map(|_| ask::<B, CounterApi, _>(client, 1, Add(1))));
        for reply in burst.await {
            assert!(reply.is_ok(), "round {round}: {reply:?}");
        }
        let pause = Duration::from_millis(u64::from(round % 4) * 3);
        silo.binding().sleep(pause).await;
    }
    assert_eq!(count(client, 1).await, Ok(BURST * ROUNDS));
    let activations = ask::<B, CounterApi, _>(client, 1, Activations).await;
    assert!(
        activations.is_ok_and(|n| n > 1),
        "activations retired: {activations:?}"
    );
}

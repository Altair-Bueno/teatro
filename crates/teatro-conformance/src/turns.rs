//! Scenarios for reads that share a turn and pools of members.

use alloc::vec::Vec;
use core::pin::pin;
use core::time::Duration;

use futures_util::future::Either;
use futures_util::future::join;
use futures_util::future::join_all;
use futures_util::future::select;
use teatro::CallError;
use teatro::GrainId;
use teatro::Refusal;
use teatro::runtime::Fingerprint;
use teatro::system::Kind;
use teatro_silo::Binding;
use teatro_silo::Capacity;
use teatro_silo::Channels;
use teatro_silo::Client;
use teatro_silo::Loss;
use teatro_silo::Silo as _;
use teatro_silo::SiloHandle;
use teatro_silo::SpawnLocal;

use crate::Add;
use crate::Count;
use crate::CounterApi;
use crate::EchoApi;
use crate::FlakyPoolApi;
use crate::Gate;
use crate::Kit;
use crate::MEMBERS;
use crate::Name;
use crate::POOL;
use crate::Ping;
use crate::PoolApi;
use crate::RESPONSE_TIMEOUT;
use crate::Refuse;
use crate::SETTLE;
use crate::SWITCH;
use crate::Slow;
use crate::Wait;
use crate::ask;
use crate::count;
use crate::lone_hearing;
use crate::told;

/// Read turns run alongside each other.
pub async fn reads_interleave<B: Binding + SpawnLocal>(binding: B) {
    let silo = Kit::start(binding, None);
    let client = &Client::new(&silo);
    assert_eq!(count(client, 1).await, Ok(0));
    let slow = ask::<B, CounterApi, _>(
        client,
        1,
        Slow {
            duration: Duration::from_millis(300),
        },
    );
    let fast = async {
        silo.binding().sleep(Duration::from_millis(20)).await;
        let started = silo.binding().now();
        let reply = count(client, 1).await;
        (reply, silo.binding().now().saturating_sub(started))
    };
    let (slow, (fast, waited)) = join(slow, fast).await;
    assert_eq!(slow, Ok(0));
    assert_eq!(fast, Ok(0));
    assert!(
        waited < Duration::from_millis(200),
        "read waited {waited:?}"
    );
}

/// A read that arrives after the first of a batch has ended still runs
/// alongside the reads that joined it, and a write waits for all of them.
pub async fn reads_join_a_batch_until_a_write<B: Binding + SpawnLocal>(binding: B) {
    let silo = Kit::start(binding, None);
    let client = &Client::new(&silo);
    assert_eq!(count(client, 1).await, Ok(0));
    let binding = silo.binding();
    let slow = |after, duration| async move {
        binding.sleep(Duration::from_millis(after)).await;
        let duration = Duration::from_millis(duration);
        ask::<B, CounterApi, _>(client, 1, Slow { duration }).await
    };
    let late = async {
        silo.binding().sleep(Duration::from_millis(80)).await;
        let started = silo.binding().now();
        let reply = count(client, 1).await;
        (reply, silo.binding().now().saturating_sub(started))
    };
    let write = async {
        silo.binding().sleep(Duration::from_millis(100)).await;
        ask::<B, CounterApi, _>(client, 1, Add(1)).await
    };
    let ((short, long), ((late, waited), write)) =
        join(join(slow(0, 40), slow(10, 300)), join(late, write)).await;
    assert_eq!((short, long, late, write), (Ok(0), Ok(0), Ok(0), Ok(1)));
    assert!(
        waited < Duration::from_millis(150),
        "read waited {waited:?}"
    );
}

/// A grain pinned for every key knows in each read turn which grain it is
/// asked as, whatever the turns running alongside.
pub async fn overlapping_reads_know_their_grain<B: Binding + SpawnLocal>(binding: B) {
    let client = &Client::new(&Kit::start(binding, None));
    let name = |key, after| {
        ask::<B, EchoApi, _>(
            client,
            key,
            Name {
                after: Duration::from_millis(after),
            },
        )
    };
    let (slow, fast) = join(name(1, 60), name(2, 20)).await;
    assert_eq!((slow, fast), (Ok(1), Ok(2)));
}

/// The next value on `receiver`, unless none comes within `wait`.
pub(crate) async fn recv_within<B: Binding, T: 'static>(
    binding: &B,
    receiver: &mut <B::Channels as Channels>::Receiver<T>,
    wait: Duration,
) -> Option<T> {
    let next = pin!(B::Channels::recv(receiver));
    match select(next, pin!(binding.sleep(wait))).await {
        Either::Left((next, _)) => next,
        Either::Right(((), _)) => None,
    }
}

/// The next request a member of `silo`'s pool reports it started, within
/// the response timeout.
pub(crate) async fn next_start<B: Binding>(
    silo: &SiloHandle<Kit<B>>,
    starts: &mut <B::Channels as Channels>::Receiver<usize>,
) -> usize {
    let started = recv_within(silo.binding(), starts, RESPONSE_TIMEOUT).await;
    assert!(started.is_some(), "no request started in time");
    let Some(request) = started else {
        unreachable!("asserted above");
    };
    request
}

/// A pool takes as many requests at once as it may have members, starting
/// a member for each, and queues the rest until one is free, which takes
/// the next request without starting again.
pub async fn pools_take_one_request_per_member<B: Binding + SpawnLocal>(binding: B) {
    let silo = Kit::start(binding, None);
    let client = &Client::new(&silo);
    let (started, mut starts) = B::Channels::channel::<usize>(Capacity::Unbounded);
    let mut releases = Vec::new();
    let waits = (0..=MEMBERS.get())
        .map(|request| {
            let (release, gate) = B::Channels::channel::<()>(Capacity::ONE);
            releases.push(release);
            let gate = Gate::new::<B>(started.clone(), gate);
            ask::<B, PoolApi, _>(client, POOL, Wait { request, gate })
        })
        .collect::<Vec<_>>();
    let steer = async {
        let mut running = Vec::new();
        for _ in 0..MEMBERS.get() {
            running.push(next_start(&silo, &mut starts).await);
        }
        silo.binding().sleep(SETTLE).await;
        assert!(
            B::Channels::try_recv(&mut starts).is_none(),
            "a request started while every member was busy"
        );
        let _released = B::Channels::try_send(&releases[running[0]], ());
        let last = next_start(&silo, &mut starts).await;
        assert!(!running.contains(&last), "a request started twice");
        for request in running.iter().skip(1).chain([&last]) {
            let _released = B::Channels::try_send(&releases[*request], ());
        }
    };
    let (turns, ()) = join(join_all(waits), steer).await;
    let mut turns: Vec<_> = turns.into_iter().map(Result::ok).collect();
    turns.sort_unstable();
    let mut expected: Vec<_> = (0..MEMBERS.get()).map(|_| Some(1)).collect();
    expected.push(Some(2));
    assert_eq!(turns, expected);
}

/// A member whose turn fails answers no reply and stays in its pool, with
/// what it holds.
pub async fn pool_members_outlast_failed_turns<B: Binding + SpawnLocal>(binding: B) {
    let client = &Client::new(&Kit::start(binding, None));
    assert_eq!(
        ask::<B, PoolApi, _>(client, POOL, Refuse).await,
        Err(CallError::NoReply)
    );
    assert_eq!(
        ask::<B, PoolApi, _>(client, POOL, Refuse).await,
        Err(CallError::NoReply)
    );
    assert_eq!(ask::<B, PoolApi, _>(client, POOL, Count).await, Ok(3));
}

/// A member that fails to start refuses the request that started it, of
/// which no turn ran, and leaves its place free, so the next request starts
/// another.
pub async fn pools_start_members_again_after_failed_starts<B: Binding + SpawnLocal>(binding: B) {
    let client = &Client::new(&Kit::start(binding, None));
    let ping = || ask::<B, FlakyPoolApi, _>(client, POOL, Ping);
    for _ in 0..=MEMBERS.get() {
        assert_eq!(ping().await, Err(CallError::Refused(Refusal::Other)));
    }
    assert_eq!(ask::<B, CounterApi, _>(client, SWITCH, Add(1)).await, Ok(1));
    assert_eq!(ping().await, Ok(()));
}

/// A silo tells once of a one-way message to a pool whose member for it
/// failed to start.
pub async fn lone_silos_hear_of_messages_no_pool_member_started_for<B: Binding + SpawnLocal>(
    binding: B,
) {
    let (silo, mut hearing) = lone_hearing(binding);
    let client = &Client::new(&silo);
    let pool = GrainId::<FlakyPoolApi>::new(POOL);
    assert!(client.post_local(&pool, Ping).await.is_ok());
    let lost = told(silo.binding(), &mut hearing).await;
    assert_eq!(
        lost.header.interface,
        Fingerprint::interface::<FlakyPoolApi>()
    );
    assert_eq!(lost.header.kind, Kind::Send);
    assert_eq!(lost.loss, Loss::Refused);
    silo.binding().sleep(SETTLE).await;
    assert!(<B::Channels as Channels>::try_recv(&mut hearing).is_none());
}

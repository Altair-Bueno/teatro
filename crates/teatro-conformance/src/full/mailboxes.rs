//! Full mailboxes, activators and spawners of one silo.

use alloc::boxed::Box;
use alloc::vec::Vec;
use core::future::Future as _;
use core::pin::pin;
use core::task::Context;
use core::task::Poll;
use core::task::Waker;
use core::time::Duration;

use futures_util::future::join_all;
use teatro::Accepts;
use teatro::CallError;
use teatro::GrainId;
use teatro::GrainInterface;
use teatro::Message;
use teatro::Refusal;
use teatro::system::SpawnApi;
use teatro_silo::Binding;
use teatro_silo::Capacity;
use teatro_silo::Channels as _;
use teatro_silo::Client;
use teatro_silo::LocalTask;
use teatro_silo::Route;
use teatro_silo::Sends;
use teatro_silo::Silo as _;
use teatro_silo::SiloHandle;
use teatro_silo::SpawnLocal;

use crate::Add;
use crate::Busy;
use crate::CounterApi;
use crate::Kit;
use crate::RESPONSE_TIMEOUT;
use crate::Tight;
use crate::UNREADABLE;
use crate::ask;
use crate::count;

/// Senders wait for room in a full activation mailbox, and every request is
/// handled.
pub async fn full_mailboxes_make_senders_wait<B: Binding + SpawnLocal>(binding: B) {
    const BURST: u32 = 20;
    let tight = Tight {
        mailbox: Capacity::from_const(2),
        ..Tight::LOOSE
    };
    let client = &Client::new(&Kit::build(binding, None, tight));
    let burst = join_all((0..BURST).map(|_| ask::<B, CounterApi, _>(client, 1, Add(1))));
    let replies: Vec<Result<u32, CallError>> = burst.await;
    assert!(replies.iter().all(Result::is_ok), "{replies:?}");
    let mut counts: Vec<u32> = replies.into_iter().flatten().collect();
    counts.sort_unstable();
    assert_eq!(counts, (1..=BURST).collect::<Vec<_>>());
    assert_eq!(count(client, 1).await, Ok(BURST));
}

/// Senders wait while the activator's mailbox is full instead of losing
/// their messages, and every message is handled.
pub async fn full_activators_make_senders_wait<B: Binding + SpawnLocal>(binding: B) {
    const POSTS: u32 = 20;
    let tight = Tight {
        activator: Capacity::from_const(2),
        ..Tight::LOOSE
    };
    let silo = Kit::build(binding, None, tight);
    let client = &Client::new(&silo);
    let counter = GrainId::<CounterApi>::new(1);
    let posts = join_all((0..POSTS).map(|_| client.post_local(&counter, Add(1))));
    for posted in posts.await {
        assert!(posted.is_ok(), "a sender lost its message");
    }
    silo.binding().sleep(Duration::from_millis(50)).await;
    assert_eq!(count(client, 1).await, Ok(POSTS));
}

/// Send `msg` one way to the pinned grain `key` if its mailbox has room for
/// it right now, and whether it had: a message that would have to wait is
/// dropped with its sender.
pub(crate) fn posted_at_once<B, I, M>(client: &Client<Kit<B>>, key: I::Key, msg: M) -> bool
where
    B: Binding,
    Kit<B>: Route<I>,
    I: Accepts<M> + GrainInterface<Key: core::hash::Hash, Placement: Sends<Kit<B>, I, M>>,
    M: Message,
{
    let grain = GrainId::<I>::new(key);
    let posting = pin!(client.post_local(&grain, msg));
    let posted = posting.poll(&mut Context::from_waker(Waker::noop()));
    matches!(posted, Poll::Ready(Ok(())))
}

/// [`posted_at_once`], for a task handed to the spawner of `silo`.
pub(crate) fn spawned_at_once<B: Binding>(silo: &SiloHandle<Kit<B>>, task: LocalTask) -> bool {
    let spawn = teatro::system::Spawn(task);
    posted_at_once::<B, SpawnApi<LocalTask>, _>(&Client::new(silo), (), spawn)
}

/// A spawner whose mailbox is full takes no further task, which never runs
/// once its sender stopped waiting, and the one it took still runs.
pub async fn full_spawners_refuse_tasks<B: Binding + SpawnLocal>(binding: B) {
    let tight = Tight {
        spawner: Capacity::ONE,
        ..Tight::LOOSE
    };
    let silo = Kit::build(binding, None, tight);
    let (ran, mut runs) = B::Channels::channel(Capacity::Unbounded);
    let task = |n: u32| -> LocalTask {
        let ran = ran.clone();
        Box::pin(async move {
            let _test_gone = B::Channels::try_send(&ran, n);
        })
    };
    assert!(spawned_at_once(&silo, task(1)));
    assert!(!spawned_at_once(&silo, task(2)));
    assert_eq!(B::Channels::recv(&mut runs).await, Some(1));
    silo.binding().sleep(Duration::from_millis(20)).await;
    assert_eq!(B::Channels::try_recv(&mut runs), None);
}

/// A sender whose target's mailbox stays full until the response timeout
/// gets its message back, while the message already queued is kept.
pub async fn mailboxes_that_stay_full_hand_messages_back<B: Binding + SpawnLocal>(binding: B) {
    let tight = Tight {
        mailbox: Capacity::from_const(1),
        ..Tight::LOOSE
    };
    let silo = Kit::build(binding, None, tight);
    let client = &Client::new(&silo);
    let counter = GrainId::<CounterApi>::new(1);
    assert_eq!(count(client, 1).await, Ok(0));
    let busy = client
        .post_local(
            &counter,
            Busy {
                duration: RESPONSE_TIMEOUT * 3,
            },
        )
        .await;
    assert!(busy.is_ok(), "the idle activation took the busy request");
    silo.binding().sleep(Duration::from_millis(20)).await;
    let queued = client.post_local(&counter, Add(1)).await;
    assert!(queued.is_ok(), "the empty mailbox took a request");
    let started = silo.binding().now();
    let refused = client.post_local(&counter, Add(2)).await;
    let waited = silo.binding().now().saturating_sub(started);
    let refused = refused.map_err(|left| (left.error(), left.into_message()));
    let full = CallError::Refused(Refusal::Full);
    assert_eq!(refused, Err((full, Add(2))));
    assert!(
        waited >= RESPONSE_TIMEOUT / 2,
        "the sender waited {waited:?}"
    );
}

/// Many activations starting at once wait for a store whose mailbox is
/// full instead of failing.
pub async fn many_activations_start_at_once<B: Binding + SpawnLocal>(binding: B) {
    let tight = Tight {
        store: Capacity::from_const(1),
        ..Tight::LOOSE
    };
    let client = &Client::new(&Kit::build(binding, None, tight));
    let started = join_all((100..120).map(|key| ask::<B, CounterApi, _>(client, key, Add(1))));
    for reply in started.await {
        assert_eq!(reply, Ok(1));
    }
}

/// Activations that cannot load end while their activator's mailbox is
/// full, every request to their grain is answered, and other grains of the
/// interface are still activated.
pub async fn abandoned_activations_end_under_load<B: Binding + SpawnLocal>(binding: B) {
    let tight = Tight {
        activator: Capacity::from_const(2),
        ..Tight::LOOSE
    };
    let client = &Client::new(&Kit::build(binding, None, tight));
    let flood = join_all((0..10).map(|_| ask::<B, CounterApi, _>(client, UNREADABLE, Add(1))));
    for reply in flood.await {
        assert!(reply.is_err(), "{reply:?}");
    }
    assert_eq!(ask::<B, CounterApi, _>(client, 1, Add(1)).await, Ok(1));
}

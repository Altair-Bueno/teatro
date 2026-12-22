//! What every [`Channels`] must do, as checks a test runs on its own
//! implementation. Each check panics when the implementation breaks the
//! contract.

#![expect(
    clippy::unwrap_used,
    clippy::missing_panics_doc,
    reason = "the checks fail the test that runs them, which each says"
)]

use alloc::boxed::Box;
use alloc::collections::BTreeMap;
use alloc::sync::Arc;
use core::future::Future;
use core::future::poll_fn;
use core::num::NonZeroUsize;
use core::pin::pin;
use core::task::Context;
use core::task::Poll;
use std::sync::mpsc;

use futures_executor::block_on;
use futures_util::FutureExt as _;
use futures_util::task::ArcWake;
use futures_util::task::waker;
use teatro_silo::Capacity;
use teatro_silo::Channels;

fn bounded(n: usize) -> Capacity {
    Capacity::Bounded(NonZeroUsize::new(n).unwrap())
}

fn is_pending<F: Future>(future: &mut core::pin::Pin<&mut F>) -> bool {
    block_on(poll_fn(|cx| {
        Poll::Ready(future.as_mut().poll(cx).is_pending())
    }))
}

/// A bounded channel takes as many values as its capacity and hands the
/// rest back, and receiving makes room again.
pub fn capacity_is_respected<C: Channels>() {
    let (sender, mut receiver) = C::channel::<u32>(bounded(3));
    assert_eq!(C::room(&sender), Some(3));
    for i in 0..3 {
        assert!(C::try_send(&sender, i).is_ok());
    }
    assert_eq!(C::room(&sender), Some(0));
    assert_eq!(C::try_send(&sender, 3), Err(3));
    assert!(C::reserve(&sender).now_or_never().is_none());
    assert_eq!(C::try_recv(&mut receiver), Some(0));
    assert_eq!(C::room(&sender), Some(1));
    assert!(C::try_send(&sender, 3).is_ok());
    assert_eq!(C::try_send(&sender, 4), Err(4));
}

/// Permits held keep their room, whoever tries to send meanwhile.
pub fn permits_hold_room<C: Channels>() {
    let (sender, mut receiver) = C::channel::<u32>(bounded(2));
    let first = C::reserve(&sender).now_or_never().unwrap().unwrap();
    let second = C::reserve(&sender).now_or_never().unwrap().unwrap();
    assert_eq!(C::room(&sender), Some(0));
    assert_eq!(C::try_send(&sender, 9), Err(9));
    C::send(first, 1);
    C::send(second, 2);
    assert_eq!(C::try_recv(&mut receiver), Some(1));
    assert_eq!(C::try_recv(&mut receiver), Some(2));
    assert_eq!(C::try_recv(&mut receiver), None);
    assert_eq!(C::room(&sender), Some(2));
}

/// With room for one value, a permit held leaves none, and dropping it
/// gives the room back.
pub fn dropped_permit_gives_room_back<C: Channels>() {
    let (sender, mut receiver) = C::channel::<u32>(bounded(1));
    let permit = C::reserve(&sender).now_or_never().unwrap().unwrap();
    assert_eq!(C::room(&sender), Some(0));
    assert_eq!(C::try_send(&sender, 1), Err(1));
    drop(permit);
    assert_eq!(C::room(&sender), Some(1));
    assert!(C::try_send(&sender, 1).is_ok());
    assert_eq!(C::try_recv(&mut receiver), Some(1));
}

/// A reserve future dropped while waiting takes no room.
pub fn dropped_reserve_future_gives_room_back<C: Channels>() {
    let (sender, mut receiver) = C::channel::<u32>(bounded(1));
    assert!(C::try_send(&sender, 1).is_ok());
    {
        let mut waiting = pin!(C::reserve(&sender));
        assert!(is_pending(&mut waiting));
    }
    assert_eq!(C::try_recv(&mut receiver), Some(1));
    assert_eq!(C::room(&sender), Some(1));
    assert!(C::try_send(&sender, 2).is_ok());
}

/// Closing refuses senders but leaves the queued values to receive, and the
/// channel then ends.
pub fn close_stops_senders_and_drains<C: Channels>() {
    let (sender, mut receiver) = C::channel::<u32>(bounded(4));
    for i in 0..3 {
        assert!(C::try_send(&sender, i).is_ok());
    }
    C::close(&mut receiver);
    assert_eq!(C::try_send(&sender, 7), Err(7));
    assert!(C::reserve(&sender).now_or_never().unwrap().is_none());
    assert_eq!(C::room(&sender), None);
    for i in 0..3 {
        assert_eq!(C::try_recv(&mut receiver), Some(i));
    }
    assert_eq!(C::try_recv(&mut receiver), None);
    let next = block_on(poll_fn(|cx| C::poll_recv(&mut receiver, cx)));
    assert_eq!(next, None);
}

/// Closing wakes the senders waiting for room, who are then refused.
pub fn close_wakes_waiting_senders<C: Channels>() {
    let (sender, mut receiver) = C::channel::<u32>(bounded(1));
    assert!(C::try_send(&sender, 1).is_ok());
    let (woken, order) = mpsc::channel();
    let waker = waker(Arc::new(Wake { id: 1, woken }));
    let mut waiting = pin!(C::reserve(&sender));
    let polled = waiting.as_mut().poll(&mut Context::from_waker(&waker));
    assert!(polled.is_pending());
    C::close(&mut receiver);
    assert_eq!(order.try_iter().next(), Some(1));
    assert!(waiting.now_or_never().unwrap().is_none());
    assert_eq!(C::try_recv(&mut receiver), Some(1));
}

/// Dropping the receiver refuses every sender.
pub fn receiver_drop_refuses_reservations<C: Channels>() {
    let (sender, receiver) = C::channel::<u32>(bounded(1));
    drop(receiver);
    assert!(C::reserve(&sender).now_or_never().unwrap().is_none());
    assert_eq!(C::room(&sender), None);
    assert_eq!(C::try_send(&sender, 1), Err(1));
}

/// Dropping the receiver wakes the senders waiting for room, who are then
/// refused.
pub fn receiver_drop_wakes_waiting_senders<C: Channels>() {
    let (sender, receiver) = C::channel::<u32>(bounded(1));
    assert!(C::try_send(&sender, 1).is_ok());
    let (woken, order) = mpsc::channel();
    let waker = waker(Arc::new(Wake { id: 1, woken }));
    let mut waiting = pin!(C::reserve(&sender));
    let polled = waiting.as_mut().poll(&mut Context::from_waker(&waker));
    assert!(polled.is_pending());
    drop(receiver);
    assert_eq!(order.try_iter().next(), Some(1));
    assert!(waiting.now_or_never().unwrap().is_none());
}

/// One sender's values arrive in the order sent, through a channel far
/// smaller than what passes.
pub fn one_sender_arrives_in_order<C: Channels>() {
    let (sender, mut receiver) = C::channel::<u32>(bounded(4));
    block_on(async {
        let send = async {
            for i in 0..1000 {
                let permit = C::reserve(&sender).await.unwrap();
                C::send(permit, i);
            }
        };
        let receive = async {
            for i in 0..1000 {
                let next = poll_fn(|cx| C::poll_recv(&mut receiver, cx)).await;
                assert_eq!(next, Some(i));
            }
        };
        futures_util::future::join(send, receive).await;
    });
}

/// An unbounded channel takes more values than any bound would.
pub fn unbounded_takes_many<C: Channels>() {
    let (sender, mut receiver) = C::channel::<u32>(Capacity::Unbounded);
    for i in 0..10_000 {
        assert!(C::try_send(&sender, i).is_ok());
    }
    assert!(C::room(&sender).unwrap() > 0);
    assert!(C::reserve(&sender).now_or_never().unwrap().is_some());
    for i in 0..10_000 {
        assert_eq!(C::try_recv(&mut receiver), Some(i));
    }
    C::close(&mut receiver);
    assert_eq!(C::try_send(&sender, 1), Err(1));
}

struct Wake {
    id: u32,
    woken: mpsc::Sender<u32>,
}

impl ArcWake for Wake {
    fn wake_by_ref(arc_self: &Arc<Self>) {
        let _gone = arc_self.woken.send(arc_self.id);
    }
}

/// Senders waiting for room are woken, and given it, in the order they
/// waited.
pub fn waiting_senders_are_woken_in_order<C: Channels>() {
    let (woken, order) = mpsc::channel();
    let waker = |id| {
        waker(Arc::new(Wake {
            id,
            woken: woken.clone(),
        }))
    };
    let (first_waker, second_waker) = (waker(1), waker(2));
    let (sender, mut receiver) = C::channel::<u32>(bounded(1));
    assert!(C::try_send(&sender, 0).is_ok());
    let mut first = pin!(C::reserve(&sender));
    let mut second = pin!(C::reserve(&sender));
    assert!(
        first
            .as_mut()
            .poll(&mut Context::from_waker(&first_waker))
            .is_pending()
    );
    assert!(
        second
            .as_mut()
            .poll(&mut Context::from_waker(&second_waker))
            .is_pending()
    );
    assert_eq!(C::try_recv(&mut receiver), Some(0));
    assert_eq!(order.try_iter().next(), Some(1));
    let Poll::Ready(Some(permit)) = first.as_mut().poll(&mut Context::from_waker(&first_waker))
    else {
        panic!("the first waiting sender gets the room");
    };
    assert!(
        second
            .as_mut()
            .poll(&mut Context::from_waker(&second_waker))
            .is_pending()
    );
    C::send(permit, 1);
    assert_eq!(C::try_recv(&mut receiver), Some(1));
    assert!(
        second
            .as_mut()
            .poll(&mut Context::from_waker(&second_waker))
            .is_ready()
    );
}

/// A sender polled again while it waits for room wakes no other that waits
/// for it, which would poll in turn and wake the first, for ever.
pub fn waiting_senders_do_not_wake_each_other<C: Channels>() {
    let (woken, order) = mpsc::channel();
    let wakers = [1, 2, 3].map(|id| {
        waker(Arc::new(Wake {
            id,
            woken: woken.clone(),
        }))
    });
    let (sender, _receiver) = C::channel::<u32>(bounded(1));
    assert!(C::try_send(&sender, 0).is_ok());
    let mut waiting = [(); 3].map(|()| Box::pin(C::reserve(&sender)));
    for _ in 0..2 {
        for (waiting, waker) in waiting.iter_mut().zip(&wakers) {
            let polled = waiting.as_mut().poll(&mut Context::from_waker(waker));
            assert!(polled.is_pending());
        }
    }
    assert_eq!(order.try_iter().next(), None, "a waiting sender was woken");
}

/// `waiters` senders wait for the one place of a channel, and the first of
/// them gives up. Each of the others is served although it is only polled
/// again once woken.
pub fn waiting_senders_are_all_served<C: Channels>(waiters: usize) {
    let (woken, order) = mpsc::channel();
    let (sender, mut receiver) = C::channel::<u32>(bounded(1));
    assert!(C::try_send(&sender, 0).is_ok());
    let mut waiting: BTreeMap<u32, _> = (0..)
        .take(waiters)
        .map(|id| {
            let waker = waker(Arc::new(Wake {
                id,
                woken: woken.clone(),
            }));
            (id, (Box::pin(C::reserve(&sender)), waker))
        })
        .collect();
    for (reserving, waker) in waiting.values_mut() {
        let polled = reserving.as_mut().poll(&mut Context::from_waker(waker));
        assert!(polled.is_pending());
    }
    drop(waiting.remove(&0));
    while !waiting.is_empty() {
        assert!(C::try_recv(&mut receiver).is_some());
        loop {
            let Some(id) = order.try_iter().next() else {
                panic!("there is room, and nobody waiting for it was woken");
            };
            let Some((reserving, waker)) = waiting.get_mut(&id) else {
                continue;
            };
            let polled = reserving.as_mut().poll(&mut Context::from_waker(waker));
            if let Poll::Ready(permit) = polled {
                C::send(permit.unwrap(), id);
                drop(waiting.remove(&id));
                break;
            }
        }
    }
}

/// Room that woke a sender which leaves before taking it goes to the next
/// one waiting, which is woken for it.
pub fn woken_senders_that_leave_lose_no_room<C: Channels>() {
    let (woken, order) = mpsc::channel();
    let [first_waker, second_waker] = [1, 2].map(|id| {
        waker(Arc::new(Wake {
            id,
            woken: woken.clone(),
        }))
    });
    let (sender, mut receiver) = C::channel::<u32>(bounded(1));
    assert!(C::try_send(&sender, 0).is_ok());
    let mut first = Box::pin(C::reserve(&sender));
    let mut second = Box::pin(C::reserve(&sender));
    let mut cx = Context::from_waker(&first_waker);
    assert!(first.as_mut().poll(&mut cx).is_pending());
    let mut cx = Context::from_waker(&second_waker);
    assert!(second.as_mut().poll(&mut cx).is_pending());
    assert_eq!(C::try_recv(&mut receiver), Some(0));
    drop(first);
    assert!(
        order.try_iter().any(|id| id == 2),
        "the sender still waiting was not woken"
    );
    assert!(second.as_mut().poll(&mut cx).is_ready());
}

/// A sender polled again with another waker is woken through that one.
pub fn waiting_senders_are_woken_through_their_last_waker<C: Channels>() {
    let (woken, order) = mpsc::channel();
    let wakers = [1, 2].map(|id| {
        waker(Arc::new(Wake {
            id,
            woken: woken.clone(),
        }))
    });
    let (sender, mut receiver) = C::channel::<u32>(bounded(1));
    assert!(C::try_send(&sender, 0).is_ok());
    let mut waiting = pin!(C::reserve(&sender));
    for waker in &wakers {
        let polled = waiting.as_mut().poll(&mut Context::from_waker(waker));
        assert!(polled.is_pending());
    }
    assert_eq!(C::try_recv(&mut receiver), Some(0));
    assert!(order.try_iter().any(|id| id == 2));
}

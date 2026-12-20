//! What every [`Channels`](teatro_silo::Channels) must do, checked on tokio's
//! and on the channel crates behind the adapters.

#![expect(
    clippy::unwrap_used,
    clippy::panic,
    reason = "the checks are shared by the tests that run them"
)]

extern crate alloc;

use alloc::sync::Arc;
use core::future::Future;
use core::future::poll_fn;
use core::num::NonZeroUsize;
use core::pin::pin;
use core::task::Context;
use core::task::Poll;
use std::sync::mpsc;
use std::thread;

use futures_executor::block_on;
use futures_util::FutureExt as _;
use futures_util::task::ArcWake;
use futures_util::task::waker;
use teatro_bench::adapters::AsyncChannel;
use teatro_bench::adapters::Emulated;
use teatro_bench::adapters::Loole;
use teatro_silo::Capacity;
use teatro_silo::Channels;
use teatro_silo::SendChannels;
use teatro_std::StdChannels;

fn bounded(n: usize) -> Capacity {
    Capacity::Bounded(NonZeroUsize::new(n).unwrap())
}

fn is_pending<F: Future>(future: &mut core::pin::Pin<&mut F>) -> bool {
    block_on(poll_fn(|cx| {
        Poll::Ready(future.as_mut().poll(cx).is_pending())
    }))
}

fn capacity_is_respected<C: Channels>() {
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

fn permits_hold_room<C: Channels>() {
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

fn dropped_permit_gives_room_back<C: Channels>() {
    let (sender, mut receiver) = C::channel::<u32>(bounded(1));
    let permit = C::reserve(&sender).now_or_never().unwrap().unwrap();
    assert_eq!(C::room(&sender), Some(0));
    assert_eq!(C::try_send(&sender, 1), Err(1));
    drop(permit);
    assert_eq!(C::room(&sender), Some(1));
    assert!(C::try_send(&sender, 1).is_ok());
    assert_eq!(C::try_recv(&mut receiver), Some(1));
}

fn dropped_reserve_future_gives_room_back<C: Channels>() {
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

fn close_stops_senders_and_drains<C: Channels>() {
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

fn close_wakes_waiting_senders<C: Channels>() {
    let (sender, mut receiver) = C::channel::<u32>(bounded(1));
    assert!(C::try_send(&sender, 1).is_ok());
    let mut waiting = pin!(C::reserve(&sender));
    assert!(is_pending(&mut waiting));
    C::close(&mut receiver);
    assert!(waiting.now_or_never().unwrap().is_none());
    assert_eq!(C::try_recv(&mut receiver), Some(1));
}

fn receiver_drop_refuses_reservations<C: Channels>() {
    let (sender, receiver) = C::channel::<u32>(bounded(1));
    drop(receiver);
    assert!(C::reserve(&sender).now_or_never().unwrap().is_none());
    assert_eq!(C::room(&sender), None);
    assert_eq!(C::try_send(&sender, 1), Err(1));
}

fn receiver_drop_wakes_waiting_senders<C: Channels>() {
    let (sender, receiver) = C::channel::<u32>(bounded(1));
    assert!(C::try_send(&sender, 1).is_ok());
    let mut waiting = pin!(C::reserve(&sender));
    assert!(is_pending(&mut waiting));
    drop(receiver);
    assert!(waiting.now_or_never().unwrap().is_none());
}

fn one_sender_arrives_in_order<C: Channels>() {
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

fn producers_arrive_in_order_each<C: Channels>()
where
    C::Sender<(u32, u32)>: Send,
    C::Receiver<(u32, u32)>: Send,
{
    let (sender, mut receiver) = C::channel::<(u32, u32)>(bounded(8));
    thread::scope(|scope| {
        for producer in 0..4 {
            let sender = sender.clone();
            scope.spawn(move || {
                block_on(async {
                    for i in 0..2000 {
                        let permit = C::reserve(&sender).await.unwrap();
                        C::send(permit, (producer, i));
                    }
                });
            });
        }
        drop(sender);
        let mut next = [0; 4];
        let mut count = 0;
        block_on(async {
            while let Some((producer, i)) = poll_fn(|cx| C::poll_recv(&mut receiver, cx)).await {
                let slot = &mut next[usize::try_from(producer).unwrap()];
                assert_eq!(*slot, i);
                *slot += 1;
                count += 1;
            }
        });
        assert_eq!(count, 8000);
    });
}

fn unbounded_takes_many<C: Channels>() {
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
        let _ = arc_self.woken.send(arc_self.id);
    }
}

fn waiting_senders_are_woken_in_order<C: Channels>() {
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

fn reserve_send_is_send<C: SendChannels>()
where
    C::Sender<u32>: Send,
{
    let (sender, mut receiver) = C::channel::<u32>(bounded(2));
    thread::scope(|scope| {
        let sender = sender.clone();
        scope.spawn(move || {
            block_on(async {
                let permit = C::reserve_send(&sender).await.unwrap();
                C::send(permit, 5);
            });
        });
    });
    assert_eq!(C::try_recv(&mut receiver), Some(5));
}

macro_rules! conformance {
    ($module:ident, $channels:ty) => {
        mod $module {
            use super::*;

            #[test]
            fn capacity_is_respected() {
                super::capacity_is_respected::<$channels>();
            }

            #[test]
            fn permits_hold_room() {
                super::permits_hold_room::<$channels>();
            }

            #[test]
            fn dropped_permit_gives_room_back() {
                super::dropped_permit_gives_room_back::<$channels>();
            }

            #[test]
            fn dropped_reserve_future_gives_room_back() {
                super::dropped_reserve_future_gives_room_back::<$channels>();
            }

            #[test]
            fn close_stops_senders_and_drains() {
                super::close_stops_senders_and_drains::<$channels>();
            }

            #[test]
            fn close_wakes_waiting_senders() {
                super::close_wakes_waiting_senders::<$channels>();
            }

            #[test]
            fn receiver_drop_refuses_reservations() {
                super::receiver_drop_refuses_reservations::<$channels>();
            }

            #[test]
            fn receiver_drop_wakes_waiting_senders() {
                super::receiver_drop_wakes_waiting_senders::<$channels>();
            }

            #[test]
            fn one_sender_arrives_in_order() {
                super::one_sender_arrives_in_order::<$channels>();
            }

            #[test]
            fn producers_arrive_in_order_each() {
                super::producers_arrive_in_order_each::<$channels>();
            }

            #[test]
            fn unbounded_takes_many() {
                super::unbounded_takes_many::<$channels>();
            }

            #[test]
            fn waiting_senders_are_woken_in_order() {
                super::waiting_senders_are_woken_in_order::<$channels>();
            }

            #[test]
            fn reserve_send_is_send() {
                super::reserve_send_is_send::<$channels>();
            }
        }
    };
}

conformance!(tokio, StdChannels);
conformance!(async_channel, Emulated<AsyncChannel>);
conformance!(loole, Emulated<Loole>);

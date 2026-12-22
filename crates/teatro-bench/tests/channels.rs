//! What every [`Channels`](teatro_silo::Channels) must do, checked on tokio's
//! and on the channel crates behind the adapters.

#![expect(
    clippy::unwrap_used,
    reason = "the checks are shared by the tests that run them"
)]

use core::future::poll_fn;
use core::num::NonZeroUsize;
use std::thread;

use futures_executor::block_on;
use teatro_bench::adapters::AsyncChannel;
use teatro_bench::adapters::Emulated;
use teatro_bench::adapters::Loole;
use teatro_fixtures::channels;
use teatro_silo::Capacity;
use teatro_silo::Channels;
use teatro_silo::SendChannels;
use teatro_tokio::TokioChannels;

fn bounded(n: usize) -> Capacity {
    Capacity::Bounded(NonZeroUsize::new(n).unwrap())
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

fn try_reserve_takes_room_without_waiting<C: Channels>() {
    let (sender, mut receiver) = C::channel::<u32>(bounded(1));
    let permit = C::try_reserve(&sender).unwrap();
    assert_eq!(C::room(&sender), Some(0));
    assert!(C::try_reserve(&sender).is_none());
    drop(permit);
    assert_eq!(C::room(&sender), Some(1));
    let permit = C::try_reserve(&sender).unwrap();
    C::send(permit, 1);
    assert!(C::try_reserve(&sender).is_none());
    assert_eq!(C::try_recv(&mut receiver), Some(1));
    assert!(C::try_reserve(&sender).is_some());
    C::close(&mut receiver);
    assert!(C::try_reserve(&sender).is_none());
    drop(receiver);
    assert!(C::try_reserve(&sender).is_none());
}

macro_rules! conformance {
    ($module:ident, $channels:ty) => {
        mod $module {
            use super::*;

            #[test]
            fn try_reserve_takes_room_without_waiting() {
                super::try_reserve_takes_room_without_waiting::<$channels>();
            }

            #[test]
            fn capacity_is_respected() {
                channels::capacity_is_respected::<$channels>();
            }

            #[test]
            fn permits_hold_room() {
                channels::permits_hold_room::<$channels>();
            }

            #[test]
            fn dropped_permit_gives_room_back() {
                channels::dropped_permit_gives_room_back::<$channels>();
            }

            #[test]
            fn dropped_reserve_future_gives_room_back() {
                channels::dropped_reserve_future_gives_room_back::<$channels>();
            }

            #[test]
            fn close_stops_senders_and_drains() {
                channels::close_stops_senders_and_drains::<$channels>();
            }

            #[test]
            fn close_wakes_waiting_senders() {
                channels::close_wakes_waiting_senders::<$channels>();
            }

            #[test]
            fn receiver_drop_refuses_reservations() {
                channels::receiver_drop_refuses_reservations::<$channels>();
            }

            #[test]
            fn receiver_drop_wakes_waiting_senders() {
                channels::receiver_drop_wakes_waiting_senders::<$channels>();
            }

            #[test]
            fn one_sender_arrives_in_order() {
                channels::one_sender_arrives_in_order::<$channels>();
            }

            #[test]
            fn unbounded_takes_many() {
                channels::unbounded_takes_many::<$channels>();
            }

            #[test]
            fn waiting_senders_are_woken_in_order() {
                channels::waiting_senders_are_woken_in_order::<$channels>();
            }

            #[test]
            fn waiting_senders_do_not_wake_each_other() {
                channels::waiting_senders_do_not_wake_each_other::<$channels>();
            }

            #[test]
            fn waiting_senders_are_all_served() {
                channels::waiting_senders_are_all_served::<$channels>(20);
            }

            #[test]
            fn woken_senders_that_leave_lose_no_room() {
                channels::woken_senders_that_leave_lose_no_room::<$channels>();
            }

            #[test]
            fn waiting_senders_are_woken_through_their_last_waker() {
                channels::waiting_senders_are_woken_through_their_last_waker::<$channels>();
            }

            #[test]
            fn producers_arrive_in_order_each() {
                super::producers_arrive_in_order_each::<$channels>();
            }

            #[test]
            fn reserve_send_is_send() {
                super::reserve_send_is_send::<$channels>();
            }
        }
    };
}

conformance!(tokio, TokioChannels);
conformance!(async_channel, Emulated<AsyncChannel>);
conformance!(loole, Emulated<Loole>);

//! The channels of the binding, on their own.

extern crate alloc;

use alloc::sync::Arc;
use core::task::Context;
use core::task::Poll;
use std::sync::mpsc;
use std::sync::mpsc::Receiver;
use std::sync::mpsc::Sender;

use futures_util::task::ArcWake;
use futures_util::task::waker;
use teatro_embassy::EmbassyChannels;
use teatro_silo::Capacity;
use teatro_silo::Channels as _;

type Small = EmbassyChannels<4>;

/// Reports its own drop on a channel.
struct Counted(Sender<()>);

impl Drop for Counted {
    fn drop(&mut self) {
        let _ = self.0.send(());
    }
}

/// Reports every wake on a channel.
struct Wakes(Sender<()>);

impl ArcWake for Wakes {
    fn wake_by_ref(arc_self: &Arc<Self>) {
        let _ = arc_self.0.send(());
    }
}

fn wakes() -> (Arc<Wakes>, Receiver<()>) {
    let (sender, receiver) = mpsc::channel();
    (Arc::new(Wakes(sender)), receiver)
}

#[test]
fn bounded_channels_below_n_queue_their_capacity() {
    let (sender, mut receiver) = Small::channel::<u32>(Capacity::from_const(2));
    assert_eq!(Small::room(&sender), Some(2));
    assert_eq!(Small::try_send(&sender, 1), Ok(()));
    assert_eq!(Small::try_send(&sender, 2), Ok(()));
    assert_eq!(Small::room(&sender), Some(0));
    assert_eq!(Small::try_send(&sender, 3), Err(3));
    assert_eq!(Small::try_recv(&mut receiver), Some(1));
    assert_eq!(Small::room(&sender), Some(1));
}

#[test]
fn try_reserve_takes_room_without_waiting() {
    let (sender, mut receiver) = Small::channel::<u32>(Capacity::ONE);
    let permit = Small::try_reserve(&sender);
    assert!(permit.is_some());
    if let Some(permit) = permit {
        Small::send(permit, 1);
    }
    assert!(Small::try_reserve(&sender).is_none());
    assert_eq!(Small::try_recv(&mut receiver), Some(1));
    assert!(Small::try_reserve(&sender).is_some());
    Small::close(&mut receiver);
    assert!(Small::try_reserve(&sender).is_none());
}

#[test]
fn single_value_channels_take_one() {
    let (sender, _receiver) = Small::channel::<u32>(Capacity::ONE);
    assert_eq!(Small::room(&sender), Some(1));
    assert_eq!(Small::try_send(&sender, 1), Ok(()));
    assert_eq!(Small::try_send(&sender, 2), Err(2));
}

#[test]
fn capacities_above_n_and_unbounded_ones_queue_n() {
    for capacity in [Capacity::from_const(9), Capacity::Unbounded] {
        let (sender, _receiver) = Small::channel::<u32>(capacity);
        assert_eq!(Small::room(&sender), Some(4), "{capacity:?}");
        for value in 0..4 {
            assert_eq!(Small::try_send(&sender, value), Ok(()));
        }
        assert_eq!(Small::room(&sender), Some(0));
        assert_eq!(Small::try_send(&sender, 4), Err(4), "{capacity:?}");
    }
}

#[test]
fn a_dropped_receiver_refuses_values_and_drops_the_queued_ones() {
    let (drops, dropped) = mpsc::channel();
    let (sender, receiver) = Small::channel::<Counted>(Capacity::Unbounded);
    assert!(Small::try_send(&sender, Counted(drops.clone())).is_ok());
    assert_eq!(dropped.try_iter().count(), 0);
    drop(receiver);
    assert_eq!(dropped.try_iter().count(), 1);
    assert_eq!(Small::room(&sender), None);
    let refused = Small::try_send(&sender, Counted(drops));
    assert!(refused.is_err());
}

#[test]
fn receiving_ends_after_the_queue_once_every_sender_is_gone() {
    let (tally, woken) = wakes();
    let waker = waker(tally);
    let mut cx = Context::from_waker(&waker);
    let (sender, mut receiver) = Small::channel::<u32>(Capacity::Unbounded);
    let other = sender.clone();
    assert_eq!(Small::try_send(&other, 7), Ok(()));
    drop(other);
    assert_eq!(
        Small::poll_recv(&mut receiver, &mut cx),
        Poll::Ready(Some(7))
    );
    assert_eq!(Small::poll_recv(&mut receiver, &mut cx), Poll::Pending);
    let _ = woken.try_iter().count();
    drop(sender);
    assert!(
        woken.try_iter().count() > 0,
        "dropping the last sender tally the receiver"
    );
    assert_eq!(Small::poll_recv(&mut receiver, &mut cx), Poll::Ready(None));
    assert_eq!(Small::poll_recv(&mut receiver, &mut cx), Poll::Ready(None));
}

#[test]
fn values_queued_before_the_last_sender_left_are_still_received() {
    let (tally, _woken) = wakes();
    let waker = waker(tally);
    let mut cx = Context::from_waker(&waker);
    let (sender, mut receiver) = Small::channel::<u32>(Capacity::Unbounded);
    assert_eq!(Small::try_send(&sender, 1), Ok(()));
    assert_eq!(Small::try_send(&sender, 2), Ok(()));
    drop(sender);
    assert_eq!(
        Small::poll_recv(&mut receiver, &mut cx),
        Poll::Ready(Some(1))
    );
    assert_eq!(Small::try_recv(&mut receiver), Some(2));
    assert_eq!(Small::poll_recv(&mut receiver, &mut cx), Poll::Ready(None));
}

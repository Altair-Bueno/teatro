//! The channels of the binding, on their own.

extern crate alloc;

use alloc::rc::Rc;
use alloc::sync::Arc;
use core::cell::Cell;
use core::sync::atomic::{AtomicUsize, Ordering};
use core::task::{Context, Poll};

use futures_util::task::{ArcWake, waker};
use teatro_embassy::EmbassyChannels;
use teatro_silo::{Capacity, Channels as _};

type Small = EmbassyChannels<4>;

struct Counted(Rc<Cell<u32>>);

impl Drop for Counted {
    fn drop(&mut self) {
        self.0.set(self.0.get() + 1);
    }
}

#[derive(Default)]
struct Wakes(AtomicUsize);

impl ArcWake for Wakes {
    fn wake_by_ref(arc_self: &Arc<Self>) {
        arc_self.0.fetch_add(1, Ordering::SeqCst);
    }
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
    let dropped = Rc::new(Cell::new(0));
    let (sender, receiver) = Small::channel::<Counted>(Capacity::Unbounded);
    assert!(Small::try_send(&sender, Counted(Rc::clone(&dropped))).is_ok());
    drop(receiver);
    assert_eq!(dropped.get(), 1);
    assert_eq!(Small::room(&sender), None);
    let refused = Small::try_send(&sender, Counted(Rc::clone(&dropped)));
    assert!(refused.is_err());
}

#[test]
fn receiving_ends_after_the_queue_once_every_sender_is_gone() {
    let tally = Arc::new(Wakes::default());
    let waker = waker(Arc::clone(&tally));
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
    let before = tally.0.load(Ordering::SeqCst);
    drop(sender);
    assert!(
        tally.0.load(Ordering::SeqCst) > before,
        "dropping the last sender tally the receiver"
    );
    assert_eq!(Small::poll_recv(&mut receiver, &mut cx), Poll::Ready(None));
    assert_eq!(Small::poll_recv(&mut receiver, &mut cx), Poll::Ready(None));
}

#[test]
fn values_queued_before_the_last_sender_left_are_still_received() {
    let tally = Arc::new(Wakes::default());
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

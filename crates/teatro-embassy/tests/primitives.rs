//! The locks and channels of the binding, on their own.

extern crate alloc;

use alloc::rc::Rc;
use core::cell::Cell;
use core::future::poll_fn;
use core::task::Poll;

use futures_executor::block_on;
use lock_api::Mutex;
use teatro_embassy::{CriticalSectionRawMutex, EmbassyChannels, LocalRawMutex};
use teatro_silo::Channels as _;

#[test]
fn critical_section_guards_may_drop_in_any_order() {
    let first = Mutex::<CriticalSectionRawMutex, u32>::new(1);
    let second = Mutex::<CriticalSectionRawMutex, u32>::new(2);
    let a = first.lock();
    let b = second.lock();
    assert!(first.try_lock().is_none(), "a held mutex is not lent twice");
    drop(a);
    assert!(!first.is_locked());
    assert!(second.is_locked());
    drop(b);
    assert!(!second.is_locked());
    assert_eq!(*first.lock() + *second.lock(), 3);
}

#[test]
fn critical_section_mutexes_exclude_other_threads() {
    let counter: &'static Mutex<CriticalSectionRawMutex, u64> = Box::leak(Box::new(Mutex::new(0)));
    let threads: Vec<_> = (0..4)
        .map(|_| {
            std::thread::spawn(move || {
                for _ in 0..10_000 {
                    *counter.lock() += 1;
                }
            })
        })
        .collect();
    for thread in threads {
        thread.join().unwrap();
    }
    assert_eq!(*counter.lock(), 40_000);
}

#[test]
fn local_mutexes_are_not_lent_twice() {
    let mutex = Mutex::<LocalRawMutex, u32>::new(1);
    let held = mutex.lock();
    assert!(mutex.try_lock().is_none());
    drop(held);
    assert_eq!(*mutex.lock(), 1);
}

type Small = EmbassyChannels<CriticalSectionRawMutex, 2>;

struct Counted(Rc<Cell<u32>>);

impl Drop for Counted {
    fn drop(&mut self) {
        self.0.set(self.0.get() + 1);
    }
}

#[test]
fn channels_are_bounded() {
    let (sender, mut receiver) = Small::channel::<u32>();
    assert_eq!(Small::room(&sender), Some(2));
    assert_eq!(Small::try_send(&sender, 1), Ok(()));
    assert_eq!(Small::try_send(&sender, 2), Ok(()));
    assert_eq!(Small::room(&sender), Some(0));
    assert_eq!(Small::try_send(&sender, 3), Err(3));
    assert_eq!(Small::try_recv(&mut receiver), Some(1));
    assert_eq!(Small::room(&sender), Some(1));
}

#[test]
fn a_dropped_receiver_refuses_values_and_drops_the_queued_ones() {
    let dropped = Rc::new(Cell::new(0));
    let (sender, receiver) = Small::channel::<Counted>();
    assert!(Small::try_send(&sender, Counted(Rc::clone(&dropped))).is_ok());
    drop(receiver);
    assert_eq!(dropped.get(), 1);
    assert_eq!(Small::room(&sender), None);
    let refused = Small::try_send(&sender, Counted(Rc::clone(&dropped)));
    assert!(refused.is_err());
}

#[test]
fn receiving_ends_after_the_queue_once_every_sender_is_gone() {
    let (sender, mut receiver) = Small::channel::<u32>();
    let other = sender.clone();
    assert_eq!(Small::try_send(&other, 7), Ok(()));
    drop(other);
    let waiting = std::thread::scope(|scope| {
        let consumer = scope.spawn(|| {
            block_on(async {
                let first = poll_fn(|cx| Small::poll_recv(&mut receiver, cx)).await;
                let second = poll_fn(|cx| Small::poll_recv(&mut receiver, cx)).await;
                (first, second)
            })
        });
        std::thread::sleep(core::time::Duration::from_millis(50));
        drop(sender);
        consumer.join().unwrap()
    });
    assert_eq!(waiting, (Some(7), None));
    assert_eq!(
        block_on(poll_fn(|cx| Poll::Ready(Small::poll_recv(
            &mut receiver,
            cx
        )))),
        Poll::Ready(None)
    );
}

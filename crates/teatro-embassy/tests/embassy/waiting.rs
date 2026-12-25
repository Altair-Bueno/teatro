//! The senders that wait for room, on wakers that count, leak or run code of
//! their own.

#![expect(clippy::unwrap_used, reason = "the other end outlives its user")]
#![expect(
    clippy::redundant_pub_crate,
    reason = "rustc's unreachable_pub asks for pub(crate) on crate-internal items"
)]

use alloc::boxed::Box;
use alloc::sync::Arc;
use alloc::task::Wake;
use alloc::vec::Vec;
use core::future::Future;
use core::future::pending;
use core::future::poll_fn;
use core::pin::Pin;
use core::pin::pin;
use core::task::Context;
use core::task::Poll;
use core::task::Waker;
use std::sync::mpsc;
use std::sync::mpsc::Receiver;
use std::sync::mpsc::Sender;

use embassy_time::Timer;
use futures_util::StreamExt as _;
use futures_util::future::Either;
use futures_util::future::select;
use futures_util::stream::FuturesUnordered;
use send_wrapper::SendWrapper;
use teatro_embassy::EmbassyChannels;
use teatro_embassy::EmbassyPermit;
use teatro_embassy::EmbassyReceiver;
use teatro_embassy::EmbassySender;
use teatro_silo::Capacity;
use teatro_silo::Channels as _;

use crate::pool;

type Small = EmbassyChannels<3>;

type Reservation = Pin<Box<dyn Future<Output = Option<EmbassyPermit<'static, usize, 3>>>>>;

/// Reports every wake on a channel.
pub(crate) struct Wakes(Sender<()>);

impl Wake for Wakes {
    fn wake(self: Arc<Self>) {
        let _gone = self.0.send(());
    }
}

pub(crate) fn wakes() -> (Arc<Wakes>, Receiver<()>) {
    let (sender, receiver) = mpsc::channel();
    (Arc::new(Wakes(sender)), receiver)
}

/// A channel of one, whose sender lives as long as the test.
fn channel_of_one() -> (&'static EmbassySender<usize, 3>, EmbassyReceiver<usize, 3>) {
    let (sender, receiver) = Small::channel(Capacity::ONE);
    (Box::leak(Box::new(sender)), receiver)
}

fn reservation(sender: &'static EmbassySender<usize, 3>) -> Reservation {
    Box::pin(Small::reserve(sender))
}

fn waits(reservation: &mut Reservation, waker: &Waker) -> bool {
    reservation
        .as_mut()
        .poll(&mut Context::from_waker(waker))
        .is_pending()
}

/// Runs `run`, telling each time it is polled, and fails the test instead of
/// letting it keep the pool busy for ever.
async fn tallied<F: Future>(run: F, sender: usize, ran: Sender<usize>) -> F::Output {
    let mut run = pin!(run);
    let mut polls = 0;
    poll_fn(move |cx| {
        polls += 1;
        assert!(polls <= 3, "sender {sender} keeps running");
        ran.send(sender).unwrap();
        run.as_mut().poll(cx)
    })
    .await
}

/// How often each of four senders ran since the last look.
fn runs(ran: &Receiver<usize>) -> [usize; 4] {
    let mut runs = [0; 4];
    for sender in ran.try_iter() {
        if let Some(runs) = runs.get_mut(sender) {
            *runs += 1;
        }
    }
    runs
}

#[test]
fn senders_on_a_full_channel_run_only_once_there_is_room() {
    let (sender, mut receiver) = Small::channel::<usize>(Capacity::Unbounded);
    for value in 0..3 {
        assert_eq!(Small::try_send(&sender, value), Ok(()));
    }
    pool::run_beside(pending(), async move {
        let (ran, polled) = mpsc::channel();
        let sender = &sender;
        let mut sending: FuturesUnordered<_> = (0..4)
            .map(|id| {
                let send = async move {
                    Small::send(Small::reserve(sender).await.unwrap(), 3 + id);
                };
                tallied(send, id, ran.clone())
            })
            .collect();
        let waited = select(sending.next(), Timer::after_millis(50)).await;
        assert!(matches!(waited, Either::Right(_)), "there was no room");
        assert_eq!(runs(&polled), [1; 4]);

        for value in 0..3 {
            assert_eq!(Small::try_recv(&mut receiver), Some(value));
        }
        for _ in 0..3 {
            assert_eq!(sending.next().await, Some(()));
        }
        let waited = select(sending.next(), Timer::after_millis(50)).await;
        assert!(matches!(waited, Either::Right(_)), "there was no room");
        assert_eq!(runs(&polled), [1, 1, 1, 0], "no place is for the last");

        assert_eq!(Small::try_recv(&mut receiver), Some(3));
        assert_eq!(sending.next().await, Some(()));
        assert_eq!(runs(&polled), [0, 0, 0, 1]);
        let rest: Vec<_> = core::iter::from_fn(|| Small::try_recv(&mut receiver)).collect();
        assert_eq!(rest, [4, 5, 6]);
    });
}

/// Reports the number of the sender that it wakes.
struct Numbered(usize, Sender<usize>);

impl Wake for Numbered {
    fn wake(self: Arc<Self>) {
        let _gone = self.1.send(self.0);
    }
}

/// Has `many` senders wait for room, each polled again only when woken, and
/// receives until all have sent, while another tries to overtake them.
/// Returns who was woken, in order.
fn served(many: usize) -> Vec<usize> {
    let (sender, mut receiver) = Small::channel::<usize>(Capacity::Unbounded);
    let sender: &'static EmbassySender<_, 3> = Box::leak(Box::new(sender));
    while Small::try_send(sender, many).is_ok() {}
    let (report, heard) = mpsc::channel();
    let mut waiting: Vec<_> = (0..many)
        .map(|id| {
            let waker = Waker::from(Arc::new(Numbered(id, report.clone())));
            let mut reserving = reservation(sender);
            assert!(waits(&mut reserving, &waker));
            (reserving, waker)
        })
        .collect();
    let mut served = Vec::new();
    while Small::try_recv(&mut receiver).is_some() {
        if served.len() < many {
            assert_eq!(Small::try_send(sender, many), Err(many), "overtook");
            assert!(Small::try_reserve(sender).is_none(), "overtook");
        }
        for id in heard.try_iter() {
            served.push(id);
            let (reserving, waker) = waiting.get_mut(id).unwrap();
            let polled = reserving.as_mut().poll(&mut Context::from_waker(waker));
            if let Poll::Ready(permit) = polled {
                Small::send(permit.unwrap(), id);
            }
        }
    }
    served
}

#[test]
fn each_place_wakes_only_the_sender_it_goes_to() {
    for many in [100, 200, 400] {
        let served = served(many);
        assert_eq!(served.len(), many, "wakes for {many} senders");
        assert!(served.into_iter().eq(0..many), "they are served in line");
    }
}

#[test]
fn a_reservation_dropped_while_it_waits_leaves_no_waker() {
    let (sender, _receiver) = channel_of_one();
    let _permit = Small::try_reserve(sender).unwrap();
    let (tally, _woken) = wakes();
    let waker = Waker::from(Arc::clone(&tally));
    let mut waiting: Vec<_> = (0..20).map(|_| reservation(sender)).collect();
    for _ in 0..3 {
        for reserving in &mut waiting {
            assert!(waits(reserving, &waker));
        }
        assert_eq!(Arc::strong_count(&tally), 22, "one waker each");
    }
    drop(waiting);
    drop(waker);
    assert_eq!(Arc::strong_count(&tally), 1);
}

#[test]
fn a_waker_that_two_reservations_share_stays_for_the_one_left() {
    let (sender, _receiver) = channel_of_one();
    let permit = Small::try_reserve(sender).unwrap();
    let (tally, woken) = wakes();
    let waker = Waker::from(tally);
    let mut left = reservation(sender);
    let mut stays = reservation(sender);
    assert!(waits(&mut left, &waker));
    assert!(waits(&mut stays, &waker));
    drop(left);
    drop(permit);
    assert_eq!(woken.try_iter().count(), 1);
    assert!(!waits(&mut stays, &waker));
}

/// Holds a value until its last waker is woken or dropped, as the waker of
/// a task whose executor is gone does.
struct Holds<T>(SendWrapper<T>);

impl<T> Wake for Holds<T> {
    fn wake(self: Arc<Self>) {
        drop(self);
    }
}

fn holding<T: 'static>(value: T) -> Waker {
    Waker::from(Arc::new(Holds(SendWrapper::new(value))))
}

#[test]
fn a_replaced_waker_that_gives_room_back_wakes_the_new_one() {
    let (sender, _receiver) = channel_of_one();
    let permit = Small::try_reserve(sender).unwrap();
    let mut reserving = reservation(sender);
    assert!(waits(&mut reserving, &holding(permit)));
    let (tally, woken) = wakes();
    let waker = Waker::from(tally);
    assert!(waits(&mut reserving, &waker));
    assert_eq!(woken.try_iter().count(), 1);
    assert!(!waits(&mut reserving, &waker));
}

#[test]
fn the_waker_of_a_dropped_reservation_that_gives_room_back_wakes_the_others() {
    let (sender, _receiver) = channel_of_one();
    let permit = Small::try_reserve(sender).unwrap();
    let mut left = reservation(sender);
    let mut stays = reservation(sender);
    assert!(waits(&mut left, &holding(permit)));
    let (tally, woken) = wakes();
    let waker = Waker::from(tally);
    assert!(waits(&mut stays, &waker));
    drop(left);
    assert_eq!(woken.try_iter().count(), 1);
    assert!(!waits(&mut stays, &waker));
}

#[test]
fn a_wake_that_drops_the_receiver_leaves_nobody_waiting() {
    let (sender, receiver) = channel_of_one();
    let permit = Small::try_reserve(sender).unwrap();
    let mut first = reservation(sender);
    let mut second = reservation(sender);
    assert!(waits(&mut first, &holding(receiver)));
    let (tally, woken) = wakes();
    let waker = Waker::from(tally);
    assert!(waits(&mut second, &waker));
    drop(permit);
    assert_eq!(woken.try_iter().count(), 1);
    assert!(!waits(&mut second, &waker));
    assert!(!waits(&mut first, &waker));
}

#[test]
fn a_wake_that_drops_other_reservations_hands_their_room_on() {
    let (sender, _receiver) = Small::channel::<usize>(Capacity::Unbounded);
    let sender: &'static EmbassySender<_, 3> = Box::leak(Box::new(sender));
    let mut permits: Vec<_> = core::iter::from_fn(|| Small::try_reserve(sender)).collect();
    let (quiet, _woken) = wakes();
    let quiet = Waker::from(quiet);
    let (tally, woken) = wakes();
    let tally = Waker::from(tally);

    let (mut given, mut waiting) = (reservation(sender), reservation(sender));
    let (mut first, mut last) = (reservation(sender), reservation(sender));
    assert!(waits(&mut given, &quiet));
    drop(permits.pop());
    // Holds one that was given room and one that waits behind it.
    let mut drops = reservation(sender);
    assert!(waits(&mut drops, &quiet));
    assert!(waits(&mut waiting, &quiet));
    assert!(waits(&mut drops, &holding((waiting, given))));
    assert!(waits(&mut first, &tally));
    assert!(waits(&mut last, &tally));

    drop(permits.pop());
    assert_eq!(woken.try_iter().count(), 1, "the room of the one given it");
    assert!(waits(&mut last, &tally));
    assert!(!waits(&mut first, &quiet));
    assert_eq!(woken.try_iter().count(), 1, "the permit was dropped");
    assert!(!waits(&mut last, &quiet));
    assert!(!waits(&mut drops, &quiet));
    drop(permits);
    drop((first, last, drops));
    assert_eq!(Small::room(sender), Some(3));
}

/// Polls another reservation at once, as an executor that runs tasks inside
/// `wake` would.
struct Inline {
    other: SendWrapper<Reservation>,
    waker: Waker,
    ran: Sender<SendWrapper<Reservation>>,
}

impl Wake for Inline {
    fn wake(self: Arc<Self>) {
        let inline = Arc::into_inner(self).unwrap();
        let mut other = inline.other.take();
        assert!(waits(&mut other, &inline.waker));
        inline.ran.send(SendWrapper::new(other)).unwrap();
    }
}

#[test]
fn a_reservation_polled_inside_a_wake_waits_for_the_next_room() {
    let (sender, _receiver) = channel_of_one();
    let permit = Small::try_reserve(sender).unwrap();
    let (tally, woken) = wakes();
    let (ran, inside) = mpsc::channel();
    let inline = Waker::from(Arc::new(Inline {
        other: SendWrapper::new(reservation(sender)),
        waker: Waker::from(tally),
        ran,
    }));
    let mut first = reservation(sender);
    assert!(waits(&mut first, &inline));
    drop(inline);
    drop(permit);
    let mut other = inside.try_recv().unwrap().take();
    assert_eq!(woken.try_iter().count(), 0, "the room is for the first");
    drop(first);
    assert_eq!(woken.try_iter().count(), 1, "the reservation was forgotten");
    let (tally, _woken) = wakes();
    assert!(!waits(&mut other, &Waker::from(tally)));
}

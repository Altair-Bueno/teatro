use alloc::collections::VecDeque;
use alloc::rc::Rc;
use alloc::rc::Weak;
use core::cmp;
use core::fmt;
use core::future::Future;
use core::future::poll_fn;
use core::mem;
use core::task::Context;
use core::task::Poll;
use core::task::Waker;

use derive_where::derive_where;
use embassy_sync::blocking_mutex::raw::NoopRawMutex;
use embassy_sync::channel::Channel;
use embassy_sync::channel::TrySendError;
use teatro_silo::Capacity;
use teatro_silo::Channels;

use crate::lent::Lent;

/// [`Channels`] built on [`embassy_sync::channel::Channel`] with
/// [`NoopRawMutex`]: single-threaded channels whose ends are neither `Send`
/// nor `Sync`, for silos that stay on one executor.
///
/// Every channel allocates `N` slots and queues at most that many values, or
/// fewer when a smaller [`Capacity::Bounded`] is asked for. Senders waiting
/// for room are on the heap; see [capacity](crate#capacity).
// Embassy channels never close, so senders reach the queue through a shared
// token holding weak references to it and to the receiver's `open` token: the
// receiver owns the queue, closing drops `open` so that sending fails while
// queued values are still received, and dropping the receiver drops every
// queued value. When the token's last sender is gone it posts to a
// single-slot `closed` channel, which wakes the receiver to end once the
// queue is empty.
//
// Room is a second channel of `()` tokens, one per free slot, filled when the
// channel is made. A permit is a token taken from it: the token is given back
// when the receiver takes a value or when the permit is dropped unused, and a
// value sent through the permit spends it.
//
// An embassy channel keeps a single waker, so senders waiting for room keep
// theirs in a list, with one entry for each reservation that waits, not one
// for each task, in the order they came. A token given back goes to the first
// of them, which leaves the list and is the only one woken, and to the token
// channel when nobody waits. So while the channel is open, there are no free
// tokens as long as somebody waits, and nobody can overtake. A reservation
// that is dropped takes its entry with it, or gives back the token that it
// got and did not use. Closing and dropping the receiver take all the entries
// and wake them. The list is the only value of a third channel, of one, in
// every channel.
#[derive(Clone, Copy)]
pub struct EmbassyChannels<const N: usize>;

impl<const N: usize> fmt::Debug for EmbassyChannels<N> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("EmbassyChannels")
            .field("capacity", &N)
            .finish()
    }
}

struct Queue<T, const N: usize> {
    values: Channel<NoopRawMutex, T, N>,
    closed: Channel<NoopRawMutex, (), 1>,
    slots: Channel<NoopRawMutex, (), N>,
    /// Always holds its one value, except inside [`Queue::with_waiting`].
    waiting: Lent<Waiters>,
}

/// The senders waiting for room, each by the number of its reservation. The
/// numbers grow, so the entries are sorted by them.
#[derive(Default)]
struct Waiters {
    entries: VecDeque<(u64, Waker)>,
    next: u64,
}

impl Waiters {
    fn find(&self, id: u64) -> Option<usize> {
        self.entries
            .binary_search_by_key(&id, |(other, _)| *other)
            .ok()
    }

    /// Has the entry `id` hold `waker`, adding one at the end of the line, and
    /// its number to `id`, when that has none. Returns the waker not kept.
    fn queue(&mut self, id: &mut Option<u64>, waker: Waker) -> Option<Waker> {
        let Some(id) = *id else {
            self.entries.push_back((self.next, waker));
            *id = Some(self.next);
            self.next += 1;
            return None;
        };
        let at = self.find(id)?;
        let (_, queued) = self.entries.get_mut(at)?;
        if queued.will_wake(&waker) {
            return Some(waker);
        }
        Some(mem::replace(queued, waker))
    }

    fn pop(&mut self) -> Option<Waker> {
        let (_, waker) = self.entries.pop_front()?;
        self.free_if_empty();
        Some(waker)
    }

    fn remove(&mut self, id: u64) -> Option<Waker> {
        let (_, waker) = self.entries.remove(self.find(id)?)?;
        self.free_if_empty();
        Some(waker)
    }

    /// A crowd that is gone leaves no memory behind.
    fn free_if_empty(&mut self) {
        if self.entries.is_empty() {
            self.entries = VecDeque::new();
        }
    }
}

impl<T, const N: usize> Queue<T, N> {
    fn room(&self) -> usize {
        self.slots.len()
    }

    /// Hands room to the reservation that waited longest and wakes it, or
    /// keeps it free when none waits.
    fn give_back(&self) {
        let first = self.waiting.with(|waiting| {
            let first = waiting.pop();
            if first.is_none() {
                let _full_only_once_closed = self.slots.try_send(());
            }
            first
        });
        if let Some(waker) = first.flatten() {
            waker.wake();
        }
    }

    /// Wakes every sender waiting for room, for which the channel must be
    /// closed: one that lost its entry in an open channel owns room.
    fn end_waiting(&self) {
        let woken = self.waiting.with(|waiting| mem::take(&mut waiting.entries));
        for (_, waker) in woken.into_iter().flatten() {
            waker.wake();
        }
    }
}

/// The place in line of one reservation, given up when dropped, and with it
/// the room that it was given and did not take.
///
/// - Without `id`, it is not in line.
/// - With an `id` that has an entry among the waiting, it waits.
/// - With one that has none, it was given room, which is neither free nor
///   anybody else's, or the channel closed, and then room no longer matters.
struct Place<T, const N: usize> {
    queue: Weak<Queue<T, N>>,
    id: Option<u64>,
}

impl<T, const N: usize> Place<T, N> {
    /// Takes the room that this place was given, or room that is free if it is
    /// not in line, in which it is no longer then. `queue` must be open.
    fn take_room(&mut self, queue: &Queue<T, N>) -> bool {
        let Some(id) = self.id else {
            return queue.slots.try_receive().is_ok();
        };
        let given = queue.waiting.with(|waiting| waiting.find(id).is_none());
        let given = given.unwrap_or_default();
        if given {
            self.id = None;
        }
        given
    }
}

impl<T, const N: usize> Drop for Place<T, N> {
    fn drop(&mut self) {
        let Some(id) = self.id else {
            return;
        };
        let Some(queue) = self.queue.upgrade() else {
            return;
        };
        let waited = queue.waiting.with(|waiting| waiting.remove(id));
        if waited.is_some_and(|waker| waker.is_none()) {
            queue.give_back();
        }
    }
}

struct Senders<T, const N: usize> {
    queue: Weak<Queue<T, N>>,
    open: Weak<()>,
}

impl<T, const N: usize> Senders<T, N> {
    fn queue(&self) -> Option<Rc<Queue<T, N>>> {
        if self.open.strong_count() == 0 {
            return None;
        }
        self.queue.upgrade()
    }
}

impl<T, const N: usize> Drop for Senders<T, N> {
    fn drop(&mut self) {
        if let Some(queue) = self.queue.upgrade() {
            let _already_closed = queue.closed.try_send(());
        }
    }
}

/// Sending half of an [`EmbassyChannels`] channel.
#[derive_where(Clone, Debug)]
#[derive_where(skip_inner(Debug))]
pub struct EmbassySender<T, const N: usize>(Rc<Senders<T, N>>);

impl<T, const N: usize> EmbassySender<T, N> {
    fn place(&self) -> Place<T, N> {
        Place {
            queue: Weak::clone(&self.0.queue),
            id: None,
        }
    }

    /// Takes room, or has `place` wait for some in line and what `waker` makes
    /// woken once it was given some, which it then keeps for the next call.
    fn poll_reserve(
        &self,
        place: &mut Place<T, N>,
        waker: impl FnOnce() -> Waker,
    ) -> Poll<Option<EmbassyPermit<'_, T, N>>> {
        let permit = || {
            Poll::Ready(Some(EmbassyPermit {
                sender: self,
                armed: true,
            }))
        };
        let Some(queue) = self.0.queue() else {
            return Poll::Ready(None);
        };
        if place.take_room(&queue) {
            return permit();
        }
        let waker = waker();
        // Cloning a waker may have given room back, to this place or to nobody,
        // or closed the channel, so both are looked at again, with no foreign
        // code from here until the entry is in the list.
        let Some(queue) = self.0.queue() else {
            return Poll::Ready(None);
        };
        if place.take_room(&queue) {
            return permit();
        }
        let _dropped_with_the_list_back = queue
            .waiting
            .with(|waiting| waiting.queue(&mut place.id, waker));
        Poll::Pending
    }
}

/// Receiving half of an [`EmbassyChannels`] channel.
pub struct EmbassyReceiver<T, const N: usize> {
    queue: Rc<Queue<T, N>>,
    senders: Weak<Senders<T, N>>,
    open: Option<Rc<()>>,
}

impl<T, const N: usize> fmt::Debug for EmbassyReceiver<T, N> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("EmbassyReceiver")
    }
}

impl<T, const N: usize> Drop for EmbassyReceiver<T, N> {
    fn drop(&mut self) {
        self.open = None;
        self.queue.end_waiting();
    }
}

/// Room for one value in an [`EmbassyChannels`] channel, given back when
/// dropped.
pub struct EmbassyPermit<'a, T, const N: usize> {
    sender: &'a EmbassySender<T, N>,
    armed: bool,
}

impl<T, const N: usize> fmt::Debug for EmbassyPermit<'_, T, N> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("EmbassyPermit")
    }
}

impl<T, const N: usize> Drop for EmbassyPermit<'_, T, N> {
    fn drop(&mut self) {
        if self.armed
            && let Some(queue) = self.sender.0.queue.upgrade()
        {
            queue.give_back();
        }
    }
}

impl<const N: usize> Channels for EmbassyChannels<N> {
    type Sender<T: 'static> = EmbassySender<T, N>;
    type Receiver<T: 'static> = EmbassyReceiver<T, N>;
    type Permit<'a, T: 'static> = EmbassyPermit<'a, T, N>;

    fn channel<T: 'static>(capacity: Capacity) -> (Self::Sender<T>, Self::Receiver<T>) {
        let limit = match capacity {
            Capacity::Bounded(n) => cmp::min(n.get(), N),
            Capacity::Unbounded => N,
        };
        let queue = Rc::new(Queue {
            values: Channel::new(),
            closed: Channel::new(),
            slots: Channel::new(),
            waiting: Lent::new(Waiters::default()),
        });
        for _ in 0..limit {
            let _within_capacity = queue.slots.try_send(());
        }
        let open = Rc::new(());
        let senders = Rc::new(Senders {
            queue: Rc::downgrade(&queue),
            open: Rc::downgrade(&open),
        });
        let receiver = EmbassyReceiver {
            queue,
            senders: Rc::downgrade(&senders),
            open: Some(open),
        };
        (EmbassySender(senders), receiver)
    }

    fn try_send<T: 'static>(sender: &Self::Sender<T>, value: T) -> Result<(), T> {
        let Some(queue) = sender.0.queue() else {
            return Err(value);
        };
        if queue.slots.try_receive().is_err() {
            return Err(value);
        }
        queue
            .values
            .try_send(value)
            .map_err(|TrySendError::Full(value)| {
                queue.give_back();
                value
            })
    }

    fn reserve<T: 'static>(
        sender: &Self::Sender<T>,
    ) -> impl Future<Output = Option<Self::Permit<'_, T>>> {
        let mut place = sender.place();
        poll_fn(move |cx| sender.poll_reserve(&mut place, || cx.waker().clone()))
    }

    fn try_reserve<T: 'static>(sender: &Self::Sender<T>) -> Option<Self::Permit<'_, T>> {
        let queue = sender.0.queue()?;
        queue.slots.try_receive().ok()?;
        Some(EmbassyPermit {
            sender,
            armed: true,
        })
    }

    fn send<T: 'static>(mut permit: Self::Permit<'_, T>, value: T) {
        permit.armed = false;
        if let Some(queue) = permit.sender.0.queue() {
            let _full_cannot_happen_with_a_token = queue.values.try_send(value);
        }
    }

    fn close<T: 'static>(receiver: &mut Self::Receiver<T>) {
        receiver.open = None;
        receiver.queue.end_waiting();
    }

    fn room<T: 'static>(sender: &Self::Sender<T>) -> Option<usize> {
        sender.0.queue().map(|queue| queue.room())
    }

    fn try_recv<T: 'static>(receiver: &mut Self::Receiver<T>) -> Option<T> {
        let value = receiver.queue.values.try_receive().ok();
        if value.is_some() {
            receiver.queue.give_back();
        }
        value
    }

    fn poll_recv<T: 'static>(
        receiver: &mut Self::Receiver<T>,
        cx: &mut Context<'_>,
    ) -> Poll<Option<T>> {
        let queue = &receiver.queue;
        if let Poll::Ready(value) = queue.values.poll_receive(cx) {
            queue.give_back();
            return Poll::Ready(Some(value));
        }
        let ended = receiver.open.is_none()
            || receiver.senders.strong_count() == 0
            || queue.closed.poll_receive(cx).is_ready();
        if ended {
            return Poll::Ready(Self::try_recv(receiver));
        }
        Poll::Pending
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    type Three = EmbassyChannels<3>;

    /// A channel of one that holds a value.
    fn full() -> (EmbassySender<(), 3>, EmbassyReceiver<(), 3>) {
        let (sender, receiver) = Three::channel(Capacity::ONE);
        assert_eq!(Three::try_send(&sender, ()), Ok(()));
        (sender, receiver)
    }

    fn waits(sender: &EmbassySender<(), 3>, place: &mut Place<(), 3>) -> bool {
        sender
            .poll_reserve(place, || Waker::noop().clone())
            .is_pending()
    }

    /// Polls `place` with a waker whose clone runs `foreign`. Returns `Ready`
    /// with whether there is a permit, which is dropped.
    fn poll(
        sender: &EmbassySender<(), 3>,
        place: &mut Place<(), 3>,
        foreign: impl FnOnce(),
    ) -> Poll<bool> {
        let polled = sender.poll_reserve(place, || {
            foreign();
            Waker::noop().clone()
        });
        polled.map(|permit| permit.is_some())
    }

    #[test]
    fn a_new_reservation_takes_the_room_that_the_clone_of_its_waker_gives_back() {
        let (sender, mut receiver) = full();
        let mut place = sender.place();
        assert_eq!(
            poll(&sender, &mut place, || assert!(
                Three::try_recv(&mut receiver).is_some()
            )),
            Poll::Ready(true)
        );
        assert_eq!(Three::room(&sender), Some(1));
    }

    #[test]
    fn a_waiting_reservation_takes_the_room_that_the_clone_of_its_waker_gives_back() {
        let (sender, mut receiver) = full();
        let mut place = sender.place();
        assert!(waits(&sender, &mut place));
        assert_eq!(
            poll(&sender, &mut place, || assert!(
                Three::try_recv(&mut receiver).is_some()
            )),
            Poll::Ready(true)
        );
        assert_eq!(Three::room(&sender), Some(1));
    }

    #[test]
    fn room_that_the_clone_of_a_waker_gives_back_goes_to_who_waited_longest() {
        let (sender, mut receiver) = full();
        let (mut first, mut second) = (sender.place(), sender.place());
        assert!(waits(&sender, &mut first));
        assert_eq!(
            poll(&sender, &mut second, || assert!(
                Three::try_recv(&mut receiver).is_some()
            )),
            Poll::Pending
        );
        assert!(!waits(&sender, &mut first));
        assert!(!waits(&sender, &mut second), "the permit was dropped");
    }

    #[test]
    fn a_reservation_ends_when_the_clone_of_its_waker_closes_the_channel() {
        for waited in [false, true] {
            let (sender, mut receiver) = full();
            let mut place = sender.place();
            assert!(!waited || waits(&sender, &mut place));
            let closed = poll(&sender, &mut place, || Three::close(&mut receiver));
            assert_eq!(closed, Poll::Ready(false), "waited: {waited}");
        }
    }

    #[test]
    fn a_reservation_ends_when_the_clone_of_its_waker_drops_the_receiver() {
        for waited in [false, true] {
            let (sender, receiver) = full();
            let mut place = sender.place();
            assert!(!waited || waits(&sender, &mut place));
            let dropped = poll(&sender, &mut place, || drop(receiver));
            assert_eq!(dropped, Poll::Ready(false), "waited: {waited}");
        }
    }
}

#![expect(
    clippy::redundant_pub_crate,
    reason = "rustc's unreachable_pub asks for pub(crate) on crate-internal items"
)]

use alloc::rc::Rc;
use alloc::rc::Weak;
use alloc::vec::Vec;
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

/// [`Channels`] built on [`embassy_sync::channel::Channel`] with
/// [`NoopRawMutex`]: single-threaded channels whose ends are neither `Send`
/// nor `Sync`, for silos that stay on one executor.
///
/// # Capacity
///
/// Every channel allocates a buffer of `N` slots with it, whatever the
/// capacity asked for, and queues at most:
///
/// - `min(n, N)` values for [`Capacity::Bounded(n)`](Capacity::Bounded),
///   counting the queued values against that limit;
/// - `N` values for [`Capacity::Unbounded`].
///
/// `N` is therefore the largest number of values any queue of the silo
/// holds at once, including those configured as unbounded.
///
/// A [`Binding`](teatro_silo::Binding) built on these channels therefore needs
/// `N` of at least 3, as [`Channels::channel`] asks of it;
/// [`Embassy`](crate::Embassy) does not build with less.
///
/// # Ends
///
/// Embassy channels never close, so senders reach the queue through a
/// shared token holding weak references to it and to the receiver's
/// `open` token: the receiver owns the queue, closing drops `open` so that
/// sending fails while queued values are still received, and dropping the
/// receiver drops every queued value. When the token's last sender is gone
/// it posts to a single-slot `closed` channel, which wakes the receiver to
/// end once the queue is empty.
///
/// # Reservations
///
/// Room is a second channel of `()` tokens, one per free slot, filled when
/// the channel is made. A permit is a token taken from it: the token goes
/// back when the receiver takes a value or when the permit is dropped
/// unused, and a value sent through the permit spends it.
///
/// An embassy channel keeps a single waker, so senders waiting for room
/// keep theirs in a list, with one entry for each reservation that waits,
/// not one for each task. A reservation that is dropped takes its entry with
/// it. A token given back, closing and dropping the receiver take all the
/// entries and wake them: waking one would lose the room if that one had
/// stopped waiting. Those that find no room then queue again.
///
/// The list is the only value of a third channel, of one, in every channel.
/// Its entries, 16 bytes each on thumbv7em, are on the heap: there are as
/// many as reservations waiting at once, which `N` does not bound. The list
/// keeps its size until the next wake, which frees it, so it is allocated
/// again as senders queue again. A reservation looks through the list for
/// its entry, so a token given back while `n` wait costs in the order of
/// `n` squared comparisons.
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
    waiting: Channel<NoopRawMutex, Waiters, 1>,
}

/// The senders waiting for room, each by the number of its reservation.
#[derive(Default)]
struct Waiters {
    entries: Vec<(u64, Waker)>,
    next: u64,
}

impl Waiters {
    /// Has the entry `id` hold `waker`, giving `id` a number and adding the
    /// entry where either is missing, and returns the waker not kept.
    fn queue(&mut self, id: &mut Option<u64>, waker: Waker) -> Option<Waker> {
        let id = *id.get_or_insert_with(|| {
            let id = self.next;
            self.next = id.wrapping_add(1);
            id
        });
        let Some((_, queued)) = self.entries.iter_mut().find(|(other, _)| *other == id) else {
            self.entries.push((id, waker));
            return None;
        };
        if queued.will_wake(&waker) {
            return Some(waker);
        }
        Some(mem::replace(queued, waker))
    }

    fn remove(&mut self, id: u64) -> Option<Waker> {
        let at = self.entries.iter().position(|(other, _)| *other == id)?;
        Some(self.entries.remove(at).1)
    }
}

impl<T, const N: usize> Queue<T, N> {
    fn room(&self) -> usize {
        self.slots.len()
    }

    fn give_back(&self) {
        let _all_slots_free = self.slots.try_send(());
        self.wake_waiting();
    }

    /// Changes the list of the senders waiting for room.
    ///
    /// Cloning, waking and dropping a waker run foreign code, which may come
    /// back here, so `change` does none of these: it hands out the wakers it
    /// takes, for after the list is back.
    fn with_waiting<R>(&self, change: impl FnOnce(&mut Waiters) -> R) -> Option<R> {
        let mut waiting = self.waiting.try_receive().ok()?;
        let changed = change(&mut waiting);
        let _just_taken_from_there = self.waiting.try_send(waiting);
        Some(changed)
    }

    /// Wakes every sender waiting for room. Those that queue meanwhile are
    /// left for the next call.
    fn wake_waiting(&self) {
        let woken = self.with_waiting(|waiting| mem::take(&mut waiting.entries));
        for (_, waker) in woken.into_iter().flatten() {
            waker.wake();
        }
    }
}

/// The entry of one reservation among the senders waiting for room, removed
/// when dropped.
pub(crate) struct Place<T, const N: usize> {
    queue: Weak<Queue<T, N>>,
    id: Option<u64>,
}

impl<T, const N: usize> Drop for Place<T, N> {
    fn drop(&mut self) {
        if let Some(id) = self.id
            && let Some(queue) = self.queue.upgrade()
        {
            let _dropped_with_the_list_back = queue.with_waiting(|waiting| waiting.remove(id));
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
    pub(crate) fn place(&self) -> Place<T, N> {
        Place {
            queue: Weak::clone(&self.0.queue),
            id: None,
        }
    }

    /// Takes room, or has `cx` woken once there may be some, for as long as
    /// `place` lives.
    pub(crate) fn poll_reserve(
        &self,
        place: &mut Place<T, N>,
        cx: &Context<'_>,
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
        if queue.slots.try_receive().is_ok() {
            return permit();
        }
        let waker = cx.waker().clone();
        // The clone may have given room back or closed the channel, so both
        // are looked at again, with no foreign code from here until the
        // entry is in the list.
        let Some(queue) = self.0.queue() else {
            return Poll::Ready(None);
        };
        if queue.slots.try_receive().is_ok() {
            return permit();
        }
        let _dropped_with_the_list_back =
            queue.with_waiting(|waiting| waiting.queue(&mut place.id, waker));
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
        self.queue.wake_waiting();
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
            waiting: Channel::new(),
        });
        let _empty_until_now = queue.waiting.try_send(Waiters::default());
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
        poll_fn(move |cx| sender.poll_reserve(&mut place, cx))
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
        receiver.queue.wake_waiting();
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

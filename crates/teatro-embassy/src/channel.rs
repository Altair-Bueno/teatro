use alloc::rc::Rc;
use alloc::rc::Weak;
use core::cmp;
use core::fmt;
use core::future::Future;
use core::future::poll_fn;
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
/// queue theirs in a third channel, each task once. A token given back,
/// closing and dropping the receiver wake them all: waking one would lose
/// the room if that one had stopped waiting. The first to run takes the
/// token and the others wait again. The third channel holds `N` wakers, two
/// pointers each, in every channel. When more than `N` tasks wait, the one
/// finding it full queues its waker in place of the oldest, and only then
/// wakes that one, whose wake may itself give room back. So none is
/// forgotten, but they keep waking each other until enough of them are
/// served.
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
    waiting: Channel<NoopRawMutex, Waker, N>,
}

impl<T, const N: usize> Queue<T, N> {
    fn room(&self) -> usize {
        self.slots.len()
    }

    fn give_back(&self) {
        let _all_slots_free = self.slots.try_send(());
        self.wake_waiting();
    }

    /// Wakes every sender waiting for room. Those that queue meanwhile
    /// looked for room when it was already there.
    fn wake_waiting(&self) {
        for _ in 0..self.waiting.len() {
            if let Ok(waiting) = self.waiting.try_receive() {
                waiting.wake();
            }
        }
    }

    /// Has `waker` woken by the next [`Queue::wake_waiting`].
    fn wait(&self, waker: &Waker) {
        let mut queued = false;
        for _ in 0..self.waiting.len() {
            if let Ok(waiting) = self.waiting.try_receive() {
                queued |= waiting.will_wake(waker);
                let _just_taken_from_there = self.waiting.try_send(waiting);
            }
        }
        if queued {
            return;
        }
        if let Err(TrySendError::Full(waker)) = self.waiting.try_send(waker.clone()) {
            let oldest = self.waiting.try_receive();
            let _just_taken_from_there = self.waiting.try_send(waker);
            if let Ok(oldest) = oldest {
                oldest.wake();
            }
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
        poll_fn(move |cx| {
            let Some(queue) = sender.0.queue() else {
                return Poll::Ready(None);
            };
            if queue.slots.try_receive().is_err() {
                queue.wait(cx.waker());
                return Poll::Pending;
            }
            Poll::Ready(Some(EmbassyPermit {
                sender,
                armed: true,
            }))
        })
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

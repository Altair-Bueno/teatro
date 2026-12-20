use core::fmt;
use core::future::Future;
use core::task::Context;
use core::task::Poll;

use teatro_silo::Capacity;
use teatro_silo::Channels;

/// A multi-producer, multi-consumer queue that [`Emulated`] builds
/// [`Channels`] from, twice per channel: once for values and once for the
/// tokens of free slots.
pub trait Backend: 'static {
    /// Sending half.
    type Tx<T: 'static>: Clone;
    /// Receiving half.
    type Rx<T: 'static>: Clone;
    /// What `poll_recv` polls.
    type Poller<T: 'static>;

    /// A queue of up to `capacity` values.
    fn bounded<T: 'static>(capacity: usize) -> (Self::Tx<T>, Self::Rx<T>);

    /// A queue without a bound.
    fn unbounded<T: 'static>() -> (Self::Tx<T>, Self::Rx<T>);

    /// What `poll_recv` polls, for `rx`.
    fn poller<T: 'static>(rx: &Self::Rx<T>) -> Self::Poller<T>;

    /// Queue `value` without waiting.
    ///
    /// # Errors
    ///
    /// Hands `value` back when the queue is full or closed.
    fn try_send<T: 'static>(tx: &Self::Tx<T>, value: T) -> Result<(), T>;

    /// Take a value without waiting.
    fn try_recv<T: 'static>(rx: &Self::Rx<T>) -> Option<T>;

    /// Wait for a value: `None` once the queue is closed and empty.
    fn recv<T: 'static>(rx: &Self::Rx<T>) -> impl Future<Output = Option<T>>;

    /// Poll for a value: `Ready(None)` once the queue is closed and empty.
    fn poll_recv<T: 'static>(poller: &mut Self::Poller<T>, cx: &mut Context<'_>)
    -> Poll<Option<T>>;

    /// Refuse further values, keeping those queued receivable.
    fn close_tx<T: 'static>(tx: &Self::Tx<T>);

    /// Refuse further values, keeping those queued receivable.
    fn close_rx<T: 'static>(rx: &Self::Rx<T>);

    /// The queue is closed or has no receivers left.
    fn is_closed<T: 'static>(tx: &Self::Tx<T>) -> bool;

    /// How many values are queued.
    fn len<T: 'static>(rx: &Self::Rx<T>) -> usize;
}

/// [`Channels`] over the queues of backend `B`, with `reserve` emulated by a
/// second queue holding one token per free slot: a producer takes a token to
/// reserve, and the token returns when the receiver takes the value or the
/// permit is dropped.
pub struct Emulated<B>(core::marker::PhantomData<fn() -> B>);

impl<B> fmt::Debug for Emulated<B> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("Emulated")
    }
}

struct Slots<B: Backend> {
    take: B::Rx<()>,
    give: B::Tx<()>,
}

impl<B: Backend> Clone for Slots<B> {
    fn clone(&self) -> Self {
        Self {
            take: self.take.clone(),
            give: self.give.clone(),
        }
    }
}

/// Sending half of an [`Emulated`] channel.
pub struct Sender<B: Backend, T: 'static> {
    data: B::Tx<T>,
    slots: Option<Slots<B>>,
}

impl<B: Backend, T: 'static> Clone for Sender<B, T> {
    fn clone(&self) -> Self {
        Self {
            data: self.data.clone(),
            slots: self.slots.clone(),
        }
    }
}

impl<B: Backend, T: 'static> fmt::Debug for Sender<B, T> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("Sender")
    }
}

/// Receiving half of an [`Emulated`] channel.
pub struct Receiver<B: Backend, T: 'static> {
    data: B::Rx<T>,
    poller: B::Poller<T>,
    give: Option<B::Tx<()>>,
}

impl<B: Backend, T: 'static> fmt::Debug for Receiver<B, T> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("Receiver")
    }
}

impl<B: Backend, T: 'static> Receiver<B, T> {
    fn give_back(&self) {
        if let Some(give) = &self.give {
            let _ = B::try_send(give, ());
        }
    }
}

impl<B: Backend, T: 'static> Drop for Receiver<B, T> {
    fn drop(&mut self) {
        B::close_rx(&self.data);
        if let Some(give) = &self.give {
            B::close_tx(give);
        }
    }
}

/// Room for one value in an [`Emulated`] channel.
pub struct Permit<'a, B: Backend, T: 'static> {
    sender: &'a Sender<B, T>,
    armed: bool,
}

impl<B: Backend, T: 'static> fmt::Debug for Permit<'_, B, T> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("Permit")
    }
}

impl<B: Backend, T: 'static> Drop for Permit<'_, B, T> {
    fn drop(&mut self) {
        if self.armed
            && let Some(slots) = &self.sender.slots
        {
            let _ = B::try_send(&slots.give, ());
        }
    }
}

pub(super) async fn reserve<B: Backend, T: 'static>(
    sender: &Sender<B, T>,
) -> Option<Permit<'_, B, T>> {
    if let Some(slots) = &sender.slots {
        B::recv(&slots.take).await?;
    }
    if B::is_closed(&sender.data) {
        if let Some(slots) = &sender.slots {
            let _ = B::try_send(&slots.give, ());
        }
        return None;
    }
    Some(Permit {
        sender,
        armed: true,
    })
}

impl<B: Backend> Channels for Emulated<B> {
    type Sender<T: 'static> = Sender<B, T>;
    type Receiver<T: 'static> = Receiver<B, T>;
    type Permit<'a, T: 'static> = Permit<'a, B, T>;

    fn channel<T: 'static>(capacity: Capacity) -> (Self::Sender<T>, Self::Receiver<T>) {
        match capacity {
            Capacity::Bounded(capacity) => {
                let capacity = capacity.get();
                let (data_tx, data_rx) = B::bounded(capacity);
                let (give, take) = B::bounded(capacity);
                for _ in 0..capacity {
                    assert!(B::try_send(&give, ()).is_ok());
                }
                let poller = B::poller(&data_rx);
                (
                    Sender {
                        data: data_tx,
                        slots: Some(Slots {
                            take,
                            give: give.clone(),
                        }),
                    },
                    Receiver {
                        data: data_rx,
                        poller,
                        give: Some(give),
                    },
                )
            }
            Capacity::Unbounded => {
                let (data_tx, data_rx) = B::unbounded();
                let poller = B::poller(&data_rx);
                (
                    Sender {
                        data: data_tx,
                        slots: None,
                    },
                    Receiver {
                        data: data_rx,
                        poller,
                        give: None,
                    },
                )
            }
        }
    }

    fn try_send<T: 'static>(sender: &Self::Sender<T>, value: T) -> Result<(), T> {
        if let Some(slots) = &sender.slots
            && B::try_recv(&slots.take).is_none()
        {
            return Err(value);
        }
        B::try_send(&sender.data, value).inspect_err(|_| {
            if let Some(slots) = &sender.slots {
                let _ = B::try_send(&slots.give, ());
            }
        })
    }

    fn reserve<T: 'static>(
        sender: &Self::Sender<T>,
    ) -> impl Future<Output = Option<Self::Permit<'_, T>>> {
        reserve(sender)
    }

    fn send<T: 'static>(mut permit: Self::Permit<'_, T>, value: T) {
        permit.armed = false;
        drop(B::try_send(&permit.sender.data, value));
    }

    fn close<T: 'static>(receiver: &mut Self::Receiver<T>) {
        B::close_rx(&receiver.data);
        if let Some(give) = &receiver.give {
            B::close_tx(give);
        }
    }

    fn room<T: 'static>(sender: &Self::Sender<T>) -> Option<usize> {
        if B::is_closed(&sender.data) {
            return None;
        }
        Some(
            sender
                .slots
                .as_ref()
                .map_or(usize::MAX, |slots| B::len(&slots.take)),
        )
    }

    fn try_recv<T: 'static>(receiver: &mut Self::Receiver<T>) -> Option<T> {
        let value = B::try_recv(&receiver.data)?;
        receiver.give_back();
        Some(value)
    }

    fn poll_recv<T: 'static>(
        receiver: &mut Self::Receiver<T>,
        cx: &mut Context<'_>,
    ) -> Poll<Option<T>> {
        let polled = B::poll_recv(&mut receiver.poller, cx);
        if matches!(polled, Poll::Ready(Some(_))) {
            receiver.give_back();
        }
        polled
    }
}

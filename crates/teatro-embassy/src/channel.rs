use alloc::sync::Arc;
use core::fmt;
use core::marker::PhantomData;
use core::task::{Context, Poll, Waker};

use embassy_sync::blocking_mutex::Mutex;
use embassy_sync::blocking_mutex::raw::RawMutex;
use embassy_sync::channel::{Channel, TrySendError};
use teatro_silo::Channels;

/// [`Channels`] built on [`embassy_sync::channel::Channel`]: each channel
/// holds at most `N` values in a buffer allocated with it, behind lock `M`.
///
/// Embassy channels never close, so each one is paired with a count of its
/// senders and whether its receiver is alive: sending fails once the
/// receiver is gone, whose drop also drops everything still queued, and
/// receiving ends once every sender is gone.
///
/// The engine creates every channel through the same constructor, so `N`
/// bounds request mailboxes and single-reply channels alike.
pub struct EmbassyChannels<M, const N: usize>(PhantomData<fn() -> M>);

impl<M, const N: usize> fmt::Debug for EmbassyChannels<M, N> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("EmbassyChannels")
            .field("capacity", &N)
            .finish()
    }
}

struct Ends {
    senders: usize,
    receiving: bool,
    closed: Option<Waker>,
}

struct Shared<M: RawMutex, T, const N: usize> {
    queue: Channel<M, T, N>,
    ends: Mutex<M, Ends>,
}

/// Sending half of an [`EmbassyChannels`] channel.
pub struct EmbassySender<M: RawMutex, T, const N: usize>(Arc<Shared<M, T, N>>);

/// Receiving half of an [`EmbassyChannels`] channel.
pub struct EmbassyReceiver<M: RawMutex, T, const N: usize>(Arc<Shared<M, T, N>>);

impl<M: RawMutex, T, const N: usize> fmt::Debug for EmbassySender<M, T, N> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("EmbassySender")
    }
}

impl<M: RawMutex, T, const N: usize> fmt::Debug for EmbassyReceiver<M, T, N> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("EmbassyReceiver")
    }
}

impl<M: RawMutex, T, const N: usize> Clone for EmbassySender<M, T, N> {
    fn clone(&self) -> Self {
        self.0.ends.lock(|ends| ends.senders += 1);
        Self(Arc::clone(&self.0))
    }
}

impl<M: RawMutex, T, const N: usize> Drop for EmbassySender<M, T, N> {
    fn drop(&mut self) {
        let closed = self.0.ends.lock(|ends| {
            ends.senders -= 1;
            if ends.senders == 0 {
                ends.closed.take()
            } else {
                None
            }
        });
        if let Some(waker) = closed {
            waker.wake();
        }
    }
}

impl<M: RawMutex, T, const N: usize> Drop for EmbassyReceiver<M, T, N> {
    fn drop(&mut self) {
        self.0.ends.lock(|ends| ends.receiving = false);
        while let Ok(value) = self.0.queue.try_receive() {
            drop(value);
        }
    }
}

impl<M: RawMutex + 'static, const N: usize> Channels for EmbassyChannels<M, N> {
    type Sender<T: 'static> = EmbassySender<M, T, N>;
    type Receiver<T: 'static> = EmbassyReceiver<M, T, N>;

    fn channel<T: 'static>() -> (Self::Sender<T>, Self::Receiver<T>) {
        let shared = Arc::new(Shared {
            queue: Channel::new(),
            ends: Mutex::new(Ends {
                senders: 1,
                receiving: true,
                closed: None,
            }),
        });
        (EmbassySender(Arc::clone(&shared)), EmbassyReceiver(shared))
    }

    fn try_send<T: 'static>(sender: &Self::Sender<T>, value: T) -> Result<(), T> {
        let shared = &sender.0;
        shared.ends.lock(|ends| {
            if ends.receiving {
                shared
                    .queue
                    .try_send(value)
                    .map_err(|TrySendError::Full(value)| value)
            } else {
                Err(value)
            }
        })
    }

    fn room<T: 'static>(sender: &Self::Sender<T>) -> Option<usize> {
        let shared = &sender.0;
        shared
            .ends
            .lock(|ends| ends.receiving.then(|| shared.queue.free_capacity()))
    }

    fn try_recv<T: 'static>(receiver: &mut Self::Receiver<T>) -> Option<T> {
        receiver.0.queue.try_receive().ok()
    }

    fn poll_recv<T: 'static>(
        receiver: &mut Self::Receiver<T>,
        cx: &mut Context<'_>,
    ) -> Poll<Option<T>> {
        let shared = &receiver.0;
        if let Poll::Ready(value) = shared.queue.poll_receive(cx) {
            return Poll::Ready(Some(value));
        }
        shared.ends.lock(|ends| {
            if ends.senders == 0 {
                Poll::Ready(shared.queue.try_receive().ok())
            } else {
                if !ends
                    .closed
                    .as_ref()
                    .is_some_and(|waker| waker.will_wake(cx.waker()))
                {
                    ends.closed = Some(cx.waker().clone());
                }
                Poll::Pending
            }
        })
    }
}

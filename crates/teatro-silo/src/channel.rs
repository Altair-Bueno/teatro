use alloc::collections::VecDeque;
use alloc::sync::Arc;
use core::fmt;
use core::marker::PhantomData;
use core::task::{Context, Poll, Waker};

use lock_api::{Mutex, RawMutex};

use crate::binding::Channels;

/// Unbounded [`Channels`] built from a queue behind lock `R`, for bindings
/// whose executor has no channels of its own, or whose channels need a
/// static capacity.
pub struct LockedChannels<R>(PhantomData<fn() -> R>);

impl<R> fmt::Debug for LockedChannels<R> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("LockedChannels")
    }
}

struct State<T> {
    queue: VecDeque<T>,
    waker: Option<Waker>,
    senders: usize,
    receiving: bool,
}

/// Sending half of a [`LockedChannels`] channel.
pub struct LockedSender<R: RawMutex, T>(Arc<Mutex<R, State<T>>>);

/// Receiving half of a [`LockedChannels`] channel.
pub struct LockedReceiver<R: RawMutex, T>(Arc<Mutex<R, State<T>>>);

impl<R: RawMutex, T> fmt::Debug for LockedSender<R, T> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("LockedSender")
    }
}

impl<R: RawMutex, T> fmt::Debug for LockedReceiver<R, T> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("LockedReceiver")
    }
}

impl<R: RawMutex, T> Clone for LockedSender<R, T> {
    fn clone(&self) -> Self {
        self.0.lock().senders += 1;
        Self(Arc::clone(&self.0))
    }
}

impl<R: RawMutex, T> Drop for LockedSender<R, T> {
    fn drop(&mut self) {
        let waker = {
            let mut state = self.0.lock();
            state.senders -= 1;
            if state.senders == 0 {
                state.waker.take()
            } else {
                None
            }
        };
        if let Some(waker) = waker {
            waker.wake();
        }
    }
}

impl<R: RawMutex, T> Drop for LockedReceiver<R, T> {
    fn drop(&mut self) {
        let drained = {
            let mut state = self.0.lock();
            state.receiving = false;
            core::mem::take(&mut state.queue)
        };
        drop(drained);
    }
}

impl<R: RawMutex + 'static> Channels for LockedChannels<R> {
    type Sender<T: 'static> = LockedSender<R, T>;
    type Receiver<T: 'static> = LockedReceiver<R, T>;

    fn channel<T: 'static>() -> (Self::Sender<T>, Self::Receiver<T>) {
        let state = Arc::new(Mutex::new(State {
            queue: VecDeque::new(),
            waker: None,
            senders: 1,
            receiving: true,
        }));
        (LockedSender(Arc::clone(&state)), LockedReceiver(state))
    }

    fn try_send<T: 'static>(sender: &Self::Sender<T>, value: T) -> Result<(), T> {
        let waker = {
            let mut state = sender.0.lock();
            if !state.receiving {
                return Err(value);
            }
            state.queue.push_back(value);
            state.waker.take()
        };
        if let Some(waker) = waker {
            waker.wake();
        }
        Ok(())
    }

    fn room<T: 'static>(sender: &Self::Sender<T>) -> Option<usize> {
        sender.0.lock().receiving.then_some(usize::MAX)
    }

    fn try_recv<T: 'static>(receiver: &mut Self::Receiver<T>) -> Option<T> {
        receiver.0.lock().queue.pop_front()
    }

    fn poll_recv<T: 'static>(
        receiver: &mut Self::Receiver<T>,
        cx: &mut Context<'_>,
    ) -> Poll<Option<T>> {
        let mut state = receiver.0.lock();
        if let Some(value) = state.queue.pop_front() {
            Poll::Ready(Some(value))
        } else if state.senders == 0 {
            Poll::Ready(None)
        } else {
            state.waker = Some(cx.waker().clone());
            Poll::Pending
        }
    }
}

use alloc::vec::Vec;
use core::convert::Infallible;
use core::fmt;
use core::future::{Future, poll_fn};
use core::task::{Poll, Waker};

use futures_util::stream::{FuturesUnordered, StreamExt as _};
use lock_api::{Mutex, RawMutex};

use crate::binding::LocalTask;

struct Incoming {
    tasks: Vec<LocalTask>,
    waker: Option<Waker>,
}

/// Runs every task handed to it inside the single future returned by
/// [`run`](Self::run), for executors that cannot spawn tasks at runtime,
/// such as embassy's statically allocated tasks.
///
/// A binding implements [`SpawnLocal`](crate::SpawnLocal) by calling
/// [`spawn`](Self::spawn), and one executor task drives
/// [`run`](Self::run) forever.
pub struct LocalDriver<R: RawMutex> {
    incoming: Mutex<R, Incoming>,
}

impl<R: RawMutex> fmt::Debug for LocalDriver<R> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("LocalDriver")
    }
}

impl<R: RawMutex> Default for LocalDriver<R> {
    fn default() -> Self {
        Self::new()
    }
}

impl<R: RawMutex> LocalDriver<R> {
    /// A driver with no tasks.
    #[must_use]
    pub const fn new() -> Self {
        Self {
            incoming: Mutex::new(Incoming {
                tasks: Vec::new(),
                waker: None,
            }),
        }
    }

    /// Queue `task` for [`run`](Self::run).
    pub fn spawn(&self, task: LocalTask) {
        let waker = {
            let mut incoming = self.incoming.lock();
            incoming.tasks.push(task);
            incoming.waker.take()
        };
        if let Some(waker) = waker {
            waker.wake();
        }
    }

    /// Drive every queued task, and those queued later, forever.
    pub fn run(&self) -> impl Future<Output = Infallible> + '_ {
        let mut running = FuturesUnordered::new();
        poll_fn(move |cx| {
            loop {
                let fresh = {
                    let mut incoming = self.incoming.lock();
                    incoming.waker = Some(cx.waker().clone());
                    core::mem::take(&mut incoming.tasks)
                };
                running.extend(fresh);
                while let Poll::Ready(Some(())) = running.poll_next_unpin(cx) {}
                if self.incoming.lock().tasks.is_empty() {
                    return Poll::Pending;
                }
            }
        })
    }
}

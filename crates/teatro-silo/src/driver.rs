use core::convert::Infallible;
use core::fmt;
use core::future::Future;
use core::future::poll_fn;
use core::task::Poll;

use futures_util::stream::FuturesUnordered;
use futures_util::stream::StreamExt as _;

use crate::binding::Capacity;
use crate::binding::Channels;
use crate::binding::LocalTask;

/// Hands tasks to a [`LocalTasks`] runner over a channel of `C`, for
/// executors that cannot spawn tasks at runtime, such as embassy's
/// statically allocated tasks.
///
/// A binding implements [`SpawnLocal`](crate::SpawnLocal) by calling
/// [`spawn`](Self::spawn), and one executor task drives the runner forever.
pub struct LocalDriver<C: Channels> {
    tasks: C::Sender<LocalTask>,
}

/// Runs every task its [`LocalDriver`]s hand it, inside one future.
pub struct LocalTasks<C: Channels> {
    tasks: C::Receiver<LocalTask>,
}

impl<C: Channels> fmt::Debug for LocalDriver<C> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("LocalDriver")
    }
}

impl<C: Channels> fmt::Debug for LocalTasks<C> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("LocalTasks")
    }
}

impl<C: Channels> Clone for LocalDriver<C> {
    fn clone(&self) -> Self {
        Self {
            tasks: self.tasks.clone(),
        }
    }
}

impl<C: Channels> LocalDriver<C> {
    /// A driver queueing up to `capacity` tasks not yet picked up by its
    /// runner.
    #[must_use]
    pub fn new(capacity: Capacity) -> (Self, LocalTasks<C>) {
        let (tasks, queue) = C::channel(capacity);
        (Self { tasks }, LocalTasks { tasks: queue })
    }

    /// Queue `task` for the runner.
    ///
    /// # Errors
    ///
    /// Hands `task` back when the queue is full or the runner is gone.
    pub fn spawn(&self, task: LocalTask) -> Result<(), LocalTask> {
        C::try_send(&self.tasks, task)
    }
}

impl<C: Channels> LocalTasks<C> {
    /// Drive every queued task, and those queued later, forever.
    pub fn run(mut self) -> impl Future<Output = Infallible> {
        let mut running = FuturesUnordered::new();
        poll_fn(move |cx| {
            while let Poll::Ready(Some(task)) = C::poll_recv(&mut self.tasks, cx) {
                running.push(task);
            }
            while let Poll::Ready(Some(())) = running.poll_next_unpin(cx) {}
            Poll::Pending
        })
    }
}

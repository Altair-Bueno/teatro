use core::convert::Infallible;
use core::fmt;
use core::future::Future;
use core::future::poll_fn;
use core::task::Poll;

use derive_where::derive_where;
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
/// [`spawn`](Self::spawn) and [`offer`](Self::offer), and one executor task
/// drives the runner forever.
#[derive_where(Clone)]
pub struct LocalDriver<C: Channels> {
    tasks: C::Sender<LocalTask>,
}

impl<C: Channels> fmt::Debug for LocalDriver<C> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("LocalDriver")
    }
}

/// Runs every task its [`LocalDriver`]s hand it, inside one future.
pub struct LocalTasks<C: Channels> {
    tasks: C::Receiver<LocalTask>,
}

impl<C: Channels> fmt::Debug for LocalTasks<C> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("LocalTasks")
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

    /// Queue `task` for the runner, waiting while the queue is full. The
    /// runner empties the queue each time it runs, whatever its tasks wait
    /// for, so room comes without any of them having to end.
    ///
    /// # Errors
    ///
    /// Hands `task` back once the runner is gone.
    pub async fn offer(&self, task: LocalTask) -> Result<(), LocalTask> {
        match C::reserve(&self.tasks).await {
            Some(permit) => {
                C::send(permit, task);
                Ok(())
            }
            None => Err(task),
        }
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

//! The tasks a binding was handed, which it can end.

#![expect(
    clippy::redundant_pub_crate,
    reason = "rustc's unreachable_pub asks for pub(crate) on crate-internal items"
)]

use core::future::Future;
use core::pin::Pin;
use core::task::Context;
use core::task::Poll;
use core::task::Waker;

use pin_project_lite::pin_project;
use tokio_util::sync::CancellationToken;
use tokio_util::sync::WaitForCancellationFutureOwned;
use tokio_util::task::TaskTracker;
use tokio_util::task::task_tracker::TaskTrackerToken;

/// The tasks of one binding. A clone has none yet, and ends its own only.
#[derive(Debug)]
pub(crate) struct Tasks {
    /// Counts each task until its future is dropped, and is closed once their
    /// end was asked for.
    running: TaskTracker,
    /// Wakes the tasks that wait as their end is asked for.
    end: CancellationToken,
}

impl Clone for Tasks {
    fn clone(&self) -> Self {
        Self::new()
    }
}

impl Tasks {
    pub(crate) fn new() -> Self {
        Self {
            running: TaskTracker::new(),
            end: CancellationToken::new(),
        }
    }

    /// `task`, for the runtime to run as one of these, until their end is
    /// asked for.
    ///
    /// # Errors
    ///
    /// Hands `task` back once it was.
    pub(crate) fn hold<F>(&self, task: F) -> Result<Held<F>, F>
    where
        F: Future<Output = ()> + Unpin,
    {
        // Counted before the tracker is looked at, so an end asked for
        // meanwhile either is seen here or waits for this task.
        let token = self.running.token();
        if self.running.is_closed() {
            return Err(task);
        }
        Ok(Held {
            task,
            asked: self.end.clone().cancelled_owned(),
            woken: None,
            token,
        })
    }

    /// Ends them, and waits until the last is dropped.
    pub(crate) async fn end(&self) {
        self.running.close();
        self.end.cancel();
        self.running.wait().await;
    }
}

pin_project! {
    /// A task of a binding, which is over once their end was asked for.
    ///
    /// `CancellationToken::run_until_cancelled` polls the task before it looks
    /// at the token, and a task must not run again after its end.
    pub(crate) struct Held<F> {
        task: F,
        #[pin]
        asked: WaitForCancellationFutureOwned,
        // What `asked` was last polled with.
        woken: Option<Waker>,
        // The last field, so that the task is dropped before it counts as
        // over.
        token: TaskTrackerToken,
    }
}

impl<F: Future<Output = ()> + Unpin> Future for Held<F> {
    type Output = ();

    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<()> {
        let this = self.project();
        // Polling `asked` takes a lock that all tasks share, so it is done
        // once for each waker, and only the tracker, an atomic, is looked at
        // each time.
        if !this.woken.as_ref().is_some_and(|w| w.will_wake(cx.waker())) {
            if this.asked.poll(cx).is_ready() {
                return Poll::Ready(());
            }
            *this.woken = Some(cx.waker().clone());
        }
        if this.token.task_tracker().is_closed() {
            return Poll::Ready(());
        }
        Pin::new(this.task).poll(cx)
    }
}

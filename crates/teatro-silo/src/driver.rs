use alloc::rc::Rc;
use alloc::rc::Weak;
use alloc::vec::Vec;
use core::fmt;
use core::future::Future;
use core::future::poll_fn;
use core::pin::Pin;
use core::task::Context;
use core::task::Poll;

use futures_util::stream::FuturesUnordered;
use futures_util::stream::StreamExt as _;

use crate::binding::Capacity;
use crate::binding::Channels;
use crate::binding::Handles;
use crate::binding::LocalTask;

/// The [`Handles`] of a binding whose silo stays on one thread, counted with
/// [`Rc`].
#[derive(Debug)]
pub enum CountedLocal {}

impl Handles for CountedLocal {
    type Ref<T: 'static> = Rc<T>;
    type Weak<T: 'static> = Weak<T>;

    fn share<T: 'static>(value: T) -> Rc<T> {
        Rc::new(value)
    }

    fn weaken<T: 'static>(strong: &Rc<T>) -> Weak<T> {
        Rc::downgrade(strong)
    }

    fn upgrade<T: 'static>(weak: &Weak<T>) -> Option<Rc<T>> {
        weak.upgrade()
    }
}

/// Hands tasks to a [`LocalTasks`] runner over a channel of `C`, for
/// executors that cannot spawn tasks at runtime, such as embassy's
/// statically allocated tasks.
///
/// A binding implements [`SpawnLocal`](crate::SpawnLocal) by calling
/// [`spawn`](Self::spawn) and [`offer`](Self::offer), and
/// [`Binding::end`](crate::Binding::end) by calling [`end`](Self::end). One
/// executor task drives the runner.
///
/// A clone hands its tasks to the same runner, but they are its own: ending
/// the tasks of one driver leaves those of the others.
pub struct LocalDriver<C: Channels> {
    orders: C::Sender<Order<C>>,
    group: Rc<Group<C>>,
}

/// What a driver asks of the runner.
enum Order<C: Channels> {
    Run(Rc<Group<C>>, LocalTask),
    /// Drop the tasks of the groups that ended, and then this sender, which
    /// is how whoever waits hears of it.
    End(C::Sender<()>),
    /// The last driver that could hand over a task is gone.
    Gone,
}

/// The tasks of one driver.
struct Group<C: Channels> {
    /// Full once the end of these tasks was asked for. No task may run again
    /// from then on, also while the queue has no room for [`Order::End`].
    ended: C::Sender<Weak<()>>,
    /// Keeps `ended` open.
    _open: C::Receiver<Weak<()>>,
    /// Held once by the runner and by each group, and weakly by each group
    /// that ended, so that the runner knows whether any other is left.
    census: Rc<()>,
}

impl<C: Channels> Group<C> {
    fn new(census: Rc<()>) -> Rc<Self> {
        let (ended, open) = C::channel(Capacity::ONE);
        Rc::new(Self {
            ended,
            _open: open,
            census,
        })
    }

    fn end(&self) {
        let _asked_before = C::try_send(&self.ended, Rc::downgrade(&self.census));
    }

    fn has_ended(&self) -> bool {
        C::room(&self.ended) == Some(0)
    }
}

/// A task, which is over once its group ended.
struct Member<C: Channels> {
    group: Rc<Group<C>>,
    task: LocalTask,
}

impl<C: Channels> Future for Member<C> {
    type Output = ();

    fn poll(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<()> {
        if self.group.has_ended() {
            return Poll::Ready(());
        }
        self.task.as_mut().poll(cx)
    }
}

/// A group and its tasks that are not over.
type Running<C> = (Rc<Group<C>>, FuturesUnordered<Member<C>>);

impl<C: Channels> Clone for LocalDriver<C> {
    fn clone(&self) -> Self {
        Self {
            orders: self.orders.clone(),
            group: Group::new(Rc::clone(&self.group.census)),
        }
    }
}

impl<C: Channels> Drop for LocalDriver<C> {
    fn drop(&mut self) {
        // While another driver may hand over a task, the runner goes on, and
        // the room in the queue is for that one. Besides this group, if it did
        // not end, only the runner and the groups that ended are counted then.
        // Tasks of a dropped driver count for it until they are over, and the
        // runner looks again as they end.
        let census = &self.group.census;
        let own = usize::from(!self.group.has_ended());
        if Rc::strong_count(census) == Rc::weak_count(census) + 1 + own {
            // What fills a full queue wakes the runner too.
            let _full = C::try_send(&self.orders, Order::Gone);
        }
    }
}

impl<C: Channels> fmt::Debug for LocalDriver<C> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("LocalDriver")
    }
}

/// Runs every task its [`LocalDriver`]s hand it, inside one future.
pub struct LocalTasks<C: Channels> {
    orders: C::Receiver<Order<C>>,
    census: Rc<()>,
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
        let (orders, queue) = C::channel(capacity);
        let census = Rc::new(());
        let driver = Self {
            orders,
            group: Group::new(Rc::clone(&census)),
        };
        let tasks = LocalTasks {
            orders: queue,
            census,
        };
        (driver, tasks)
    }

    /// Queue `task` for the runner.
    ///
    /// # Errors
    ///
    /// Hands `task` back when the queue is full, the runner is gone or the
    /// tasks of this driver [ended](Self::end).
    pub fn spawn(&self, task: LocalTask) -> Result<(), LocalTask> {
        self.queue(self.open(C::try_reserve(&self.orders)), task)
    }

    /// Queue `task` for the runner, waiting while the queue is full. The
    /// runner empties the queue each time it runs, whatever its tasks wait
    /// for, so room comes without any of them having to end.
    ///
    /// # Errors
    ///
    /// Hands `task` back once the runner is gone or the tasks of this driver
    /// [ended](Self::end).
    pub async fn offer(&self, task: LocalTask) -> Result<(), LocalTask> {
        self.queue(self.open(C::reserve(&self.orders).await), task)
    }

    /// `room`, unless the runner went after it was given: what is sent then
    /// may stay in the channel for as long as the driver.
    fn open<'a>(&self, room: Option<C::Permit<'a, Order<C>>>) -> Option<C::Permit<'a, Order<C>>> {
        room.filter(|_| C::room(&self.orders).is_some())
    }

    fn queue(
        &self,
        room: Option<C::Permit<'_, Order<C>>>,
        task: LocalTask,
    ) -> Result<(), LocalTask> {
        match room {
            Some(room) if !self.group.has_ended() => {
                C::send(room, Order::Run(Rc::clone(&self.group), task));
                Ok(())
            }
            Some(_) | None => Err(task),
        }
    }

    /// End the tasks handed to this very driver, and wait until the runner
    /// dropped them, as [`Binding::end`](crate::Binding::end) asks.
    pub async fn end(&self) {
        self.group.end();
        let (dropping, mut dropped) = C::channel(Capacity::ONE);
        // A runner that is gone dropped every task.
        if let Some(room) = self.open(C::reserve(&self.orders).await) {
            C::send(room, Order::End(dropping));
            let _sender_gone = C::recv(&mut dropped).await;
        }
    }
}

impl<C: Channels> LocalTasks<C> {
    /// Drive every queued task, and those queued later, until none can come:
    /// each driver [ended](LocalDriver::end), or was dropped and its tasks
    /// are over.
    pub async fn run(mut self) {
        let mut groups = Vec::<Running<C>>::new();
        poll_fn(|cx| {
            let mut told = Vec::new();
            while let Poll::Ready(Some(order)) = C::poll_recv(&mut self.orders, cx) {
                match order {
                    Order::Run(group, task) => {
                        let member = Member { group, task };
                        let known = groups
                            .iter()
                            .find(|(group, _)| Rc::ptr_eq(group, &member.group));
                        if let Some((_, tasks)) = known {
                            tasks.push(member);
                        } else {
                            let group = Rc::clone(&member.group);
                            groups.push((group, FuturesUnordered::from_iter([member])));
                        }
                    }
                    Order::End(waits) => told.push(waits),
                    Order::Gone => {}
                }
            }
            groups.retain(|(group, _)| !group.has_ended());
            drop(told);
            for (_, tasks) in &mut groups {
                while let Poll::Ready(Some(())) = tasks.poll_next_unpin(cx) {}
            }
            groups.retain(|(_, tasks)| !tasks.is_empty());
            // One of the strong references is the runner's.
            if Rc::strong_count(&self.census) - 1 == Rc::weak_count(&self.census) {
                Poll::Ready(())
            } else {
                Poll::Pending
            }
        })
        .await;
    }
}

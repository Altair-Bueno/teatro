//! A clock written from scratch, with only what the engine offers everybody.

use alloc::boxed::Box;
use alloc::vec::Vec;
use core::future::Future;
use core::future::ready;
use core::pin::pin;
use core::time::Duration;

use duplicate::duplicate;
use futures_util::FutureExt as _;
use futures_util::future::Either;
use futures_util::future::select;
use teatro::Grain;
use teatro::GrainId;
use teatro::Handle;
use teatro::NoReply;
use teatro::Pinned;
use teatro::system::Spawn;
use teatro::system::SpawnApi;
use teatro_silo::Binding;
use teatro_silo::Capacity;
use teatro_silo::Channels;
use teatro_silo::Client;
use teatro_silo::ClockApi;
use teatro_silo::ClockFlavor;
use teatro_silo::Cx;
use teatro_silo::Local;
use teatro_silo::LocalTask;
use teatro_silo::Silo as _;
use teatro_silo::SiloHandle;
use teatro_silo::Told;
use teatro_silo::clock::Asking;
use teatro_silo::clock::ClockFull;
use teatro_silo::clock::Ended;
use teatro_silo::clock::Flush;
use teatro_silo::clock::Flushed;
use teatro_silo::clock::Missed;
use teatro_silo::clock::Settle;
use teatro_silo::clock::Sleeping;
use teatro_silo::clock::Slots;
use teatro_silo::clock::Tick;
use teatro_silo::clock::WakeAt;

use crate::Kit;

type Sender<B> = <<B as Binding>::Channels as Channels>::Sender<()>;
type Receiver<B> = <<B as Binding>::Channels as Channels>::Receiver<()>;
type Waking = <Local as ClockFlavor>::Wake;
type Turn<B> = Cx<Kit<B>, ClockApi<Local>>;

/// One grain a [`ListClock`] wakes.
struct Entry<B: Binding> {
    wake: Box<Waking>,
    asking: Asking,
    /// Ends the task that sleeps until the deadline as it is dropped. That task
    /// drops the other end once the deadline came.
    timer: Option<Sender<B>>,
    lost: bool,
}

impl<B: Binding> Entry<B> {
    /// Whether the deadline of the grain is still to come.
    fn asleep(&self) -> bool {
        let timer = self.timer.as_ref();
        timer.is_some_and(|timer| B::Channels::room(timer).is_some())
    }
}

/// A clock that keeps its grains in a list, and a task for each deadline.
#[derive(teatro::Dispatch)]
pub(crate) struct ListClock<B: Binding> {
    /// The wait before a grain that did not answer is told again.
    retry: Duration,
    entries: Vec<Entry<B>>,
    /// The number of the entry made last.
    last: u64,
    flushed: bool,
    /// The drains that wait until no grain is being told.
    settling: Vec<Box<<Local as ClockFlavor>::Settled>>,
    /// The first end has no room any more, in the tasks that hold a copy, once
    /// the clock and so the second end is gone.
    alive: (Sender<B>, Receiver<B>),
}

impl<B: Binding> Grain for ListClock<B> {
    type Interface = ClockApi<Local>;
    type Error = NoReply;
}

impl<B: Binding> Pinned for ListClock<B> {}

/// Have the spawner of `silo` run `task`, without waiting for room.
fn spawn<B: Binding>(silo: &SiloHandle<Kit<B>>, task: LocalTask) -> Result<(), ClockFull> {
    let spawner = GrainId::<SpawnApi<LocalTask>>::new(());
    let client = Client::new(silo);
    let handing = client.post_local(&spawner, Spawn(task));
    match handing.now_or_never() {
        Some(Ok(())) => Ok(()),
        Some(Err(_)) | None => Err(ClockFull),
    }
}

impl<B: Binding> ListClock<B> {
    pub(crate) fn new(retry: Duration) -> Self {
        Self {
            retry,
            entries: Vec::new(),
            last: 0,
            flushed: false,
            settling: Vec::new(),
            alive: B::Channels::channel(Capacity::ONE),
        }
    }

    fn position(&self, wake: &Waking) -> Option<usize> {
        let same = |entry: &Entry<B>| entry.wake.same(wake.as_any());
        self.entries.iter().position(same)
    }

    /// Start a task that tells the grain of `wake` at `at` that it is due.
    fn sleep(
        &self,
        silo: &SiloHandle<Kit<B>>,
        wake: &Waking,
        at: Duration,
    ) -> Result<Sender<B>, ClockFull> {
        let (timer, mut let_go) = B::Channels::channel::<()>(Capacity::ONE);
        let due = wake.due(self.retry);
        let slept = silo.binding().sleep_until(at);
        let sleeping = async move {
            let ended = pin!(B::Channels::recv(&mut let_go));
            matches!(select(ended, pin!(slept)).await, Either::Right(_))
        };
        // The end of the channel goes with `sleeping`, before the grain hears.
        let task: LocalTask = Box::pin(async move {
            if sleeping.await {
                due.await;
            }
        });
        spawn(silo, task).map(|()| timer)
    }

    /// The task that tells the grain of `wake` as its silo drains.
    fn tell(&self, silo: &SiloHandle<Kit<B>>, wake: Box<Waking>, asking: Asking) -> LocalTask {
        let (alive, retry) = (self.alive.0.clone(), self.retry);
        let silo = silo.clone();
        Box::pin(async move {
            let mut told = wake.tell().await;
            while told == Told::Missed && B::Channels::room(&alive).is_some() {
                silo.binding().sleep(retry).await;
                told = wake.tell().await;
            }
            let clock = GrainId::<ClockApi<Local>>::new(());
            let ended = Ended { wake, asking, told };
            // The suite gives this clock a mailbox without a bound. A binding
            // that bounds it all the same refuses this only after a whole
            // response timeout, and a clock for such a silo sends it again.
            let _clock_gone = Client::new(&silo).post_local(&clock, ended).await.is_err();
        })
    }

    fn wake_at(
        &mut self,
        WakeAt { at, wake }: WakeAt<Local>,
        silo: &SiloHandle<Kit<B>>,
    ) -> Result<(), ClockFull> {
        let found = self.position(&*wake);
        let Some(at) = at else {
            if let Some(found) = found {
                self.entries.swap_remove(found);
                self.settle_all();
            }
            return Ok(());
        };
        if self.flushed && found.is_some() {
            return Ok(());
        }
        let asking = Asking(self.last + 1);
        let timer = if self.flushed {
            spawn(silo, self.tell(silo, wake.another(), asking))?;
            None
        } else {
            Some(self.sleep(silo, &*wake, at)?)
        };
        if let Some(entry) = found.and_then(|found| self.entries.get_mut(found)) {
            entry.timer = timer;
            return Ok(());
        }
        self.last = asking.0;
        self.entries.push(Entry {
            wake,
            asking,
            timer,
            lost: false,
        });
        Ok(())
    }

    fn missed(&mut self, Missed { wake }: Missed<Local>, silo: &SiloHandle<Kit<B>>) {
        let found = self.position(&*wake).filter(|_| !self.flushed);
        let entry = found.and_then(|found| self.entries.get(found));
        if entry.is_some_and(|entry| !entry.asleep()) {
            let at = Some(silo.binding().now().saturating_add(self.retry));
            // Without room for the task, nothing tells the grain again until it
            // asks anew or its silo drains. A clock for more than this suite
            // would try again.
            let _no_room = self.wake_at(WakeAt { at, wake }, silo).is_err();
        }
    }

    fn flush(&mut self, Flush { hand_over }: Flush<Local>, silo: &SiloHandle<Kit<B>>) {
        self.flushed = true;
        for entry in &mut self.entries {
            entry.timer = None;
        }
        let held = self.entries.iter().filter(|entry| !entry.lost);
        let due = held
            .map(|entry| self.tell(silo, entry.wake.another(), entry.asking))
            .collect();
        let sleeper = None;
        hand_over(Flushed { due, sleeper });
    }

    fn ended(&mut self, Ended { wake, asking, told }: Ended<Local>, _: &SiloHandle<Kit<B>>) {
        let found = self.position(&*wake);
        let entry = found.and_then(|found| Some((found, self.entries.get_mut(found)?)));
        if let Some((found, entry)) = entry.filter(|(_, entry)| entry.asking == asking) {
            if told == Told::Lost {
                entry.lost = true;
            } else {
                self.entries.swap_remove(found);
            }
        }
        self.settle_all();
    }

    fn settle(&mut self, Settle { told }: Settle<Local>, _: &SiloHandle<Kit<B>>) {
        self.settling.push(told);
        self.settle_all();
    }

    /// Tell the drains that wait how many grains were lost, once no other is
    /// held.
    fn settle_all(&mut self) {
        if self.entries.iter().any(|entry| !entry.lost) {
            return;
        }
        let mut heard = false;
        for told in self.settling.drain(..) {
            heard |= told(self.entries.len());
        }
        if heard {
            self.entries.clear();
        }
    }

    fn slots(&self, _: Slots, _: &SiloHandle<Kit<B>>) -> usize {
        self.entries.len()
    }

    fn sleeping(&self, _: Sleeping, _: &SiloHandle<Kit<B>>) -> bool {
        self.entries.iter().any(Entry::asleep)
    }
}

duplicate! {
    [
        message             takes;
        [Missed<Local>]     [missed];
        [Flush<Local>]      [flush];
        [Ended<Local>]      [ended];
        [Settle<Local>]     [settle];
    ]
    impl<B: Binding> Handle<message, Turn<B>> for ListClock<B> {
        fn handle(
            &mut self,
            msg: message,
            cx: &mut Turn<B>,
        ) -> impl Future<Output = Result<(), NoReply>> {
            self.takes(msg, &cx.silo_handle());
            ready(Ok(()))
        }
    }
}

duplicate! {
    [
        message             answer                      answers;
        [WakeAt<Local>]     [Result<(), ClockFull>]     [wake_at];
        [Slots]             [usize]                     [slots];
        [Sleeping]          [bool]                      [sleeping];
    ]
    impl<B: Binding> Handle<message, Turn<B>> for ListClock<B> {
        fn handle(
            &mut self,
            msg: message,
            cx: &mut Turn<B>,
        ) -> impl Future<Output = Result<answer, NoReply>> {
            ready(Ok(self.answers(msg, &cx.silo_handle())))
        }
    }
}

/// Its own tasks send none.
impl<B: Binding> Handle<Tick, Turn<B>> for ListClock<B> {
    fn handle(&mut self, _: Tick, _: &mut Turn<B>) -> impl Future<Output = Result<(), NoReply>> {
        ready(Ok(()))
    }
}

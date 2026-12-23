//! What a pinned grain, or a pool of them, still has to serve, and the
//! drains that wait for it.

use alloc::collections::VecDeque;
use alloc::vec::Vec;
use core::pin::pin;
use core::task::Context;
use core::task::Poll;
use core::time::Duration;

use futures_util::future::Either;
use futures_util::future::select;
use teatro::CallError;
use teatro::GrainInterface;

use crate::binding::Binding as _;
use crate::binding::Capacity;
use crate::binding::Channels as _;
use crate::binding::Silo;
use crate::host::Ask;
use crate::host::Asker;
use crate::host::Asks;
use crate::host::Awaited;
use crate::host::ChannelsOf;
use crate::host::Done;
use crate::host::Drained;
use crate::host::Envelope;
use crate::host::Inbox;
use crate::host::Reply;
use crate::host::Shut;
use crate::host::Sight;
use crate::host::Stopper;
use crate::spawner::GaveUp;

/// A drain waiting for what a grain had when it heard of it.
struct Waiting<S: Silo> {
    /// How many drains the grain had heard of before this one.
    before: usize,
    /// How many of them did not finish yet.
    left: usize,
    told: Done<S>,
}

/// The drains that wait for one kind of what a grain has under way.
struct Tally<S: Silo> {
    /// How many drains were heard of.
    heard: usize,
    waiting: Vec<Waiting<S>>,
}

impl<S: Silo> Tally<S> {
    const fn new() -> Self {
        Self {
            heard: 0,
            waiting: Vec::new(),
        }
    }

    /// A drain waits for the `left` under way now: `told` hears of each.
    fn count(&mut self, left: usize, told: Done<S>) {
        if left > 0 {
            let before = self.heard;
            self.waiting.push(Waiting { before, left, told });
        }
        self.heard += 1;
    }

    /// One that began when `heard` drains had been heard of finished: tell
    /// those that wait for it, and let those go that wait for nothing more.
    fn finish(&mut self, heard: usize) {
        self.waiting.retain_mut(|waiting| {
            if heard <= waiting.before {
                waiting.left -= 1;
                let _drain_gone = ChannelsOf::<S>::try_send(&waiting.told, ());
            }
            waiting.left > 0
        });
    }
}

type Ending<S, T> = <ChannelsOf<S> as crate::binding::Channels>::Receiver<T>;

/// What a grain started and does not run itself, until it is found to have
/// ended.
struct Started<S: Silo, T: 'static> {
    /// Where each tells that it ended, with how many drains its grain had
    /// heard of as it started.
    endings: Vec<(usize, Ending<S, T>)>,
    /// How many there may be before the ended ones are looked for.
    most: usize,
}

impl<S: Silo, T: 'static> Started<S, T> {
    const fn new() -> Self {
        Self {
            endings: Vec::new(),
            most: 1,
        }
    }

    const fn len(&self) -> usize {
        self.endings.len()
    }

    fn start(
        &mut self,
        ending: Ending<S, T>,
        tally: &mut Tally<S>,
        cx: &mut Context<'_>,
        last: impl FnMut(T),
    ) {
        self.endings.push((tally.heard, ending));
        if self.len() > self.most {
            self.sweep(tally, cx, last);
            self.most = self.len().saturating_mul(2).max(1);
        }
    }

    /// Let go of those that ended, handing what each told to `last`, and be
    /// woken as another does. Each tells so as it ends, which is read without
    /// waiting: an executor may have a task that polls many channels come back
    /// later, although they are closed.
    fn sweep(&mut self, tally: &mut Tally<S>, cx: &mut Context<'_>, mut last: impl FnMut(T)) {
        self.endings.retain_mut(|(heard, ending)| {
            let told = match ChannelsOf::<S>::try_recv(ending) {
                Some(told) => Some(told),
                None => match ChannelsOf::<S>::poll_recv(ending, cx) {
                    Poll::Ready(told) => told,
                    Poll::Pending => return true,
                },
            };
            if let Some(told) = told {
                last(told);
            }
            tally.finish(*heard);
            false
        });
    }
}

/// What a grain remembers of a request it took, until it finished.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct Ticket {
    /// How many drains the grain had heard of when it took the request.
    heard: usize,
    /// Whether nobody would [learn](crate::host::Sink::unwatched) that the
    /// request never ran.
    unwatched: bool,
}

/// A request taken from a mailbox, with what is handed back as it finishes;
/// `None` once the mailbox closed and is empty.
pub(crate) type Taken<T, I, S, R> = Option<(T, Envelope<I, S, R>)>;

/// The requests of a pinned grain or pool. A drain waits for what the grain
/// had taken, or its mailbox held, as it was heard, and not for what keeps
/// coming.
pub(crate) struct Backlog<I: GrainInterface, S: Silo, R: 'static> {
    inbox: Inbox<I, S, R>,
    /// How much the inbox holds at once.
    mailbox: Capacity,
    /// Ends once the silo's drains are gone.
    asks: Option<Asks<S>>,
    /// What the mailbox held as a drain was heard, which goes first.
    queued: VecDeque<(Ticket, Envelope<I, S, R>)>,
    /// How many requests were taken and did not finish yet.
    running: usize,
    /// How many of those are unwatched.
    unwatched: usize,
    /// The drains that wait for requests and for stateless activations.
    served: Tally<S>,
    /// The stateless activations an activator started.
    started: Started<S, ()>,
    /// The drains that wait for tasks.
    carried: Tally<S>,
    /// The tasks a spawner started, or its mailbox held as a drain was heard,
    /// that carry the outcomes of calls.
    tasks: Started<S, Result<Reply, CallError>>,
    /// When one of those last gave up its outcome.
    gave_up: Option<Duration>,
}

/// Keeps in `latest` when a task last gave up the outcome it carried, by what
/// the tasks tell as they end.
fn given_up(latest: &mut Option<Duration>) -> impl FnMut(Result<Reply, CallError>) {
    |told| {
        let gave_up = told.ok().and_then(|told| told.0.downcast::<GaveUp>().ok());
        *latest = (*latest).max(gave_up.map(|gave_up| gave_up.0));
    }
}

impl<I: GrainInterface, S: Silo, R: 'static> Backlog<I, S, R> {
    pub(crate) const fn new(inbox: Inbox<I, S, R>, asks: Asks<S>, mailbox: Capacity) -> Self {
        Self {
            inbox,
            mailbox,
            asks: Some(asks),
            queued: VecDeque::new(),
            running: 0,
            unwatched: 0,
            served: Tally::new(),
            started: Started::new(),
            carried: Tally::new(),
            tasks: Started::new(),
            gave_up: None,
        }
    }

    /// Note that the grain took `envelope`, whichever way it came.
    pub(crate) fn take<T>(&mut self, envelope: &Envelope<I, S, T>) -> Ticket {
        let ticket = self.ticket(envelope);
        self.begin(ticket);
        ticket
    }

    fn ticket<T>(&self, envelope: &Envelope<I, S, T>) -> Ticket {
        Ticket {
            heard: self.served.heard,
            unwatched: envelope.sink.unwatched(),
        }
    }

    const fn begin(&mut self, ticket: Ticket) {
        self.running += 1;
        if ticket.unwatched {
            self.unwatched += 1;
        }
    }

    /// The next request, once the drains were [heard](Self::hear); `None`
    /// once the mailbox closed and is empty.
    pub(crate) fn poll_next(&mut self, cx: &mut Context<'_>) -> Poll<Taken<Ticket, I, S, R>> {
        self.hear(cx);
        if let Some((ticket, envelope)) = self.queued.pop_front() {
            self.begin(ticket);
            return Poll::Ready(Some((ticket, envelope)));
        }
        ChannelsOf::<S>::poll_recv(&mut self.inbox, cx).map(|next| {
            next.map(|mut envelope| {
                self.carry(&mut envelope, cx);
                (self.take(&envelope), envelope)
            })
        })
    }

    /// Count the task `envelope` asks for, if drains wait for it, from now
    /// until it ended.
    fn carry(&mut self, envelope: &mut Envelope<I, S, R>, cx: &mut Context<'_>) {
        if let Some(ending) = envelope.outlasted.take() {
            let note = given_up(&mut self.gave_up);
            self.tasks.start(ending, &mut self.carried, cx, note);
        }
    }

    fn sweep_tasks(&mut self, cx: &mut Context<'_>) {
        let note = given_up(&mut self.gave_up);
        self.tasks.sweep(&mut self.carried, cx, note);
    }

    /// Hear the drains, also while a turn runs: one that waits is told of
    /// every request that finishes, and one that looks what is left.
    pub(crate) fn hear(&mut self, cx: &mut Context<'_>) {
        while let Some(asks) = &mut self.asks {
            match ChannelsOf::<S>::poll_recv(asks, cx) {
                Poll::Ready(Some(Ask::Wait(told))) => {
                    self.started.sweep(&mut self.served, cx, drop);
                    self.queue(cx);
                    let left = self.running + self.queued.len() + self.started.len();
                    self.served.count(left, told);
                }
                Poll::Ready(Some(Ask::Carried(told))) => {
                    self.sweep_tasks(cx);
                    self.queue(cx);
                    self.carried.count(self.tasks.len(), told);
                }
                Poll::Ready(Some(Ask::Look(told))) => {
                    self.started.sweep(&mut self.served, cx, drop);
                    self.sweep_tasks(cx);
                    self.queue(cx);
                    let started = self.started.len() + self.tasks.len();
                    let sight = Sight {
                        unfinished: self.unwatched + self.unwatched_queued() + started,
                        gave_up: self.gave_up,
                    };
                    let _drain_gone = ChannelsOf::<S>::try_send(&told, sight);
                }
                Poll::Ready(Some(Ask::Started(ending))) => {
                    self.started.start(ending, &mut self.served, cx, drop);
                }
                Poll::Ready(None) => self.asks = None,
                Poll::Pending => break,
            }
        }
        if !self.served.waiting.is_empty() {
            self.started.sweep(&mut self.served, cx, drop);
        }
        if !self.carried.waiting.is_empty() {
            self.sweep_tasks(cx);
        }
    }

    /// Take in what the mailbox holds, and no more than it can hold at once.
    /// What senders on other threads add meanwhile to one without a bound is
    /// taken in too, for as long as they are faster.
    fn queue(&mut self, cx: &mut Context<'_>) {
        let most = self.mailbox.limit().unwrap_or(usize::MAX);
        for _ in 0..most {
            let Some(mut envelope) = ChannelsOf::<S>::try_recv(&mut self.inbox) else {
                return;
            };
            self.carry(&mut envelope, cx);
            self.queued.push_back((self.ticket(&envelope), envelope));
        }
    }

    fn unwatched_queued(&self) -> usize {
        let unwatched = |(ticket, _): &&(Ticket, _)| ticket.unwatched;
        self.queued.iter().filter(unwatched).count()
    }

    /// The request of `ticket` finished.
    pub(crate) fn finish(&mut self, ticket: Ticket) {
        self.running -= 1;
        if ticket.unwatched {
            self.unwatched -= 1;
        }
        self.served.finish(ticket.heard);
    }
}

/// Wait until the pinned grains and pools that `asked` reach are done with
/// what they had, of the kind `ask` names, when they heard of this, and tell
/// whether they are: by `until`, the end of the drain's window, or, without
/// one, before nothing of any of them finished for the response timeout. The
/// rest stays with the grains, which go on.
pub(crate) async fn settle<S: Silo>(
    silo: &'static S,
    asked: &[Asker<S>],
    ask: Awaited<S>,
    until: Option<Duration>,
) -> Drained {
    let (told, mut finished) = ChannelsOf::<S>::channel(Capacity::Unbounded);
    for asked in asked {
        let _grain_gone = ChannelsOf::<S>::try_send(asked, ask(told.clone()));
    }
    drop(told);
    Drained {
        cut_short: !outlast::<S, _>(silo, &mut finished, until, drop).await,
        ..Drained::default()
    }
}

/// Have the silo's ingress, which `shutters` reach, take no more of what `what`
/// says from peers, and wait until what it took before was handed on, or its
/// outcome left; whether that happened as for [`settle`].
pub(crate) async fn shut<S: Silo>(
    silo: &'static S,
    shutters: &[(Shut, Stopper<S>)],
    what: Shut,
    until: Option<Duration>,
) -> Drained {
    let (told, mut finished) = ChannelsOf::<S>::channel(Capacity::ONE);
    for (_, shutter) in shutters.iter().filter(|(shut, _)| *shut == what) {
        let _ingress_gone = ChannelsOf::<S>::try_send(shutter, told.clone());
    }
    drop(told);
    Drained {
        cut_short: !outlast::<S, _>(silo, &mut finished, until, drop).await,
        ..Drained::default()
    }
}

/// How many one-way messages the pinned grain or pool that `ask` reaches runs,
/// or its mailbox holds, now, and how many outcomes its tasks carry. The
/// report is cut short when one of those tasks gave its outcome up since the
/// drain `began`, and when the grain does not say within the response timeout.
pub(crate) async fn look<S: Silo>(silo: &'static S, ask: Asker<S>, began: Duration) -> Drained {
    let (told, mut tells) = ChannelsOf::<S>::channel(Capacity::ONE);
    let mut unfinished = 0;
    let mut lost = false;
    let silent = ChannelsOf::<S>::try_send(&ask, Ask::Look(told)).is_ok()
        && !outlast::<S, _>(silo, &mut tells, None, |sight: Sight| {
            unfinished = sight.unfinished;
            lost = sight.gave_up.is_some_and(|gave_up| gave_up >= began);
        })
        .await;
    Drained {
        cut_short: silent || lost,
        unfinished,
        ..Drained::default()
    }
}

/// Read what comes on `heard` until it ends, telling `each`; whether it did
/// by `until`, or, without it, before nothing came for the response timeout.
async fn outlast<S: Silo, T: 'static>(
    silo: &'static S,
    heard: &mut <ChannelsOf<S> as crate::binding::Channels>::Receiver<T>,
    until: Option<Duration>,
    mut each: impl FnMut(T),
) -> bool {
    loop {
        let wait = until.map_or(silo.config().response_timeout, |until| {
            until.saturating_sub(silo.binding().now())
        });
        let lapsed = pin!(silo.binding().sleep(wait));
        match select(ChannelsOf::<S>::recv(heard), lapsed).await {
            Either::Left((Some(told), _)) => each(told),
            Either::Left((None, _)) => return true,
            Either::Right(_) => return false,
        }
    }
}

//! What a pinned grain, or a pool of them, still has to serve, and the
//! drains that wait for it.

use alloc::collections::VecDeque;
use alloc::vec::Vec;
use core::pin::pin;
use core::task::Context;
use core::task::Poll;
use core::task::Waker;
use core::time::Duration;

use futures_util::future::Either;
use futures_util::future::join;
use futures_util::future::join_all;
use futures_util::future::select;
use teatro::CallError;
use teatro::GrainInterface;

use crate::binding::Binding as _;
use crate::binding::Capacity;
use crate::binding::Channels as _;
use crate::binding::Silo;
use crate::delivery;
use crate::delivery::Delivery;
use crate::handle::SiloHandle;
use crate::handle::Waiting;
use crate::host::Ask;
use crate::host::Asker;
use crate::host::Asks;
use crate::host::Awaited;
use crate::host::ChannelsOf;
use crate::host::Done;
use crate::host::Drained;
use crate::host::Envelope;
use crate::host::Inbox;
use crate::host::Mailbox;
use crate::host::Reply;
use crate::host::Shut;
use crate::host::Sight;
use crate::host::Stopper;
use crate::host::Viewer;
use crate::spawner::GaveUp;
use crate::unrun::forgo;
use crate::unrun::forgo_all;

#[cfg(test)]
mod model;

/// A drain waiting for what a grain had when it heard of it.
struct Awaits<S: Silo> {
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
    waiting: Vec<Awaits<S>>,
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
            self.waiting.push(Awaits { before, left, told });
        }
        self.heard += 1;
    }

    /// Whether a drain waits for what began when `heard` drains had been heard
    /// of, as each that is waiting was heard later than those before it.
    fn awaits(&self, heard: usize) -> bool {
        let last = self.waiting.last();
        last.is_some_and(|waiting| heard <= waiting.before)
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
    /// woken as another ends that a drain waits for. Nobody needs to know of
    /// the others before the next look, and a wake for each would cost the
    /// grain a poll. Each tells so as it ends, which is read without waiting:
    /// an executor may have a task that polls many channels come back later,
    /// although they are closed.
    ///
    /// Once a drain waits for one, some drain does until it ends. So no
    /// `Waker::noop()` takes the place of the grain's own waker, which some
    /// channels wake as it is replaced.
    fn sweep(&mut self, tally: &mut Tally<S>, cx: &mut Context<'_>, mut last: impl FnMut(T)) {
        let mut unheard = Context::from_waker(Waker::noop());
        self.endings.retain_mut(|(heard, ending)| {
            let cx = if tally.awaits(*heard) {
                &mut *cx
            } else {
                &mut unheard
            };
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
    /// Whether it asks for a task that carries the outcome of a call.
    carries: bool,
}

impl Ticket {
    /// What a stop that refuses the request loses with it, which nobody but
    /// the silo's report tells of.
    fn lost(self) -> usize {
        usize::from(self.unwatched) + usize::from(self.carries)
    }
}

/// A request taken from a mailbox, with what is handed back as it finishes;
/// `None` once the mailbox closed and is empty.
pub(crate) type Taken<T, I, S, R> = Option<(T, Envelope<I, S, R>)>;

/// Which way requests come to a pinned grain.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Way {
    Mailbox,
    /// Its [lane](GrainInterface::LANE).
    Lane,
}

impl Way {
    const fn other(self) -> Self {
        match self {
            Self::Mailbox => Self::Lane,
            Self::Lane => Self::Mailbox,
        }
    }
}

/// What came one way and was not taken yet, which is refused as this is
/// dropped.
struct Queue<I: GrainInterface, S: Silo, R: 'static> {
    /// The silo it came to, once the grain is about to [serve](Backlog::serving)
    /// it.
    silo: Option<Waiting<S>>,
    inbox: Inbox<I, S, R>,
    /// How much the inbox holds at once.
    capacity: Capacity,
    /// What the inbox held as a drain was heard, which goes first.
    queued: VecDeque<(Ticket, Envelope<I, S, R>)>,
}

impl<I: GrainInterface, S: Silo, R: 'static> Queue<I, S, R> {
    const fn new(inbox: Inbox<I, S, R>, capacity: Capacity) -> Self {
        Self {
            silo: None,
            inbox,
            capacity,
            queued: VecDeque::new(),
        }
    }
}

impl<I: GrainInterface, S: Silo, R: 'static> Drop for Queue<I, S, R> {
    fn drop(&mut self) {
        // Without the silo they are dropped as `Unread` tells.
        let Some(silo) = self.silo.as_ref().and_then(Waiting::hold) else {
            return;
        };
        for (_, envelope) in self.queued.drain(..) {
            forgo(&silo, envelope);
        }
        forgo_all(&silo, &mut self.inbox);
    }
}

/// The stop of the silo as a grain hears of it, whose inboxes are closed, until
/// no sender has room in them any more: one on another thread may have reserved
/// it before, and sends once they closed. The silo keeps senders for as long as
/// the process runs, so a request that came after the grain had let go of its
/// inboxes would be neither dropped nor refused.
pub(crate) struct Closing<S: Silo> {
    told: Viewer<S>,
    /// How many of those refused nobody but the silo's report tells of.
    refused: usize,
}

impl<S: Silo> Closing<S> {
    /// `told` waits to hear what the grain had left.
    const fn new(told: Viewer<S>) -> Self {
        Self { told, refused: 0 }
    }

    /// The grain has no more to refuse, and besides that has `left`.
    fn answer(self, left: Sight) {
        let sight = Sight {
            unfinished: left.unfinished + self.refused,
            ..left
        };
        let _stop_gone = ChannelsOf::<S>::try_send(&self.told, sight);
    }
}

/// The mailbox of a pinned grain, its lane, if it has one, and what comes by
/// them.
type Opened<I, S, R> = (Mailbox<I, S, R>, Option<Mailbox<I, S, R>>, Backlog<I, S, R>);

/// The requests of a pinned grain or pool. A drain waits for what the grain
/// had taken, or its mailbox and its lane held, as it was heard, and not for
/// what keeps coming.
pub(crate) struct Backlog<I: GrainInterface, S: Silo, R: 'static> {
    mailbox: Queue<I, S, R>,
    lane: Option<Queue<I, S, R>>,
    /// The way that goes first at the next request, so that while both hold
    /// some they take turns.
    first: Way,
    /// Ends once the silo's drains are gone.
    asks: Option<Asks<S>>,
    /// What an activator tells itself, which is [heard](Self::hear) without
    /// waiting for it, so that telling it wakes nobody.
    own: Option<Asks<S>>,
    /// Whether the silo stops, and the grain begins no other turn.
    closed: bool,
    /// The stop that waits to hear what the grain had left, until no sender
    /// has room in the mailbox or the lane any more.
    closing: Option<Closing<S>>,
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
    /// The tasks a spawner started, or its mailbox or lane held as a drain was
    /// heard, that carry the outcomes of calls or offer items of topics.
    tasks: Started<S, Result<Reply, CallError>>,
    /// When one of those last gave up its outcome or item, or an activation of
    /// an activator, or the activator itself, a message.
    gave_up: Option<Duration>,
    /// How many activations of an activator ended without saving the turns
    /// they deferred.
    unsaved: usize,
    /// When the last of those did.
    turns_lost: Option<Duration>,
    /// How many activations an activator started for outcomes while the silo
    /// drained.
    woken: usize,
    /// How many of those a drain that looked was told of.
    seen: usize,
}

/// Keeps in `latest` when a task last gave up its outcome or item, by what
/// the tasks tell as they end.
fn given_up(latest: &mut Option<Duration>) -> impl FnMut(Result<Reply, CallError>) {
    |told| {
        let gave_up = told.ok().and_then(|told| told.0.downcast::<GaveUp>().ok());
        *latest = (*latest).max(gave_up.map(|gave_up| gave_up.0));
    }
}

impl<I: GrainInterface, S: Silo, R: 'static> Backlog<I, S, R> {
    /// The mailbox of a pinned grain that holds `capacity`, its lane, if its
    /// interface has [one](GrainInterface::LANE), and what comes by them.
    pub(crate) fn open(capacity: Capacity, asks: Asks<S>) -> Opened<I, S, R> {
        let (mailbox, inbox) = ChannelsOf::<S>::channel(capacity);
        let mut backlog = Self::new(inbox, asks, capacity);
        let lane = I::LANE.then(|| {
            let (lane, inbox) = ChannelsOf::<S>::channel(Capacity::Unbounded);
            backlog.lane = Some(Queue::new(inbox, Capacity::Unbounded));
            lane
        });
        (mailbox, lane, backlog)
    }

    /// What comes by `inbox`, which holds `capacity`, without a lane.
    pub(crate) const fn new(inbox: Inbox<I, S, R>, asks: Asks<S>, capacity: Capacity) -> Self {
        Self {
            mailbox: Queue::new(inbox, capacity),
            lane: None,
            first: Way::Mailbox,
            asks: Some(asks),
            own: None,
            closed: false,
            closing: None,
            running: 0,
            unwatched: 0,
            served: Tally::new(),
            started: Started::new(),
            carried: Tally::new(),
            tasks: Started::new(),
            gave_up: None,
            unsaved: 0,
            turns_lost: None,
            woken: 0,
            seen: 0,
        }
    }

    /// Hear also what the grain itself asks by `own` in its turns.
    pub(crate) fn hearing(self, own: Option<Asks<S>>) -> Self {
        Self { own, ..self }
    }

    /// Serve what came to `silo`, which hears of the one-way messages that
    /// never ran as this is dropped.
    pub(crate) fn serving(mut self, silo: &SiloHandle<S>) -> Self {
        self.mailbox.silo = Some(silo.waiting());
        if let Some(lane) = &mut self.lane {
            lane.silo = Some(silo.waiting());
        }
        self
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
            carries: envelope.outlasted.is_some(),
        }
    }

    const fn begin(&mut self, ticket: Ticket) {
        self.running += 1;
        if ticket.unwatched {
            self.unwatched += 1;
        }
    }

    /// The next request, once the drains were [heard](Self::hear); `None`
    /// once the mailbox and the lane closed and are empty. As the silo stops,
    /// what they hold is refused instead of handed out.
    pub(crate) fn poll_next(&mut self, cx: &mut Context<'_>) -> Poll<Taken<Ticket, I, S, R>> {
        self.hear(cx);
        if self.closed {
            return match self.closing {
                Some(_) => Poll::Pending,
                None => Poll::Ready(None),
            };
        }
        let mut ended = true;
        for way in [self.first, self.first.other()] {
            match self.poll_way(way, cx) {
                Poll::Ready(Some((ticket, envelope))) => {
                    self.first = way.other();
                    self.begin(ticket);
                    return Poll::Ready(Some((ticket, envelope)));
                }
                Poll::Ready(None) => {}
                Poll::Pending => ended = false,
            }
        }
        if ended {
            Poll::Ready(None)
        } else {
            Poll::Pending
        }
    }

    /// The next request that came by `way`, which did not begin yet; `None`
    /// once that closed, is empty and no sender has room in it, or when there
    /// is no such way.
    fn poll_way(&mut self, way: Way, cx: &mut Context<'_>) -> Poll<Taken<Ticket, I, S, R>> {
        let Some(queue) = self.queue_mut(way) else {
            return Poll::Ready(None);
        };
        if let Some(queued) = queue.queued.pop_front() {
            return Poll::Ready(Some(queued));
        }
        ChannelsOf::<S>::poll_recv(&mut queue.inbox, cx).map(|next| {
            next.map(|mut envelope| {
                let ticket = self.ticket(&envelope);
                self.carry(&mut envelope, cx);
                (ticket, envelope)
            })
        })
    }

    const fn queue_mut(&mut self, way: Way) -> Option<&mut Queue<I, S, R>> {
        match way {
            Way::Mailbox => Some(&mut self.mailbox),
            Way::Lane => self.lane.as_mut(),
        }
    }

    /// What the mailbox and the lane held as a drain was heard, and was not
    /// taken yet.
    fn queued(&self) -> impl Iterator<Item = &(Ticket, Envelope<I, S, R>)> {
        let lane = self.lane.iter().flat_map(|lane| &lane.queued);
        self.mailbox.queued.iter().chain(lane)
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
    /// every request that finishes, and one that looks what is left. What the
    /// grain told itself goes first, so that no drain is answered without it.
    pub(crate) fn hear(&mut self, cx: &mut Context<'_>) {
        while let Some(ask) = self.own.as_mut().and_then(ChannelsOf::<S>::try_recv) {
            self.answer(ask, cx);
        }
        while let Some(asks) = &mut self.asks {
            match ChannelsOf::<S>::poll_recv(asks, cx) {
                Poll::Ready(Some(ask)) => self.answer(ask, cx),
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
        if let Some(closing) = self.closing.take() {
            self.closing = self.refuse(closing, cx);
        }
    }

    fn answer(&mut self, ask: Ask<S>, cx: &mut Context<'_>) {
        match ask {
            Ask::Wait(told) => {
                self.started.sweep(&mut self.served, cx, drop);
                self.queue(cx);
                let left = self.running + self.queued().count() + self.started.len();
                self.served.count(left, told);
            }
            Ask::Carried(told) => {
                self.sweep_tasks(cx);
                self.queue(cx);
                self.carried.count(self.tasks.len(), told);
            }
            Ask::Look(told) => {
                let sight = self.sight(cx);
                self.seen = sight.woken;
                let _drain_gone = ChannelsOf::<S>::try_send(&told, sight);
            }
            Ask::Close(told) => self.close(told),
            Ask::Started(ending) => self.started.start(ending, &mut self.served, cx, drop),
            Ask::GaveUp(at) => self.gave_up = self.gave_up.max(Some(at)),
            Ask::Unsaved(at) => {
                self.unsaved += 1;
                self.turns_lost = self.turns_lost.max(Some(at));
            }
            Ask::Woke => self.woken += 1,
        }
    }

    /// What the grain has left.
    fn sight(&mut self, cx: &mut Context<'_>) -> Sight {
        self.started.sweep(&mut self.served, cx, drop);
        self.sweep_tasks(cx);
        self.queue(cx);
        let started = self.started.len() + self.tasks.len();
        Sight {
            unfinished: self.unwatched + self.unwatched_queued() + started,
            gave_up: self.gave_up,
            unsaved: self.unsaved,
            turns_lost: self.turns_lost,
            woken: self.woken,
        }
    }

    /// Take no more and begin no other turn. `told` hears what the grain had
    /// left once the rest was [refused](Self::refuse).
    fn close(&mut self, told: Viewer<S>) {
        self.closed = true;
        ChannelsOf::<S>::close(&mut self.mailbox.inbox);
        if let Some(lane) = &mut self.lane {
            ChannelsOf::<S>::close(&mut lane.inbox);
        }
        self.closing = Some(Closing::new(told));
    }

    /// Refuse what was not taken, and what those still send that had room as
    /// the mailbox and the lane closed. Once none of them has, tell the stop
    /// what the grain had left, with what was refused, and until then hand
    /// `closing` back. An activator that is in a turn may start a stateless
    /// activation in it, which counts too, and of those it woke it tells only
    /// how many no drain saw.
    fn refuse(&mut self, mut closing: Closing<S>, cx: &mut Context<'_>) -> Option<Closing<S>> {
        let silo = self.mailbox.silo.as_ref()?.hold()?;
        let mut ended = true;
        for way in [Way::Mailbox, Way::Lane] {
            loop {
                match self.poll_way(way, cx) {
                    Poll::Ready(Some((ticket, envelope))) => {
                        closing.refused += ticket.lost();
                        forgo(&silo, envelope);
                    }
                    Poll::Ready(None) => break,
                    Poll::Pending => {
                        ended = false;
                        break;
                    }
                }
            }
        }
        if !ended {
            return Some(closing);
        }
        let mut sight = self.sight(cx);
        sight.woken -= self.seen;
        if self.own.is_some() {
            sight.unfinished += self.running;
        }
        closing.answer(sight);
        None
    }

    /// Take in what the mailbox and the lane hold, and no more than each can
    /// hold at once. What senders on other threads add meanwhile to one
    /// without a bound is taken in too, for as long as they are faster.
    fn queue(&mut self, cx: &mut Context<'_>) {
        self.queue_way(Way::Mailbox, cx);
        self.queue_way(Way::Lane, cx);
    }

    fn queue_way(&mut self, way: Way, cx: &mut Context<'_>) {
        let capacity = self.queue_mut(way).map(|queue| queue.capacity);
        let most = capacity.map_or(0, |capacity| capacity.limit().unwrap_or(usize::MAX));
        for _ in 0..most {
            let next = self
                .queue_mut(way)
                .and_then(|queue| ChannelsOf::<S>::try_recv(&mut queue.inbox));
            let Some(mut envelope) = next else {
                return;
            };
            let ticket = self.ticket(&envelope);
            self.carry(&mut envelope, cx);
            if let Some(queue) = self.queue_mut(way) {
                queue.queued.push_back((ticket, envelope));
            }
        }
    }

    fn unwatched_queued(&self) -> usize {
        self.queued().filter(|(ticket, _)| ticket.unwatched).count()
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
    silo: &SiloHandle<S>,
    asked: &[Asker<S>],
    ask: Awaited<S>,
    until: Option<Duration>,
) -> Drained {
    let (told, mut finished) = ChannelsOf::<S>::channel(Capacity::Unbounded);
    let mut heard = true;
    for asked in asked {
        heard &= put(silo, asked, ask(told.clone()), until).await;
    }
    drop(told);
    Drained::cut(!(outlast::<S, _>(silo, &mut finished, until, drop).await && heard))
}

/// Have the silo's ingress, which `shutters` reach, take no more of what `what`
/// says from peers, and wait until the mailboxes of their grains hold what it
/// took before; whether that happened as for [`settle`]. An ingress that takes
/// [nothing](Shut::All) any more tells of every one-way message and outcome it
/// lost instead, which are counted.
pub(crate) async fn shut<S: Silo>(
    silo: &SiloHandle<S>,
    shutters: &[(Shut, Stopper<S>)],
    what: Shut,
    until: Option<Duration>,
) -> Drained {
    let (told, mut finished) = ChannelsOf::<S>::channel(Capacity::Unbounded);
    for (_, shutter) in shutters.iter().filter(|(shut, _)| *shut == what) {
        let _ingress_gone = ChannelsOf::<S>::try_send(shutter, told.clone());
    }
    drop(told);
    let mut unfinished = 0;
    let ended = outlast::<S, _>(silo, &mut finished, until, |()| unfinished += 1).await;
    Drained {
        cut_short: !ended,
        unfinished,
        ..Drained::default()
    }
}

/// Ask `ask` of the grain that `asked` reaches, waiting for the room only a
/// binding that bounds unbounded channels too may lack until `until`, or,
/// without it, for the response timeout. Whether the grain heard it, or is
/// gone and has nothing to say.
async fn put<S: Silo>(
    silo: &SiloHandle<S>,
    asked: &Asker<S>,
    ask: Ask<S>,
    until: Option<Duration>,
) -> bool {
    let until = until.unwrap_or_else(|| delivery::until(silo, None));
    let heard =
        Delivery::<crate::flavor::Local>::offer(silo, asked.clone(), until, ask, |ask| ask).await;
    heard.is_ok() || ChannelsOf::<S>::room(asked).is_none()
}

/// The question what a pinned grain or a pool has left, asked and maybe not
/// answered yet.
pub(crate) struct Glance<S: Silo> {
    /// Whether there was room to ask.
    asked: bool,
    answer: Ending<S, Sight>,
    /// What it answered, and whether it said nothing in time, once
    /// [read](Self::read).
    told: Option<(Option<Sight>, bool)>,
}

impl<S: Silo> Glance<S> {
    /// Ask the grain that `asked` reaches, without waiting for its answer.
    pub(crate) async fn at(silo: &SiloHandle<S>, asked: &Asker<S>) -> Self {
        Self::asking(silo, asked, Ask::Look).await
    }

    async fn asking(silo: &SiloHandle<S>, asked: &Asker<S>, ask: fn(Viewer<S>) -> Ask<S>) -> Self {
        let (told, answer) = ChannelsOf::<S>::channel(Capacity::ONE);
        let asked = put(silo, asked, ask(told), None).await;
        Self {
            asked,
            answer,
            told: None,
        }
    }

    /// The grain's answer, `None` when it is gone, and whether it said
    /// nothing within the response timeout.
    async fn read(&mut self, silo: &SiloHandle<S>) -> (Option<Sight>, bool) {
        if let Some(told) = self.told {
            return told;
        }
        let mut sight = None;
        let ended = outlast::<S, _>(silo, &mut self.answer, None, |seen| sight = Some(seen)).await;
        *self.told.insert((sight, !(ended && self.asked)))
    }

    /// Whether the activator that `asked` reaches started more activations for
    /// outcomes since this glance, or since it was last asked this.
    pub(crate) async fn woke(&mut self, silo: &SiloHandle<S>, asked: &Asker<S>) -> bool {
        let last = async { Self::at(silo, asked).await.read(silo).await };
        let ((last, _), _) = join(last, self.read(silo)).await;
        let (Some((Some(first), _)), Some(last)) = (&mut self.told, last) else {
            return false;
        };
        let before = core::mem::replace(&mut first.woken, last.woken);
        before < last.woken
    }
}

/// How many one-way messages the pinned grain or pool that `asked` reaches
/// runs, or its mailbox holds, now, and how many of its tasks carry an outcome
/// or offer an item. The report is cut short when a message, an outcome or an
/// item was given up since the drain `began`, and when the grain does not say
/// within the response timeout. It counts the activations that lost the turns
/// they deferred since `first`, which an activator is asked as the drain is
/// first polled, and one at least when the last did so since the drain `began`.
/// It is cut short too when an activator started an activation for an outcome
/// since `first` was last [asked](Glance::woke) for those.
///
/// What is unfinished came after the drain counted what it waits for, or the
/// drain was cut short. A stateless grain counts from when its activation
/// started, whatever message it waits for, and the messages of a grain this
/// silo shares count, whichever silo they came from. One accepted after the
/// look is not counted: only this silo's own grains can still send it, and
/// so a pinned grain that always has a message on its way to itself never
/// lets a drain end cleanly.
///
/// Turns lost as the drain begins, before its future first runs, may count as
/// one activation, however many there were. Drains that run at once each tell
/// of all that was lost while they ran, whichever of them caused it. One whose
/// window passed may count too few, but is cut short anyway.
pub(crate) async fn look<S: Silo>(
    silo: &SiloHandle<S>,
    asked: Asker<S>,
    first: Option<Glance<S>>,
    began: Duration,
) -> Drained {
    let last = async { Glance::at(silo, &asked).await.read(silo).await };
    let first = async {
        match first {
            Some(mut first) => first.read(silo).await,
            None => (None, false),
        }
    };
    let ((last, silent), (first, unheard)) = join(last, first).await;
    let since = |lost: Option<Duration>| lost.is_some_and(|lost| lost >= began);
    let (more, woken) = first.zip(last).map_or((0, 0), |(first, last)| {
        (last.unsaved - first.unsaved, last.woken - first.woken)
    });
    let some = since(last.and_then(|sight| sight.turns_lost));
    Drained {
        cut_short: silent || unheard || woken > 0 || since(last.and_then(|sight| sight.gave_up)),
        unfinished: last.map_or(0, |sight| sight.unfinished),
        unsaved: more.max(some.into()),
        ..Drained::default()
    }
}

/// Have the pinned grains and pools that `asked` reach take no more and begin
/// no other turn, as the silo stops, and tell what they had left. The report is
/// cut short when a message or an outcome was given up since the stop `began`,
/// when an outcome started an activation that no drain saw, and when a grain
/// does not say within the response timeout. A grain that is gone has nothing
/// left.
pub(crate) async fn close<'a, S: Silo>(
    silo: &SiloHandle<S>,
    asked: impl IntoIterator<Item = &'a Asker<S>>,
    began: Duration,
) -> Drained {
    let since = |lost: Option<Duration>| lost.is_some_and(|lost| lost >= began);
    let closing = asked.into_iter().map(|asked| async move {
        let mut closing = Glance::asking(silo, asked, Ask::Close).await;
        let (left, silent) = closing.read(silo).await;
        let left = left.unwrap_or_default();
        Drained {
            cut_short: silent || left.woken > 0 || since(left.gave_up),
            unfinished: left.unfinished,
            unsaved: since(left.turns_lost).into(),
            ..Drained::default()
        }
    });
    let closed = join_all(closing).await;
    closed.into_iter().fold(Drained::default(), Drained::and)
}

/// Read what comes on `heard` until it ends, telling `each`; whether it did
/// by `until`, or, without it, before nothing came for the response timeout.
async fn outlast<S: Silo, T: 'static>(
    silo: &SiloHandle<S>,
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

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
use teatro::GrainInterface;

use crate::binding::Binding as _;
use crate::binding::Capacity;
use crate::binding::Channels as _;
use crate::binding::Silo;
use crate::host::Ask;
use crate::host::Asker;
use crate::host::Asks;
use crate::host::ChannelsOf;
use crate::host::Done;
use crate::host::Drained;
use crate::host::Envelope;
use crate::host::Inbox;

/// A drain waiting for the requests a grain had when it heard of it.
struct Waiting<S: Silo> {
    /// How many drains the grain had heard of before this one.
    before: usize,
    /// How many of them did not finish yet.
    left: usize,
    told: Done<S>,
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
    /// Ends once the silo's drains are gone.
    asks: Option<Asks<S>>,
    /// What the mailbox held as a drain was heard, which goes first.
    queued: VecDeque<(Ticket, Envelope<I, S, R>)>,
    /// How many requests were taken and did not finish yet.
    running: usize,
    /// How many of those are unwatched.
    unwatched: usize,
    /// How many drains were heard of.
    heard: usize,
    waiting: Vec<Waiting<S>>,
}

impl<I: GrainInterface, S: Silo, R: 'static> Backlog<I, S, R> {
    pub(crate) const fn new(inbox: Inbox<I, S, R>, asks: Asks<S>) -> Self {
        Self {
            inbox,
            asks: Some(asks),
            queued: VecDeque::new(),
            running: 0,
            unwatched: 0,
            heard: 0,
            waiting: Vec::new(),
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
            heard: self.heard,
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
        ChannelsOf::<S>::poll_recv(&mut self.inbox, cx)
            .map(|next| next.map(|envelope| (self.take(&envelope), envelope)))
    }

    /// Hear the drains, also while a turn runs: one that waits is told of
    /// every request that finishes, and one that looks what is left.
    pub(crate) fn hear(&mut self, cx: &mut Context<'_>) {
        while let Some(asks) = &mut self.asks {
            match ChannelsOf::<S>::poll_recv(asks, cx) {
                Poll::Ready(Some(Ask::Wait(told))) => self.count(told),
                Poll::Ready(Some(Ask::Look(told))) => {
                    self.queue();
                    let _drain_gone =
                        ChannelsOf::<S>::try_send(&told, self.unwatched + self.unwatched_queued());
                }
                Poll::Ready(None) => self.asks = None,
                Poll::Pending => break,
            }
        }
    }

    /// Take in what the mailbox holds.
    fn queue(&mut self) {
        while let Some(envelope) = ChannelsOf::<S>::try_recv(&mut self.inbox) {
            self.queued.push_back((self.ticket(&envelope), envelope));
        }
    }

    fn unwatched_queued(&self) -> usize {
        let unwatched = |(ticket, _): &&(Ticket, _)| ticket.unwatched;
        self.queued.iter().filter(unwatched).count()
    }

    fn count(&mut self, told: Done<S>) {
        self.queue();
        let left = self.running + self.queued.len();
        if left > 0 {
            let before = self.heard;
            self.waiting.push(Waiting { before, left, told });
        }
        self.heard += 1;
    }

    /// The request of `ticket` finished: tell the drains that wait for it,
    /// and let those go that wait for nothing more.
    pub(crate) fn finish(&mut self, ticket: Ticket) {
        self.running -= 1;
        if ticket.unwatched {
            self.unwatched -= 1;
        }
        self.waiting.retain_mut(|waiting| {
            if ticket.heard <= waiting.before {
                waiting.left -= 1;
                let _drain_gone = ChannelsOf::<S>::try_send(&waiting.told, ());
            }
            waiting.left > 0
        });
    }
}

/// Wait until the pinned grain or pool that `ask` reaches served what it had
/// when it heard of this, and tell whether it did: by `until`, the end of the
/// drain's window, or, without one, before nothing finished for the response
/// timeout. The rest stays with the grain, which goes on.
pub(crate) async fn settle<S: Silo>(
    silo: &'static S,
    ask: Asker<S>,
    until: Option<Duration>,
) -> Drained {
    let (told, mut finished) = ChannelsOf::<S>::channel(Capacity::Unbounded);
    let cut_short = ChannelsOf::<S>::try_send(&ask, Ask::Wait(told)).is_ok()
        && !outlast::<S, _>(silo, &mut finished, until, drop).await;
    Drained {
        cut_short,
        ..Drained::default()
    }
}

/// How many one-way messages the pinned grain or pool that `ask` reaches runs,
/// or its mailbox holds, now. The report is cut short when the grain does not
/// say within the response timeout.
pub(crate) async fn look<S: Silo>(silo: &'static S, ask: Asker<S>) -> Drained {
    let (told, mut tells) = ChannelsOf::<S>::channel(Capacity::ONE);
    let mut unfinished = 0;
    let cut_short = ChannelsOf::<S>::try_send(&ask, Ask::Look(told)).is_ok()
        && !outlast::<S, _>(silo, &mut tells, None, |left| unfinished = left).await;
    Drained {
        cut_short,
        unfinished,
        ..Drained::default()
    }
}

/// Read what comes on `heard` until it ends, telling `each`; whether it did
/// by `until`, or, without it, before nothing came for the response timeout.
pub(crate) async fn outlast<S: Silo, T: 'static>(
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

//! The fences an activation hears of, and what a batch of reads takes its
//! requests from.

use alloc::boxed::Box;
use core::future::Future as _;
use core::pin::Pin;
use core::task::Context;
use core::task::Poll;
use core::time::Duration;

use teatro::GrainInterface;

use crate::backlog::Backlog;
use crate::backlog::Taken;
use crate::backlog::Ticket;
use crate::binding::Binding as _;
use crate::binding::Channels as _;
use crate::binding::Silo;
use crate::host::ChannelsOf;
use crate::host::DeadlineReceiver;
use crate::host::Inbox;

/// What a fence asks of an activation.
pub(super) enum Fenced {
    /// Its silo was fenced: it takes no more requests, and serves those it
    /// queued until the fence's deadline.
    Closing,
    /// The deadline passed: it serves nothing more.
    Lapsed,
}

/// Where an activation learns that its silo was fenced, and until when it
/// may still serve, which it keeps knowing once it learnt it: nowhere when
/// it holds no claim, nor once its activator can fence it no more. Of
/// several fences, the earliest deadline holds.
pub(super) struct Fencing<S: Silo> {
    fences: Option<DeadlineReceiver<S>>,
    until: Option<Duration>,
    lapse: Option<Pin<Box<<S::Binding as crate::binding::Binding>::Sleep>>>,
}

impl<S: Silo> Fencing<S> {
    pub(super) const fn new(fences: Option<DeadlineReceiver<S>>) -> Self {
        Self {
            fences,
            until: None,
            lapse: None,
        }
    }

    /// Keep `until` if it comes before the deadline known so far.
    fn hold(&mut self, until: Duration) {
        self.until = Some(self.until.map_or(until, |before| before.min(until)));
        self.lapse = None;
    }

    /// Take the deadlines of the fences that arrived, without waiting, and
    /// tell whether any did.
    pub(super) fn absorb(&mut self) -> bool {
        let mut came = false;
        while let Some(fences) = &mut self.fences
            && let Some(until) = ChannelsOf::<S>::try_recv(fences)
        {
            self.hold(until);
            came = true;
        }
        came
    }

    /// Whether the silo was fenced.
    pub(super) const fn fenced(&self) -> bool {
        self.until.is_some()
    }

    /// Whether the silo was fenced, taking in the fences that arrived.
    pub(super) fn heard(&mut self) -> bool {
        self.absorb();
        self.fenced()
    }

    /// Whether the claims of the silo lapsed, as far as the fences that
    /// arrived tell, which it takes in: the silo's fence margin after the
    /// deadline. A deadline of zero, that of a fence whose claims lapse
    /// within the margin of the clock's start, does not tell when: they
    /// count as lapsed.
    pub(super) fn claims_lapsed(&mut self, silo: &S) -> bool {
        self.absorb();
        self.until.is_some_and(|until| {
            let margin = silo
                .network()
                .filter(|_| !until.is_zero())
                .map_or(Duration::ZERO, |network| network.fence_margin);
            silo.binding().now() >= until.saturating_add(margin)
        })
    }

    /// Whether the deadline of a fence passed.
    pub(super) fn lapsed(&self, silo: &S) -> bool {
        self.until
            .is_some_and(|until| silo.binding().now() >= until)
    }

    /// Ready with [`Fenced::Closing`] as a fence arrives, and with
    /// [`Fenced::Lapsed`] once its deadline passed.
    pub(super) fn poll(&mut self, silo: &S, cx: &mut Context<'_>) -> Poll<Fenced> {
        let mut came = false;
        while let Some(fences) = &mut self.fences {
            match ChannelsOf::<S>::poll_recv(fences, cx) {
                Poll::Ready(Some(until)) => {
                    self.hold(until);
                    came = true;
                }
                Poll::Ready(None) => self.fences = None,
                Poll::Pending => break,
            }
        }
        if came {
            return Poll::Ready(Fenced::Closing);
        }
        let Some(until) = self.until else {
            return Poll::Pending;
        };
        let wait = until.saturating_sub(silo.binding().now());
        let lapse = self
            .lapse
            .get_or_insert_with(|| Box::pin(silo.binding().sleep(wait)));
        lapse.as_mut().poll(cx).map(|()| Fenced::Lapsed)
    }
}

/// What a batch of reads takes its requests from, each with a ticket that it
/// is handed again as the request finishes: the mailbox of an activation,
/// which hears of fences, or the [`Backlog`] of a pinned grain, which hears
/// of drains and no fence reaches.
pub(super) trait Source<I: GrainInterface, S: Silo, R: 'static> {
    type Ticket: Copy;

    /// Ready with [`Fenced::Closing`] as a fence arrives, and with
    /// [`Fenced::Lapsed`] once its deadline passed.
    fn watch(&mut self, silo: &S, cx: &mut Context<'_>) -> Poll<Fenced>;

    /// Hear what may arrive while the reads that are left finish.
    fn hear(&mut self, cx: &mut Context<'_>);

    /// Take no more requests.
    fn close(&mut self);

    fn poll_next(&mut self, cx: &mut Context<'_>) -> Poll<Taken<Self::Ticket, I, S, R>>;

    fn finish(&mut self, ticket: Self::Ticket);
}

/// The mailbox of an activation, whose requests need no ticket.
pub(super) struct Fenceable<'a, I: GrainInterface, S: Silo, R: 'static> {
    pub(super) inbox: &'a mut Inbox<I, S, R>,
    pub(super) fence: &'a mut Fencing<S>,
}

impl<I: GrainInterface, S: Silo, R: 'static> Source<I, S, R> for Fenceable<'_, I, S, R> {
    type Ticket = ();

    fn watch(&mut self, silo: &S, cx: &mut Context<'_>) -> Poll<Fenced> {
        self.fence.poll(silo, cx)
    }

    fn hear(&mut self, _: &mut Context<'_>) {}

    fn close(&mut self) {
        ChannelsOf::<S>::close(self.inbox);
    }

    fn poll_next(&mut self, cx: &mut Context<'_>) -> Poll<Taken<Self::Ticket, I, S, R>> {
        ChannelsOf::<S>::poll_recv(self.inbox, cx).map(|next| next.map(|envelope| ((), envelope)))
    }

    fn finish(&mut self, (): ()) {}
}

impl<I: GrainInterface, S: Silo, R: 'static> Source<I, S, R> for Backlog<I, S, R> {
    type Ticket = Ticket;

    fn watch(&mut self, _: &S, _: &mut Context<'_>) -> Poll<Fenced> {
        Poll::Pending
    }

    fn hear(&mut self, cx: &mut Context<'_>) {
        Self::hear(self, cx);
    }

    fn close(&mut self) {}

    fn poll_next(&mut self, cx: &mut Context<'_>) -> Poll<Taken<Self::Ticket, I, S, R>> {
        Self::poll_next(self, cx)
    }

    fn finish(&mut self, ticket: Ticket) {
        Self::finish(self, ticket);
    }
}

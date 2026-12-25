//! The turns of a grain, whatever its kind: batches of reads, and writes
//! that are never saved.

use core::future::Future;
use core::future::poll_fn;
use core::marker::PhantomData;
use core::pin::Pin;
use core::pin::pin;
use core::task::Context;
use core::task::Poll;
use core::time::Duration;

use futures_util::future::Fuse;
use futures_util::future::FusedFuture as _;
use futures_util::future::FutureExt as _;
use futures_util::stream::FuturesUnordered;
use futures_util::stream::StreamExt as _;
use teatro::CallError;
use teatro::Grain;
use teatro::GrainId;
use teatro::GrainInterface;
use teatro::NoReply;
use teatro::Persistence;
use teatro::runtime::Access;

use crate::activation::Key;
use crate::activation::Of;
use crate::activation::fence::Fenced;
use crate::activation::fence::Source;
use crate::activation::in_span;
use crate::binding::Silo;
use crate::context::Cx;
use crate::context::Responder;
use crate::crash::fatal;
use crate::delivery::refuse;
use crate::flavor::Runs;
use crate::handle::SiloHandle;
use crate::host::Envelope;
use crate::host::Reply;
use crate::host::Sink;
use crate::unrun::Unrun;

/// A request in the mailbox of grain `G`.
pub(super) type Turn<F, G, S> = Envelope<Of<G>, S, <F as Runs<G, S>>::Mailbox>;

/// The turns of grains `G` on silos `S`, whose futures stay on the current
/// thread when `F` is [`Local`](crate::flavor::Local), or may move between
/// threads when it is [`Shared`](crate::flavor::Shared).
pub(super) struct Turns<F, G, S>(PhantomData<(F, G, S)>);

impl<F, G, S> Turns<F, G, S>
where
    F: Runs<G, S>,
    G: Grain,
    S: Silo,
{
    /// The read turn of `envelope` on `grain`, in the context `cx`, or in one
    /// of its own while another read has that.
    pub(super) async fn query(
        silo: &SiloHandle<S>,
        cx: Option<&mut Option<Cx<S, Of<G>>>>,
        grain: &G,
        envelope: Turn<F, G, S>,
    ) {
        let deadline = envelope.deadline();
        let mut own = None;
        let cx = cx.unwrap_or(&mut own);
        let cx = Cx::turn(cx, silo, GrainId::new(envelope.key), deadline);
        let mut responder = Responder::of(silo, &envelope.sink);
        let handled = fatal(
            Of::<G>::NAME,
            F::query(grain, envelope.request, cx, &mut responder),
        )
        .await;
        #[cfg(feature = "tracing")]
        crate::trace::handled::<G>(matches!(handled, Ok(Ok(()))));
        match handled {
            Ok(Ok(())) => envelope.sink.complete(responder.take()),
            Ok(Err(_)) | Err(_) => envelope.sink.turn_failed(),
        }
    }

    /// Run every read request that arrives while reads are running,
    /// alongside each other. Returns the write request or attempt that
    /// ended the batch, if any, with its ticket. Once `source` tells that
    /// the silo was fenced, it takes no more requests; once the fence's
    /// deadline passed, no more join, and the reads still running finish,
    /// as a write turn running then does: each one's request went to the
    /// grain and cannot be handed on.
    pub(super) async fn read_batch<R, W>(
        silo: &SiloHandle<S>,
        cx: &mut Option<Cx<S, Of<G>>>,
        grain: &G,
        (ticket, first): (W::Ticket, Turn<F, G, S>),
        source: &mut W,
    ) -> Option<(W::Ticket, Turn<F, G, S>)>
    where
        F::Mailbox: From<R>,
        R: 'static,
        W: Source<Of<G>, S, R>,
    {
        let lone = pin!(
            ticketed(
                ticket,
                in_span(silo, first, |first| Self::query(
                    silo,
                    Some(cx),
                    grain,
                    first
                ))
            )
            .fuse()
        );
        let mut running = Reads { lone, joined: None };
        loop {
            let next = poll_fn(|cx| {
                match source.watch(silo, cx) {
                    Poll::Ready(Fenced::Closing) => return Poll::Ready(Batch::Closing),
                    Poll::Ready(Fenced::Lapsed) => return Poll::Ready(Batch::Fenced),
                    Poll::Pending => {}
                }
                if let Poll::Ready(ticket) = running.poll_settle(cx) {
                    return Poll::Ready(Batch::Settled(ticket));
                }
                source.poll_next(cx).map(Batch::Arrived)
            })
            .await;
            match next {
                Batch::Closing => source.close(),
                Batch::Settled(ticket) => {
                    source.finish(ticket);
                    if running.idle() {
                        return None;
                    }
                }
                Batch::Arrived(Some((ticket, envelope))) => {
                    let envelope: Turn<F, G, S> = envelope.into_mailbox();
                    if envelope.expired(silo) {
                        refuse(silo, envelope);
                        source.finish(ticket);
                    } else if envelope.is_attempt() || F::access(&envelope.request) == Access::Write
                    {
                        let waiting = Unrun::new(silo, envelope);
                        running.finish(source).await;
                        return Some((ticket, waiting.take()));
                    } else {
                        let read = in_span(silo, envelope, |envelope| {
                            Self::query(silo, None, grain, envelope)
                        });
                        running.push(ticketed(ticket, read));
                    }
                }
                Batch::Fenced | Batch::Arrived(None) => {
                    running.finish(source).await;
                    return None;
                }
            }
        }
    }

    /// The write turn of `request` on `grain`, whose outcome is for `sink`:
    /// the future does not borrow it, and so stays smaller.
    pub(super) fn handle<'a>(
        silo: &SiloHandle<S>,
        cx: &'a mut Option<Cx<S, Of<G>>>,
        grain: &'a mut G,
        key: Key<G>,
        request: F::Mailbox,
        deadline: Option<Duration>,
        sink: &Sink<S>,
    ) -> impl Future<Output = (Result<Persistence, NoReply>, Result<Reply, CallError>)> + use<'a, F, G, S>
    {
        let cx = Cx::turn(cx, silo, GrainId::new(key), deadline);
        let mut responder = Responder::of(silo, sink);
        async move {
            let handled = fatal(
                Of::<G>::NAME,
                F::dispatch(grain, request, cx, &mut responder),
            )
            .await;
            #[cfg(feature = "tracing")]
            crate::trace::handled::<G>(handled.is_ok());
            match handled {
                Ok(()) => (Ok(cx.persistence()), responder.take()),
                Err(_) => (Err(NoReply), responder.failed()),
            }
        }
    }

    /// Run the write turn of `envelope` on `grain`, which is never saved,
    /// and answer its sender; whether the handler succeeded.
    pub(super) async fn unstored(
        silo: &SiloHandle<S>,
        cx: &mut Option<Cx<S, Of<G>>>,
        grain: &mut G,
        envelope: Turn<F, G, S>,
    ) -> bool {
        let deadline = envelope.deadline();
        let Envelope {
            key, request, sink, ..
        } = envelope;
        let (handled, reply) = Self::handle(silo, cx, grain, key, request, deadline, &sink).await;
        sink.complete(reply);
        handled.is_ok()
    }
}

/// What a batch of reads waits for.
enum Batch<T, N> {
    /// The silo was fenced: no more requests come.
    Closing,
    /// The deadline of a fence passed.
    Fenced,
    /// The read of this ticket finished.
    Settled(N),
    /// A request arrived, or the inbox is closed and empty.
    Arrived(Option<T>),
}

/// `turn`, ending with `ticket`.
async fn ticketed<N>(ticket: N, turn: impl Future<Output = ()>) -> N {
    turn.await;
    ticket
}

/// The reads of a batch: the first runs in place, and a
/// [`FuturesUnordered`] holds the others only once a second read joins
/// while it runs. Each ends with its ticket.
struct Reads<'a, T> {
    lone: Pin<&'a mut Fuse<T>>,
    joined: Option<FuturesUnordered<T>>,
}

impl<N, T: Future<Output = N>> Reads<'_, T> {
    fn idle(&self) -> bool {
        self.lone.is_terminated() && self.joined.as_ref().is_none_or(FuturesUnordered::is_empty)
    }

    fn push(&mut self, read: T) {
        if self.lone.is_terminated() {
            self.lone.set(read.fuse());
        } else {
            self.joined
                .get_or_insert_with(FuturesUnordered::new)
                .push(read);
        }
    }

    /// The ticket of the next read to finish.
    fn poll_settle(&mut self, cx: &mut Context<'_>) -> Poll<N> {
        if let Poll::Ready(ticket) = self.lone.as_mut().poll(cx) {
            return Poll::Ready(ticket);
        }
        match self
            .joined
            .as_mut()
            .map(|joined| joined.poll_next_unpin(cx))
        {
            Some(Poll::Ready(Some(ticket))) => Poll::Ready(ticket),
            _ => Poll::Pending,
        }
    }

    /// Wait until every read finished: a read that started is never cut
    /// off, not even past the deadline of a fence, as its request was
    /// handed to the grain and cannot be handed on again.
    async fn finish<I, S, R, W>(&mut self, source: &mut W)
    where
        I: GrainInterface,
        S: Silo,
        R: 'static,
        W: Source<I, S, R, Ticket = N>,
    {
        while !self.idle() {
            let ticket = poll_fn(|cx| {
                source.hear(cx);
                self.poll_settle(cx)
            })
            .await;
            source.finish(ticket);
        }
    }
}

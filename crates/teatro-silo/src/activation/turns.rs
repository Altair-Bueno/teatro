//! The turns of a grain, whatever its kind: batches of reads, and writes
//! that are never saved.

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

macro_rules! turns {
    (
        $doc:literal,
        $flavor:ident,
        $dispatch:ident,
        $spawn:ident :: $method:ident,
        $task:ty,
        $kind:ty,
        [$($extra:tt)*],
        [$($activated:tt)*],
        [$($spawner:tt)*],
        [$($reach:tt)*],
        [$($stored:tt)*],
        [$($interface:tt)*],
        [$($pool:tt)*],
        [$($handback:tt)*]
    ) => {
        pub(in crate::activation) mod $flavor {
            use core::future::Future as _;
            use core::future::poll_fn;
            use core::pin::Pin;
            use core::pin::pin;
            use core::task::Context;
            use core::task::Poll;
            use core::time::Duration;

            use futures_util::future::Fuse;
            use futures_util::future::FusedFuture as _;
            use futures_util::future::FutureExt as _;
            use futures_util::stream::FuturesUnordered;
            use futures_util::stream::StreamExt;
            use teatro::CallError;
            use teatro::GrainId;
            use teatro::NoReply;
            use teatro::Persistence;
            use teatro::runtime::Access;
            use teatro::runtime::$dispatch;

            use super::Batch;
            use crate::activation::fence::Fenced;
            use crate::activation::fence::Source;
            use crate::activation::prelude::*;
            use crate::binding::Silo;
            use crate::context::Cx;
            use crate::context::Responder;
            use crate::crash::fatal;
            use crate::delivery::refuse;
            use crate::host::Reply;
            use crate::host::Sink;

            /// A request in the mailbox of grain `G`.
            pub(in crate::activation) type Turn<G, S> =
                Envelope<Of<G>, S, <G as $dispatch<Cx<S, Of<G>>, Responder<S, Of<G>>>>::Mailbox>;

            pub(in crate::activation) async fn query_turn<G, S>(
                silo: &'static S,
                grain: &G,
                envelope: Turn<G, S>,
            ) where
                G: $dispatch<Cx<S, Of<G>>, Responder<S, Of<G>>>,
                S: Silo,
            {
                let deadline = envelope.deadline();
                let mut cx = Cx::new(silo, GrainId::new(envelope.key), deadline);
                let mut responder = Responder::of(silo, &envelope.sink);
                let handled = fatal(
                    Of::<G>::NAME,
                    grain.query(envelope.request, &mut cx, &mut responder),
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
            /// the silo was fenced, it takes no more requests; once the
            /// fence's deadline
            /// passed, no more join, and the reads still running finish,
            /// as a write turn running then does: each one's request went
            /// to the grain and cannot be handed on.
            pub(in crate::activation) async fn read_batch<G, S, R, W>(
                silo: &'static S,
                grain: &G,
                (ticket, first): (W::Ticket, Turn<G, S>),
                source: &mut W,
            ) -> Option<(W::Ticket, Turn<G, S>)>
            where
                G: $dispatch<Cx<S, Of<G>>, Responder<S, Of<G>>>,
                G::Mailbox: From<R>,
                S: Silo,
                R: 'static,
                W: Source<Of<G>, S, R>,
            {
                let lone = pin!(
                    ticketed(ticket, turn!(silo, first, query_turn(silo, grain, first))).fuse()
                );
                let mut running = Reads { lone, joined: None };
                loop {
                    let next = {
                        poll_fn(|cx| {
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
                        .await
                    };
                    match next {
                        Batch::Closing => source.close(),
                        Batch::Fenced => {
                            running.finish(source).await;
                            return None;
                        }
                        Batch::Settled(ticket) => {
                            source.finish(ticket);
                            if running.idle() {
                                return None;
                            }
                        }
                        Batch::Arrived(Some((ticket, envelope))) => {
                            let envelope: Turn<G, S> = envelope.into_mailbox();
                            if envelope.expired(silo) {
                                refuse(silo, envelope);
                                source.finish(ticket);
                            } else if envelope.is_attempt()
                                || G::access(&envelope.request) == Access::Write
                            {
                                running.finish(source).await;
                                return Some((ticket, envelope));
                            } else {
                                let read = turn!(silo, envelope, query_turn(silo, grain, envelope));
                                running.push(ticketed(ticket, read));
                            }
                        }
                        Batch::Arrived(None) => {
                            running.finish(source).await;
                            return None;
                        }
                    }
                }
            }

            /// `turn`, ending with `ticket`.
            async fn ticketed<N>(ticket: N, turn: impl Future<Output = ()>) -> N {
                turn.await;
                ticket
            }

            /// The reads of a batch: the first runs in place, and a
            /// [`FuturesUnordered`] holds the others only once a second read
            /// joins while it runs. Each ends with its ticket.
            struct Reads<'a, F> {
                lone: Pin<&'a mut Fuse<F>>,
                joined: Option<FuturesUnordered<F>>,
            }

            impl<N, F: Future<Output = N>> Reads<'_, F> {
                fn idle(&self) -> bool {
                    self.lone.is_terminated()
                        && self.joined.as_ref().is_none_or(FuturesUnordered::is_empty)
                }

                fn push(&mut self, read: F) {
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

                /// Wait until every read finished: a read that started is
                /// never cut off, not even past the deadline of a fence, as
                /// its request was handed to the grain and cannot be handed
                /// on again.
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

            pub(in crate::activation) fn handle<'a, G, S>(
                silo: &'static S,
                grain: &'a mut G,
                id: GrainId<Of<G>>,
                request: G::Mailbox,
                deadline: Option<Duration>,
                sink: &Sink<S>,
            ) -> impl core::future::Future<
                Output = (Result<Persistence, NoReply>, Result<Reply, CallError>),
            > + use<'a, G, S>
            where
                G: $dispatch<Cx<S, Of<G>>, Responder<S, Of<G>>>,
                S: Silo,
            {
                let mut cx = Cx::new(silo, id, deadline);
                let mut responder = Responder::of(silo, sink);
                async move {
                    let handled = fatal(
                        Of::<G>::NAME,
                        grain.dispatch(request, &mut cx, &mut responder),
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

            /// Run the write turn of `envelope` on `grain`, which is never
            /// saved, and answer its sender; whether the handler succeeded.
            pub(in crate::activation) async fn unstored_turn<G, S>(
                silo: &'static S,
                grain: &mut G,
                envelope: Turn<G, S>,
            ) -> bool
            where
                G: $dispatch<Cx<S, Of<G>>, Responder<S, Of<G>>>,
                S: Silo,
            {
                let deadline = envelope.deadline();
                let Envelope {
                    key, request, sink, ..
                } = envelope;
                let (handled, reply) =
                    handle(silo, grain, GrainId::new(key), request, deadline, &sink).await;
                sink.complete(reply);
                handled.is_ok()
            }
        }
    };
}

each_flavor!(turns);

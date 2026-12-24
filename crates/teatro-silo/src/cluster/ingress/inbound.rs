//! Delivering the frames that arrive for grains of a served interface.

macro_rules! inbound {
    (
        $flavor:ident,
        $handle:ident,
        $spawn:ident :: $method:ident,
        $task:ty,
        $kind:ty,
        [$($send:tt)*],
        [$($bounds:tt)*],
        [$($inbound:tt)*],
        [$($network:tt)*]
    ) => {
        pub(in crate::cluster::ingress) mod $flavor {
            use alloc::boxed::Box;
            use alloc::vec::Vec;
            use core::hash::Hash;
            use core::time::Duration;

            use teatro::runtime::{Acknowledgement, Decode, DecodeMail, DecodeRequest};
            use teatro::system::{Continuation, Frame, Header, Kind, Retry, SpawnApi, Wanted};
            use teatro::CallError;

            use crate::attempt::Offered;
            use crate::binding::{Binding as _, Route, Silo, $spawn};
            use crate::cluster::ingress::prelude::*;
            use crate::cluster::ingress::{Attempt, Passage};
            use crate::cluster::ingress::receipts::{answers_for, decline, give_up, need_of, outcome_frame, respond, route_for, took, turn_until};
            use crate::cluster::ingress::relay::$flavor::{abandon, answer_frame, forward, keep_again, overdue, rest, send_frame, transmit_to};
            use crate::cluster::{CodecOf, Encoded, Loss};
            use crate::delivery;
            use crate::delivery::Delivery;
            use crate::delivery::Refusal;
            use crate::delivery::{Handed, Need, Times};
            use crate::host::{Continue, Hold, Owed, Sink};
            use crate::spawner::{spawn_detached, try_spawn_with};

            /// Deliver the call or the one-way message in `frame`, for a grain of `I`, which the
            /// ingress kept since it came back from `peer`, and which the calls
            /// grain lets leave again: wherever its grain lives now, asking the
            /// directory afresh, and waiting for room until `until` at most
            /// when that is this silo. One that did not reach its grain for
            /// certain goes back to the ingress, which tells the calls grain
            /// before it may leave again.
            fn allowed<I, S>(
                silo: &'static S,
                peer: PeerOf<S>,
                mut frame: Frame<BufferOf<S>, PeerOf<S>>,
                receipt: Sink<S>,
                (attempt, times): (Attempt, Times),
                passage: Passage<S>,
            ) -> $task
            where
                I: DecodeRequest<CodecOf<S>> + GrainInterface<Key: Hash>,
                S: Route<I, Implements: DecodeMail<CodecOf<S>>> + Route<SpawnApi<$task>>,
                CodecOf<S>: Decode<I::Key>,
                $($bounds)*
                $($inbound)*
            {
                Box::pin(async move {
                    if times.over(silo.binding().now()) {
                        return overdue(silo, peer, frame, (attempt, times), (receipt, passage.held)).await;
                    }
                    let header = frame.header;
                    let origin = frame.peer.clone().unwrap_or_else(|| peer.clone());
                    let mut turn = turn_until(silo, (&header, frame.id), &origin, times.leave);
                    let until = match attempt {
                        Attempt::Allowed { until, .. } => Some(until),
                        Attempt::First { .. } | Attempt::Shut { .. } | Attempt::Again { .. } => times.waits_until(),
                    };
                    let mut kept = attempt.held_back();
                    let need = need_of::<S>(&frame);
                    let sink = sink_of::<S>(silo, &frame, &origin, times.ends, passage.held.clone());
                    let Some((key, request)) = decoded::<I, S>(silo, &frame) else {
                        return give_up(silo, (header, &origin), (need, Loss::Undecodable), sink, receipt);
                    };
                    #[cfg(feature = "tracing")]
                    let cause = {
                        let name = <<S as Route<I>>::Implements as DecodeMail<CodecOf<S>>>::message_name(header.message);
                        crate::trace::Cause::frame(&header, &origin, name)
                    };
                    let delivered = Delivery::<$kind>::deliver_to::<I, S, _, _>(
                        silo,
                        crate::cluster::routed::<I, S>,
                        key,
                        (request, sink),
                        until,
                        true,
                        true,
                        false,
                        (crate::delivery::Patience::Refuse, need),
                        &mut kept,
                        move |key, (request, sink)| {
                            let envelope: Envelope<I, S, crate::host::Mail<I, S>> = Envelope::new(key, request, sink, times.deadline);
                            #[cfg(feature = "tracing")]
                            let envelope = envelope.because(cause);
                            envelope
                        },
                    )
                    .await;
                    let Err(refusal) = delivered else {
                        return;
                    };
                    let (sink, wait, loss) = match refusal {
                        Refusal::Remote(holder, at, (_, sink)) => {
                            match transmit_to::<I, S>(silo, (holder, at), frame.clone(), times, &mut turn).await {
                                Handed::Taken => return sink.release(),
                                Handed::Unconfirmed => {
                                    return give_up(silo, (header, &origin), (need, Loss::Lost), sink, receipt);
                                }
                                Handed::Busy | Handed::Refused => {}
                            }
                            (sink, Duration::ZERO, Loss::Unreachable)
                        }
                        // Not as refused, which would say that its grain is full.
                        Refusal::Fenced(lapse_in, _, (_, sink)) => {
                            (sink, lapse_in, kept.loss(Loss::Unreachable))
                        }
                        Refusal::Full((_, sink)) => {
                            // Its leave ended: it is offered no more.
                            frame.header.leave = Some(Duration::ZERO);
                            (sink, Duration::ZERO, Loss::Refused)
                        }
                        Refusal::Refused((_, sink)) | Refusal::Ended((_, sink)) => {
                            return give_up(silo, (header, &origin), (need, kept.loss(Loss::Refused)), sink, receipt);
                        }
                    };
                    sink.release();
                    let drained = kept.drained();
                    keep_again(silo, Retry { from: peer, frame, wait, loss, drained }, times, passage.held, turn).await;
                })
            }

            /// The reply in `outcome` as its turn encoded it for the wire. One
            /// that could not be encoded is no reply: its turn ran.
            fn encoded<S: Silo>(outcome: Result<crate::host::Reply, CallError>) -> Result<BufferOf<S>, CallError> {
                let encoded = outcome?.0.downcast::<Encoded<BufferOf<S>>>();
                encoded.map(|encoded| encoded.0).map_err(|_unencoded| CallError::NoReply)
            }

            /// Where the outcome of a request goes that carried
            /// `continuation`: as an outcome frame, encoded or empty, to the
            /// grain the continuation names.
            struct Reporting<S: Silo> {
                continuation: Continuation<BufferOf<S>>,
                trace: Option<teatro::system::TraceContext>,
            }

            impl<S: Silo> crate::host::Proceed<S> for Reporting<S>
            where
                BufferOf<S>: Send,
            {
                fn proceed(
                    self: Box<Self>,
                    silo: &'static S,
                    outcome: Result<crate::host::Reply, CallError>,
                    owed: Owed<S>,
                ) {
                    let Self { continuation, trace } = *self;
                    let reply = match continuation.wanted {
                        Wanted::Reply => encoded::<S>(outcome),
                        Wanted::Acknowledgement => acknowledged::<S>(outcome),
                    };
                    let frame = outcome_frame::<S>(continuation, reply, trace);
                    let _ingress_full = route_for(silo, frame, Sink::owing(owed));
                }

                fn continuation(&self, _: &'static S) -> Option<Continuation<BufferOf<S>>> {
                    Some(self.continuation.clone())
                }

                fn wanted(&self) -> Wanted {
                    self.continuation.wanted
                }
            }

            /// The acknowledgement in `outcome`, as it crosses silos.
            fn acknowledged<S: Silo>(outcome: Result<crate::host::Reply, CallError>) -> Result<BufferOf<S>, CallError> {
                let ended = crate::context::downcast::<Acknowledgement>(outcome?)?;
                Ok(BufferOf::<S>::from(ended.as_bytes().to_vec()))
            }

            /// Where the outcome of call `id` from `peer` goes: back across
            /// the link, as its encoded reply or as no reply. Its caller stops
            /// waiting at `ends`, if `header` says so.
            fn answer<S>(peer: PeerOf<S>, id: u64, header: Header, ends: Option<Duration>) -> Continue<S>
            where
                S: Route<SpawnApi<$task>>,
                $($bounds)*
            {
                Box::new(Answering::<S> { peer, id, header, ends })
            }

            /// The outcome of call `id` from `peer`, made with `header`, on
            /// its way back across the link: from a task of the silo's spawner,
            /// or, while that has no room, from the silo's [ingress](respond).
            struct Answering<S: Silo> {
                peer: PeerOf<S>,
                id: u64,
                header: Header,
                /// When its caller stops waiting, if `header` says so.
                ends: Option<Duration>,
            }

            impl<S> crate::host::Proceed<S> for Answering<S>
            where
                S: Route<SpawnApi<$task>>,
                $($bounds)*
            {
                fn proceed(
                    self: Box<Self>,
                    silo: &'static S,
                    outcome: Result<crate::host::Reply, CallError>,
                    owed: Owed<S>,
                ) {
                    let reply = encoded::<S>(outcome);
                    let Self { peer, id, header, .. } = *self;
                    let frame = answer_frame::<S>(header, id, reply);
                    let answer = (peer, frame, owed);
                    let sent = try_spawn_with(silo, answer, |(peer, frame, owed)| {
                        send_frame(silo, peer, frame, Sink::owing(owed))
                    });
                    if let Err((peer, frame, owed)) = sent {
                        respond(silo, peer, frame, owed);
                    }
                }

                fn continuation(&self, _: &'static S) -> Option<Continuation<BufferOf<S>>> {
                    None
                }

                fn caller(&self) -> Option<(PeerOf<S>, u64)> {
                    Some((self.peer.clone(), self.id))
                }

                fn ends(&self) -> Option<Duration> {
                    self.ends
                }

                fn expendable(&self) -> bool {
                    crate::timers::is_due(self.header.message)
                }
            }

            /// Deliver a request, outcome or topic item for a grain of `I`
            /// that arrived from `peer`, or that this silo retries, as
            /// `attempt` says. Once a drain is known to leave its grain
            /// without a host, a retried frame waits for one until its
            /// deadline. While this silo is fenced, a frame
            /// from a peer is declined with how long until its claims lapse,
            /// and any other waits for them to lapse, until its deadline.
            /// A frame whose grain this silo remembers on the silo it came
            /// from is not sent back there: this silo distrusts that
            /// location and asks again where the grain lives. A frame whose
            /// grain lives on a third silo is sent on, and the peer hears
            /// before it leaves that this silo answers for it. A call or a one-way
            /// message from a peer whose grain has no room is declined as
            /// [full](crate::Declined::Full), at once or, if it is offered, once
            /// its leave ended, and an outcome as
            /// [`Busy`](crate::Declined::Busy) once its deadline passed, both
            /// unanswered: that peer tells whoever waits for the outcome what
            /// became of it. A call this silo handed itself waits for room
            /// until its deadline. An outcome
            /// for a grain retiring from this silo as it drains, which
            /// cannot cross again as a request, waits for the activation to
            /// end and is sent on as it came. A frame for a stateless grain that
            /// comes straight from its sender goes to another silo that hosts it
            /// as soon as this one drains. A call held for another silo is
            /// given up in time for its caller to hear of it. While this
            /// silo drains, one that waits here and is not [needed](need_of)
            /// is given up once the directory answered that no silo can host
            /// its grain. The silo's drains wait for
            /// all of this, and for the reply it leads to, through `passage`.
            fn inbound<I, S>(
                silo: &'static S,
                peer: PeerOf<S>,
                frame: Frame<BufferOf<S>, PeerOf<S>>,
                receipt: Sink<S>,
                (attempt, times): (Attempt, Times),
                passage: Passage<S>,
            ) -> $task
            where
                I: DecodeRequest<CodecOf<S>> + GrainInterface<Key: Hash>,
                S: Route<I, Implements: DecodeMail<CodecOf<S>>> + Route<SpawnApi<$task>>,
                CodecOf<S>: Decode<I::Key>,
                $($bounds)*
                $($inbound)*
            {
                Box::pin(async move {
                    if times.over(silo.binding().now()) {
                        return overdue(silo, peer, frame, (attempt, times), (receipt, passage.held)).await;
                    }
                    let (header, need, until) = (frame.header, need_of::<S>(&frame), delivery::until(silo, times.leaves_by()));
                    let origin = frame.peer.clone().unwrap_or_else(|| peer.clone());
                    let Passage { mut entering, held } = passage;
                    let sink = sink_of::<S>(silo, &frame, &origin, times.ends, held.clone());
                    let Some((mut key, request)) = decoded::<I, S>(silo, &frame) else {
                        return give_up(silo, (header, &origin), (need, Loss::Undecodable), sink, receipt);
                    };
                    #[cfg(feature = "tracing")]
                    let name = <<S as Route<I>>::Implements as DecodeMail<CodecOf<S>>>::message_name(header.message);
                    let (waits, call) = (attempt.again() || receipt.awaited().is_none(), matches!(header.kind, Kind::Call(_)));
                    // The sender of one that does not wait here keeps it.
                    let (pressing, foreign) = (if waits { need } else { Need::Needed }, silo.network().is_none_or(|network| network.me != peer));
                    let declines = !waits && (call || (foreign && header.kind == Kind::Send));
                    let (mut fresh, mut kept) = (header.hops > 0 || attempt.again(), attempt.held_back());
                    let mut value = (request, sink);
                    loop {
                        #[cfg(feature = "tracing")]
                        let cause = crate::trace::Cause::frame(&header, &origin, name);
                        let delivered = Delivery::<$kind>::deliver_to::<I, S, _, _>(
                            silo,
                            crate::cluster::routed::<I, S>,
                            key,
                            value,
                            times.waits_until(),
                            fresh,
                            matches!(header.kind, Kind::Send | Kind::Call(_)),
                            !fresh && crate::cluster::ingress::requests::may_send_on(silo, &origin),
                            (if declines && foreign && times.leave.is_none() { crate::delivery::Patience::Hasty } else { crate::delivery::Patience::Refuse }, pressing),
                            &mut kept,
                            move |key, (request, sink)| {
                                let envelope: Envelope<I, S, crate::host::Mail<I, S>> = Envelope::new(key, request, sink, times.deadline);
                                #[cfg(feature = "tracing")]
                                let envelope = envelope.because(cause);
                                envelope
                            },
                        )
                        .await;
                        let Err(refusal) = delivered else {
                            return took(receipt);
                        };
                        drop(matches!(refusal, Refusal::Remote(..)).then(|| entering.take()));
                        (key, value) = match refusal {
                            Refusal::Remote(holder, at, (request, sink)) if attempt.again() => {
                                match transmit_to::<I, S>(silo, (holder, at.clone()), frame.clone(), times, &mut None).await {
                                    Handed::Taken => {
                                        sink.release();
                                        return took(receipt);
                                    }
                                    Handed::Unconfirmed => {
                                        return give_up(silo, (header, &origin), (need, Loss::Lost), sink, receipt);
                                    }
                                    Handed::Busy | Handed::Refused => {}
                                }
                                if !crate::delivery::wait_out(silo, Duration::ZERO, until).await {
                                    return give_up(silo, (header, &origin), (need, Loss::Unreachable), sink, receipt);
                                }
                                (at, (request, sink))
                            }
                            Refusal::Remote(holder, at, value) if !fresh && holder == origin => (at, value),
                            Refusal::Remote(holder, _, (_, sink))
                                if header.kind == Kind::Send && header.hops > 0 && holder == peer =>
                            {
                                return give_up(silo, (header, &origin), (need, Loss::Lost), sink, receipt);
                            }
                            Refusal::Remote(holder, at, (_, sink)) => {
                                let receipt = answers_for(receipt);
                                if let Err(loss) = forward::<I, S>(silo, origin.clone(), (holder, at), frame, times).await {
                                    return give_up(silo, (header, &origin), (need, loss), sink, receipt);
                                }
                                sink.release();
                                return took(receipt);
                            }
                            Refusal::Fenced(lapse_in, _, (_, sink)) if !waits => {
                                sink.release();
                                return decline(receipt, crate::Declined::Fenced(lapse_in));
                            }
                            Refusal::Fenced(lapse_in, at, (request, sink)) => {
                                if !crate::delivery::wait_out(silo, lapse_in, until).await {
                                    return give_up(silo, (header, &origin), (need, kept.loss(Loss::Refused)), sink, receipt);
                                }
                                (at, (request, sink))
                            }
                            Refusal::Full((_, sink)) if declines => {
                                sink.release();
                                return decline(receipt, crate::Declined::Full);
                            }
                            Refusal::Refused((_, sink)) | Refusal::Full((_, sink)) | Refusal::Ended((_, sink)) if receipt.awaited().is_some() && (declines || !call) => {
                                sink.release();
                                return decline(receipt, crate::Declined::Busy);
                            }
                            Refusal::Refused((_, sink)) | Refusal::Full((_, sink)) | Refusal::Ended((_, sink)) => {
                                return give_up(silo, (header, &origin), (need, kept.loss(Loss::Refused)), sink, receipt);
                            }
                        };
                        fresh = true;
                    }
                })
            }

            /// Where the outcome of the request in `frame` from `origin`
            /// goes: back to a caller awaiting it until `ends`, to the grain its
            /// continuation names, or nowhere. The silo's drains wait for
            /// it through `held`.
            fn sink_of<S>(
                silo: &'static S,
                frame: &Frame<BufferOf<S>, PeerOf<S>>,
                origin: &PeerOf<S>,
                ends: Option<Duration>,
                held: Hold<S>,
            ) -> Sink<S>
            where
                S: Route<SpawnApi<$task>>,
                $($bounds)*
            {
                let header = frame.header;
                if need_of::<S>(frame) == Need::Expendable
                    && matches!(header.kind, Kind::Outcome | Kind::NoOutcome(_))
                {
                    return Sink::nobody();
                }
                match (header.kind, frame.continuation.clone()) {
                    (Kind::Call(id), _) => Sink::wire(silo, answer::<S>(origin.clone(), id, header, ends), held),
                    (Kind::Send, Some(continuation)) => {
                        Sink::wire(silo, Box::new(Reporting::<S> { continuation, trace: header.trace }), held)
                    }
                    (
                        Kind::Send
                        | Kind::Reply(_)
                        | Kind::NoReply(..)
                        | Kind::Outcome
                        | Kind::NoOutcome(_)
                        | Kind::Moved,
                        _,
                    ) => Sink::ignore(),
                }
            }

            /// The key and the request of `frame`, for a grain of `I`, as
            /// the silo's codec reads them; `None` when it cannot.
            fn decoded<I, S>(
                silo: &'static S,
                frame: &Frame<BufferOf<S>, PeerOf<S>>,
            ) -> Option<(I::Key, crate::host::Mail<I, S>)>
            where
                I: DecodeRequest<CodecOf<S>> + GrainInterface,
                S: Route<I, Implements: DecodeMail<CodecOf<S>>>,
                CodecOf<S>: Decode<I::Key>,
            {
                let header = frame.header;
                let codec = &silo.network()?.codec;
                let key = codec.decode(frame.key.as_ref()).ok()?;
                let payload = frame.payload.as_ref();
                let to = frame.continuation.as_ref();
                let request = match (header.kind, to) {
                    (Kind::Send | Kind::Call(_), _) => {
                        <S as Route<I>>::Implements::decode_mail(codec, header.message, payload)
                            .map(<S as Route<I>>::mail)
                    }
                    (Kind::Outcome, Some(to)) => {
                        I::decode_outcome(codec, header.message, to.context.as_ref(), Ok(payload))
                            .map(crate::host::Mail::<I, S>::from)
                    }
                    (Kind::NoOutcome(error), Some(to)) => {
                        I::decode_outcome(codec, header.message, to.context.as_ref(), Err(error))
                            .map(crate::host::Mail::<I, S>::from)
                    }
                    (
                        Kind::Outcome
                        | Kind::NoOutcome(_)
                        | Kind::Reply(_)
                        | Kind::NoReply(..)
                        | Kind::Moved,
                        _,
                    ) => return None,
                };
                Some((key, request.ok()?))
            }

            /// Start `task` on the binding, or hand it to the silo's
            /// spawner, which waits for room, while the binding has none.
            /// The ingress never waits for room itself: it reads the replies
            /// other tasks wait for. `false` when the spawner had no room
            /// either.
            pub(in crate::cluster::ingress) fn start<S>(silo: &'static S, task: $task) -> bool
            where
                S: Route<SpawnApi<$task>>,
                S::Binding: $spawn,
            {
                match silo.binding().$method(task) {
                    Ok(()) => true,
                    Err(task) => spawn_detached(silo, task),
                }
            }

            /// [`inbound`](fn@inbound), for a frame of a kind that a drain
            /// [shut](Attempt::Shut) the silo to: one for a grain that this silo
            /// pins, pools or hosts stateless is declined as if no silo hosted
            /// the grain, because of the drain, so that its sender looks for
            /// another silo that does.
            fn shut_out<I, S>(
                silo: &'static S,
                peer: PeerOf<S>,
                frame: Frame<BufferOf<S>, PeerOf<S>>,
                receipt: Sink<S>,
                (attempt, times): (Attempt, Times),
                passage: Passage<S>,
            ) -> $task
            where
                I: DecodeRequest<CodecOf<S>> + GrainInterface<Key: Hash>,
                S: Route<I, Implements: DecodeMail<CodecOf<S>>> + Route<SpawnApi<$task>>,
                CodecOf<S>: Decode<I::Key>,
                $($bounds)*
                $($inbound)*
            {
                Box::pin(async move {
                    let kept = {
                        let key = silo.network().and_then(|network| network.codec.decode(frame.key.as_ref()).ok());
                        let host = crate::cluster::routed::<I, S>(silo);
                        key.is_some_and(|key| host.is_some_and(|host| host.keeps(silo, &key)))
                    };
                    if kept {
                        return decline(receipt, crate::Declined::Fenced(Duration::ZERO));
                    }
                    inbound::<I, S>(silo, peer, frame, receipt, (attempt, times), passage).await;
                })
            }

            /// [`inbound`](fn@inbound), for a frame this silo retries, which waits first,
            /// as `attempt` says: once its time ran out by then, it is given
            /// up.
            fn again<I, S>(
                silo: &'static S,
                peer: PeerOf<S>,
                mut frame: Frame<BufferOf<S>, PeerOf<S>>,
                receipt: Sink<S>,
                (attempt, times): (Attempt, Times),
                passage: Passage<S>,
            ) -> $task
            where
                I: DecodeRequest<CodecOf<S>> + GrainInterface<Key: Hash>,
                S: Route<I, Implements: DecodeMail<CodecOf<S>>> + Route<SpawnApi<$task>>,
                CodecOf<S>: Decode<I::Key>,
                $($bounds)*
                $($inbound)*
            {
                Box::pin(async move {
                    let header = frame.header;
                    let origin = frame.peer.clone().unwrap_or_else(|| peer.clone());
                    if let Err(loss) = rest(silo, attempt, times.leaves_by()).await {
                        let need = need_of::<S>(&frame);
                        let continuation = frame.continuation.filter(|_| header.kind == Kind::Send);
                        return abandon(silo, header, origin, continuation, (need, loss), (receipt, passage.held)).await;
                    }
                    times.stamp(silo.binding().now(), &mut frame.header);
                    inbound::<I, S>(silo, peer, frame, receipt, (attempt, times), passage).await;
                })
            }

            /// Hand the attempt in `frame`, which `peer` sent, to its grain of
            /// `I`, and answer how far the grain got. The peer hears at once that
            /// the frame arrived, so that a grain without room holds up none of
            /// its others, and the frame counts among those the ingress holds until
            /// its grain has it. One whose grain lives elsewhere is not sent on: `peer`
            /// hears where the grain is, and that no answer will come. The silo's
            /// drains wait for all of this through `passage`, but not for a fence
            /// to lapse or for a silo that hosts the grain.
            fn attempted<I, S>(
                silo: &'static S,
                peer: PeerOf<S>,
                frame: Frame<BufferOf<S>, PeerOf<S>>,
                receipt: Sink<S>,
                (attempt, times): (Attempt, Times),
                passage: Passage<S>,
            ) -> $task
            where
                I: DecodeRequest<CodecOf<S>> + GrainInterface<Key: Hash>,
                S: Route<I, Implements: DecodeMail<CodecOf<S>>> + Route<SpawnApi<$task>>,
                CodecOf<S>: Decode<I::Key>,
                $($bounds)*
                $($inbound)*
            {
                let arrived = silo.binding().now();
                Box::pin(async move {
                    let started = silo.binding().now();
                    if times.over(started) {
                        return overdue(silo, peer, frame, (attempt, times), (receipt, passage.held)).await;
                    }
                    let waited = started.saturating_sub(arrived);
                    let header = frame.header;
                    let origin = frame.peer.clone().unwrap_or(peer);
                    let need = need_of::<S>(&frame);
                    let sink = sink_of::<S>(silo, &frame, &origin, times.ends, passage.held);
                    let receipt = answers_for(receipt);
                    let decoded = silo.network().and_then(|network| {
                        let key = network.codec.decode(frame.key.as_ref()).ok()?;
                        let mut attempt = teatro::system::Attempt::from_bytes(frame.payload.as_ref())?;
                        for ttl in attempt.entries.iter_mut().filter_map(|entry| entry.ttl.as_mut()) {
                            *ttl = ttl.saturating_sub(waited);
                        }
                        Some((key, crate::attempt::decode::<I, S, _>(silo, &attempt)))
                    });
                    let Some((key, decoded)) = decoded else {
                        return give_up(silo, (header, &origin), (need, Loss::Undecodable), sink, receipt);
                    };
                    let asker = Some(origin.clone());
                    let patience = crate::delivery::Patience::Refuse;
                    let offered = crate::attempt::$flavor::offer::<I, S>(silo, key, decoded, asker, patience).await;
                    took(receipt);
                    let progress = match offered {
                        Offered::Queued(answer) => crate::attempt::answered::<S>(answer).await,
                        Offered::Answered(progress) => Some(progress),
                        Offered::Elsewhere(holder) => {
                            let empty = BufferOf::<S>::from(Vec::new());
                            let notice = Frame::moved(header, frame.key, empty, holder);
                            let _spawner_full = spawn_detached(silo, send_frame(silo, origin, notice, Sink::nobody()));
                            None
                        }
                        Offered::Unknown => None,
                    };
                    match progress {
                        Some(progress) => {
                            let progress = BufferOf::<S>::from(progress.to_bytes());
                            sink.complete(Ok(crate::host::Reply(Box::new(Encoded(progress)))));
                        }
                        None => sink.fail(CallError::NoReply),
                    }
                })
            }

            /// Start the task delivering a request, outcome or topic item
            /// for a grain of `I` that arrived from `peer`. Its time runs from
            /// now on, however long the task waits for room before it runs.
            pub(in crate::cluster::ingress) fn received<I, S>(
                silo: &'static S,
                peer: PeerOf<S>,
                frame: Frame<BufferOf<S>, PeerOf<S>>,
                receipt: Sink<S>,
                attempt: Attempt,
                passage: Passage<S>,
            ) -> bool
            where
                I: DecodeRequest<CodecOf<S>> + GrainInterface<Key: Hash>,
                S: Route<I, Implements: DecodeMail<CodecOf<S>>> + Route<SpawnApi<$task>>,
                S::Binding: $spawn,
                CodecOf<S>: Decode<I::Key>,
                $($bounds)*
                $($inbound)*
            {
                let origin = frame.peer.as_ref().unwrap_or(&peer);
                let times = attempt.times(silo, &frame.header, origin);
                if frame.header.is_attempt() && matches!(frame.header.kind, Kind::Call(_)) {
                    return start(silo, attempted::<I, S>(silo, peer, frame, receipt, (attempt, times), passage));
                }
                let deliver = match attempt {
                    Attempt::First { .. } => inbound::<I, S>,
                    Attempt::Shut { .. } => shut_out::<I, S>,
                    Attempt::Again { .. } => again::<I, S>,
                    Attempt::Allowed { .. } => allowed::<I, S>,
                };
                start(silo, deliver(silo, peer, frame, receipt, (attempt, times), passage))
            }
        }
    };
}

each_flavor!(inbound);

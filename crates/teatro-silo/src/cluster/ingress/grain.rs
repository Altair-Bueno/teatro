//! The ingress grain, and joining the cluster that starts it.

use core::fmt;
use core::marker::PhantomData;

use hashbrown::HashMap;
use teatro::Grain;
use teatro::Pinned;
use teatro::runtime::Fingerprint;
use teatro::system::IngressApi;

use super::Inbound;
use crate::binding::Silo;
use crate::cluster::BufferOf;
use crate::cluster::PeerOf;
use crate::host::Relocate;

/// The grain behind the silo's [`IngressApi`]: links hand it every frame
/// they read. It files replies with the silo's calls grain, and hands each
/// request to a task of type `F` that delivers it to its grain, so a busy
/// grain never holds up the frames behind it. Whoever made a call it cannot
/// deliver hears whether the call may have run.
pub struct Ingress<S: Silo, F> {
    pub(crate) inbound: HashMap<Fingerprint, Inbound<S>>,
    pub(crate) reached: HashMap<Fingerprint, Relocate<S>>,
    pub(crate) tasks: PhantomData<fn() -> F>,
}

impl<S: Silo, F> fmt::Debug for Ingress<S, F> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Ingress")
            .field("interfaces", &self.inbound.len())
            .field("reached", &self.reached.len())
            .finish()
    }
}

impl<S: Silo, F: 'static> Grain for Ingress<S, F> {
    type Interface = IngressApi<BufferOf<S>, PeerOf<S>>;
    type Error = core::convert::Infallible;
}

impl<S: Silo, F: 'static> Pinned for Ingress<S, F> {}

macro_rules! grain {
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
            use core::future::poll_fn;
            use core::marker::PhantomData;
            use core::pin::pin;
            use core::time::Duration;

            use futures_util::future::{Either, select};
            use futures_util::stream::{FuturesUnordered, StreamExt as _};
            use hashbrown::HashMap;

            use teatro::system::{Allow, CallId, Frame, Kind, Receive, Respond, Retry, SpawnApi};
            use teatro::CallError;

            use super::Ingress;
            use crate::binding::{Binding as _, Capacity, Channels as _, Route, Silo, $spawn};
            use crate::cluster::ingress::{Attempt, Passage};
            use crate::cluster::ingress::inbound::$flavor::start;
            use crate::cluster::ingress::membership::$flavor::{Membership, alarmed, steer};
            use crate::cluster::ingress::prelude::*;
            use crate::cluster::ingress::receipts::{call_of, decline, lose, need_of, outcome_frame, route_for, took, turn_of};
            use crate::cluster::ingress::relay::{Keeping, Kept};
            use crate::cluster::ingress::relay::$flavor::{answer_frame, relay, send_frame};
            use crate::cluster::ingress::requests::Requests;
            use crate::cluster::{Answer, Callee, GivenBack, Joining, Loss, Network, Queues};
            use crate::config::HostConfig;
            use crate::delivery;
            use crate::delivery::Delivery;
            use crate::delivery::{Times, Turn};
            use crate::host::{Boot, Drained, Hold, Hooks, Owed, Sink};
            use crate::crash::fatal;
            use crate::spawner::{Refused, try_spawn_detached};

            /// Join a cluster as `joining` describes: starts the silo's
            /// calls and ingress grains, and advertises the grains it
            /// hosts once the silo starts. Every grain the silo hosts whose
            /// placement lets it live on another silo is served to other
            /// silos, as [`Serves`](crate::cluster::Serves) tells, whichever order the silo hosts
            /// them and joins in.
            ///
            /// The silo must host a spawner of this flavour, before or after
            /// it joins, or it does not [start](Boot::start):
            /// [`NotStarted::NoSpawner`](crate::NotStarted::NoSpawner). One of
            /// the application's own, pinned as
            /// [`SpawnApi`](teatro::system::SpawnApi), counts, as does the
            /// [share](crate::Host::share) of another silo's.
            pub fn network<S>(boot: &mut Boot<S>, joining: Joining<S>) -> Network<S>
            where
                S: Route<SpawnApi<$task>>,
                S::Binding: $spawn,
                $($bounds)*
                $($network)*
            {
                let Joining { me, codec, seed, config, links, directory } = joining;
                let (landing, places, freed) = crate::cluster::Landing::open(Capacity::Unbounded);
                let (allow, allowed) = ChannelsOf::<S>::channel(Capacity::Unbounded);
                let queues = Queues::new(me.clone(), config.offers, config.refusal_margin, allow, landing.turns(), freed);
                let calls = crate::$flavor::pin_all(
                    boot,
                    HostConfig::builder().mailbox(config.calls_mailbox).build(),
                    Calls::<S>::new(config.pending_calls.limit(), config.in_flight.limit(), places, queues),
                );
                let (mailbox, inbox) = ChannelsOf::<S>::channel(config.ingress_mailbox);
                let (aside, own) = ChannelsOf::<S>::channel(Capacity::Unbounded);
                let (overflow, overflowed) = ChannelsOf::<S>::channel(Capacity::Unbounded);
                let ingress = Host::pinned(HashMap::new(), Some(mailbox));
                let (withdraw, withdrawn) = ChannelsOf::<S>::channel(Capacity::ONE);
                let (leave, left) = ChannelsOf::<S>::channel(Capacity::ONE);
                let (window, windows) = ChannelsOf::<S>::channel(Capacity::ONE);
                let (alarm, alarms) = ChannelsOf::<S>::channel(Capacity::Unbounded);
                let (outlasted, outlasting) = ChannelsOf::<S>::channel(Capacity::Unbounded);
                let (begin, began) = ChannelsOf::<S>::channel(Capacity::Unbounded);
                let (serving, serves) = ChannelsOf::<S>::channel(Capacity::ONE);
                let (retire, retired) = ChannelsOf::<S>::channel(Capacity::Unbounded);
                let shutting = crate::cluster::ingress::requests::shutting(boot);
                boot.on_fence(alarmed::<S>);
                let (lease, renew_every, limit) = (config.lease, config.renew_every, config.ingress_requests);
                // What the directory says of a grain reaches its activator in a
                // task, which only the silo's spawner runs.
                let spawns = |silo: &'static S| {
                    Route::<SpawnApi<$task>>::host(silo).mailbox(silo, &()).is_some()
                };
                boot.join(spawns, move |silo, hooks| {
                    crate::cluster::ingress::membership::warn_of_short_timeout(silo, renew_every);
                    let Hooks { reached, fences, served } = hooks;
                    let membership = Membership {
                        adverts: served
                            .iter()
                            .map(|served| (served.interface, served.version, served.eligibility))
                            .collect(),
                        lease,
                        renew_every,
                    };
                    let grain = Ingress::<S, $task> {
                        inbound: served
                            .into_iter()
                            .map(|served| (served.interface, served.inbound))
                            .collect(),
                        reached: reached.into_iter().collect(),
                        tasks: PhantomData,
                    };
                    let ingress: $task = Box::pin(fatal("the ingress", grain.run(silo, Requests::new([inbox, own, overflowed, allowed], (began, serves), retired, shutting, limit))));
                    silo.binding().$method(ingress).map_err(|_task| Refused)?;
                    let renewing: $task = Box::pin(fatal("the lease renewal", membership.run(silo, fences, (alarms, outlasting), withdrawn, (left, windows))));
                    silo.binding().$method(renewing).map_err(|_task| Refused)
                });
                boot.on_drain(move |_| steer::<S>(withdraw.clone()));
                let landed_retire = retire.clone();
                boot.on_replied(move |silo, until: Option<Duration>| {
                    let (told, lost) = ChannelsOf::<S>::channel(Capacity::ONE);
                    let _ingress_gone = ChannelsOf::<S>::try_send(&begin, told);
                    let replied = replied(silo, retire.clone(), lost, until);
                    async move {
                        let cut_short = !replied.await;
                        Drained { cut_short, ..Drained::default() }
                    }
                });
                boot.on_landed(move |silo, until: Option<Duration>| {
                    let retire = landed_retire.clone();
                    async move {
                        let cut_short = !landed(silo, retire, until).await;
                        Drained { cut_short, ..Drained::default() }
                    }
                });
                boot.on_left(move |_, until: Option<Duration>| {
                    if let Some(until) = until {
                        let _membership_gone = ChannelsOf::<S>::try_send(&window, until);
                    }
                    let left = steer::<S>(leave.clone());
                    async move {
                        left.await;
                        Drained::default()
                    }
                });
                Network {
                    me,
                    codec,
                    seed,
                    frame_limit: config.frame_limit,
                    max_forwards: config.max_forwards,
                    fence_margin: config.fence_margin,
                    fenced_retry: config.fenced_retry,
                    refusal_margin: config.refusal_margin,
                    alarm,
                    outlasted,
                    serving,
                    links,
                    directory,
                    calls,
                    landing,
                    ingress,
                    aside,
                    overflow,
                }
            }

            /// Wait until every request the silo's ingress took in by now
            /// was handed on, and its reply left, for the response timeout
            /// and until `until` at most; whether they all did, with no
            /// reply reported on `lost`.
            async fn replied<S: Silo>(
                silo: &'static S,
                retire: crate::host::Stopper<S>,
                mut lost: crate::host::Finished<S>,
                until: Option<Duration>,
            ) -> bool {
                let left = delivery::until(silo, until).saturating_sub(silo.binding().now());
                let lapsed = pin!(silo.binding().sleep(left));
                matches!(select(pin!(steer::<S>(retire)), lapsed).await, Either::Left(_))
                    && ChannelsOf::<S>::try_recv(&mut lost).is_none()
            }

            /// Wait until every one-way request or outcome that links carry was
            /// taken by its peer, what came back of it was told as lost or, to be
            /// sent again, handed on by the silo's ingress: by `until`, or,
            /// without it, within the response timeout. Whether all that
            /// happened, which it did not when the calls grain gave no answer. A
            /// request that comes back takes to the air again, so it asks until
            /// nothing more did.
            async fn landed<S>(
                silo: &'static S,
                retire: crate::host::Stopper<S>,
                until: Option<Duration>,
            ) -> bool
            where
                S: Silo,
                $($bounds)*
            {
                let left = until.map_or(silo.config().response_timeout, |until| {
                    until.saturating_sub(silo.binding().now())
                });
                let landing = pin!(async {
                    let mut before = sounded(silo).await?;
                    loop {
                        steer::<S>(retire.clone()).await;
                        let returned = sounded(silo).await?;
                        if returned == before {
                            return Some(());
                        }
                        before = returned;
                    }
                });
                let lapsed = pin!(silo.binding().sleep(left));
                matches!(select(landing, lapsed).await, Either::Left((Some(()), _)))
            }

            /// How many requests came back to the ingress so far, once nothing
            /// that is on its way now is; `None` when the calls grain is gone or does not
            /// answer.
            async fn sounded<S>(silo: &'static S) -> Option<usize>
            where
                S: Silo,
                $($bounds)*
            {
                let (told, mut tells) = ChannelsOf::<S>::channel(Capacity::ONE);
                let asked = Delivery::<$kind>::to_pinned(
                    silo,
                    crate::cluster::calls::<S>,
                    (),
                    crate::cluster::Sound::<S> { told },
                    None,
                    |key, msg| Envelope::internal(key, msg.into()),
                );
                asked.await.ok()?;
                ChannelsOf::<S>::recv(&mut tells).await
            }

            impl<S> Ingress<S, $task>
            where
                S: Route<SpawnApi<$task>>,
                S::Binding: $spawn,
                $($bounds)*
            {
                /// File, deliver or refuse one frame from `from`, or one this
                /// silo retries, as `attempt` says, and tell `receipt` whether
                /// the silo took it. A request it cannot take from a peer is
                /// declined, so that its sender tells whoever waits. The answer
                /// to a call it retried and has no room for leaves from a task
                /// of the silo's spawner, and is handed back while the spawner
                /// has no room, for the ingress to send it beside everything
                /// else; one to a call of this silo is filed at once. The
                /// silo's drains wait for the frame through `passage`.
                async fn receive(
                    &self,
                    silo: &'static S,
                    from: PeerOf<S>,
                    frame: Frame<BufferOf<S>, PeerOf<S>>,
                    receipt: Sink<S>,
                    attempt: Attempt,
                    passage: Passage<S>,
                ) -> Option<$task> {
                    let held = passage.held.clone();
                    let answer = match frame.header.kind {
                        Kind::Reply(id) => Answer { id, reply: Ok(frame.payload) },
                        Kind::NoReply(id, error) => Answer { id, reply: Err(error) },
                        Kind::Send | Kind::Call(_) | Kind::Outcome | Kind::NoOutcome(_) => {
                            let (header, id) = (frame.header, frame.id);
                            let need = need_of::<S>(&frame);
                            let origin = frame.peer.clone().unwrap_or_else(|| from.clone());
                            let continuation = frame.continuation.clone();
                            let declining = receipt.awaited();
                            // `Ok` says whether the task that now owns the receipt was
                            // started; `Err` hands it back where nothing serves the frame.
                            let started =
                                match (self.inbound.get(&header.interface), header.kind) {
                                    (Some(inbound), _) => Ok(inbound(silo, from, frame, receipt, attempt, passage)),
                                    (None, Kind::Send | Kind::Outcome | Kind::NoOutcome(_)) => {
                                        let relaying = relay(silo, from, frame, receipt, attempt, held.clone());
                                        Ok(start(silo, relaying))
                                    }
                                    (None, Kind::Call(_)) if attempt.again() => {
                                        let relaying = relay(silo, from, frame, receipt, attempt, held.clone());
                                        Ok(start(silo, relaying))
                                    }
                                    (
                                        None,
                                        Kind::Call(_)
                                        | Kind::Reply(_)
                                        | Kind::NoReply(..)
                                        | Kind::Moved,
                                    ) => Err(receipt),
                                };
                            let unserved = match started {
                                Ok(true) => return None,
                                Ok(false) => None,
                                Err(receipt) => Some(receipt),
                            };
                            let loss = if unserved.is_some() { Loss::Unserved } else { Loss::Refused };
                            if matches!(attempt, Attempt::Allowed { .. }) {
                                drop(turn_of(silo, (&header, id), &origin));
                            }
                            if loss == Loss::Unserved || declining.is_none() {
                                lose(silo, header, Some(origin.clone()), (need, loss), None);
                            }
                            if let Some(sender) = declining {
                                decline(Sink::<S>::awaiting(sender), crate::Declined::Busy);
                                return None;
                            }
                            let error = CallError::from(loss);
                            if let Some(receipt) = unserved {
                                took(receipt);
                            }
                            match (header.kind, continuation) {
                                (Kind::Call(id), _) if silo.network().is_some_and(|network| network.me == origin) => {
                                    file(silo, Answer { id, reply: Err(error) }).await;
                                }
                                (Kind::Call(id), _) => {
                                    let refusal = answer_frame::<S>(header, id, Err(error));
                                    let answering = send_frame(silo, origin, refusal, Sink::owing(Owed::to(held, need)));
                                    return try_spawn_detached(silo, answering).err();
                                }
                                (Kind::Send, Some(continuation)) => {
                                    let none = outcome_frame::<S>(continuation, Err(error), header.trace);
                                    let _ingress_full = route_for(silo, none, Sink::owing(Owed::to(held, need)));
                                }
                                (
                                    Kind::Send
                                    | Kind::Reply(_)
                                    | Kind::NoReply(..)
                                    | Kind::Outcome
                                    | Kind::NoOutcome(_)
                                    | Kind::Moved,
                                    _,
                                ) => {}
                            }
                            return None;
                        }
                        Kind::Moved => {
                            let reached = self.reached.get(&frame.header.interface);
                            if let (Some(relocate), Some(holder)) = (reached, frame.peer) {
                                let _spawner_full = relocate(silo, from, frame.key, holder);
                            }
                            took(receipt);
                            return None;
                        }
                    };
                    took(receipt);
                    file(silo, answer).await;
                    None
                }
            }

            /// Wait for `work` and drive the `responding` sends meanwhile. A
            /// channel gives room to whoever waited longest, polled or not, so a
            /// send left alone would keep what `work` waits for behind it.
            async fn beside<W: Future>(responding: &mut FuturesUnordered<$task>, work: W) -> W::Output {
                let mut work = pin!(work);
                poll_fn(|cx| {
                    while !responding.is_empty() && responding.poll_next_unpin(cx).is_ready() {}
                    work.as_mut().poll(cx)
                })
                .await
            }

            impl<S> Ingress<S, $task>
            where
                S: Route<SpawnApi<$task>>,
                S::Binding: $spawn,
                $($bounds)*
            {
                /// Keep the call or the one-way message that `retry` brings
                /// back, which is `call` here, and have the calls grain decide
                /// when it leaves again. Hands back what [`allow`](Self::allow)
                /// does when that grain is gone. The silo's drains wait for it
                /// through `held`.
                async fn keep(
                    &self,
                    silo: &'static S,
                    keeping: &mut Keeping<S>,
                    retry: Retry<BufferOf<S>, PeerOf<S>>,
                    call: CallId<PeerOf<S>>,
                    held: Hold<S>,
                ) -> Option<$task> {
                    let Retry { from, mut frame, wait, loss, drained } = retry;
                    let origin = frame.peer.clone().unwrap_or_else(|| from.clone());
                    let offered = frame.header.leave.take().is_some();
                    let times = Times::of(silo, &frame.header, &origin, true);
                    let floor = silo.network().map_or(Duration::ZERO, |network| network.fenced_retry);
                    let to = Callee { interface: frame.header.interface, key: frame.key.clone() };
                    let rests = silo.binding().now().saturating_add(wait.max(floor));
                    let until = times.leaves_by();
                    // A one-way message whose grain's silo takes nothing now
                    // may rest until it expires, and then waits as long as one
                    // that is sent. One that found no room waits for that no
                    // longer than when it was sent, however long it may live.
                    let until = if frame.header.kind == Kind::Send && loss != Loss::Refused {
                        let patient = rests.saturating_add(silo.config().response_timeout);
                        until.map_or(patient, |until| until.min(patient))
                    } else {
                        let until = delivery::until(silo, until);
                        frame.id.map_or(until, |sent| sent.until.min(until))
                    };
                    let back = GivenBack {
                        call: call.clone(),
                        to,
                        until,
                        rests,
                        full: loss == Loss::Refused,
                        offered,
                    };
                    let kept = Kept { from, frame, times, loss, drained, held };
                    let _of_an_earlier_run = keeping.calls.insert(call.clone(), kept);
                    let calls = crate::cluster::calls::<S>;
                    let told = Delivery::<$kind>::to_pinned(silo, calls, (), back, None, |key, back| {
                        Envelope::internal(key, back.into())
                    });
                    if told.await.is_ok() {
                        return None;
                    }
                    if offered {
                        drop(Turn::of(silo, call.clone(), Duration::ZERO));
                    }
                    self.allow(silo, keeping, Allow::End { call, expired: true }).await
                }

                /// Do with what is kept as the calls grain says, and wake it
                /// once that is done, as it may have found no room to say more.
                /// Hands back the answer to a call of another silo that is given
                /// up, or that finds no task to deliver it, to be sent there. The grain that a one-way message names
                /// for its outcome hears that there is none.
                async fn allow(
                    &self,
                    silo: &'static S,
                    keeping: &mut Keeping<S>,
                    word: Allow<PeerOf<S>>,
                ) -> Option<$task> {
                    crate::delivery::nudge(silo);
                    match word {
                        Allow::Wake(at) => keeping.alarm.set(silo, at),
                        Allow::Leave { call, until, offered } => {
                            let turn = offered.then(|| Turn::of(silo, call.clone(), until));
                            let Kept { from, mut frame, times, loss, drained, held } = keeping.calls.remove(&call)?;
                            let times = Times { leave: turn.as_ref().map(|_| until), ..times };
                            times.stamp(silo.binding().now(), &mut frame.header);
                            if let Some(turn) = turn {
                                turn.hand();
                            }
                            let attempt = Attempt::Allowed { until, loss, drained };
                            return self.receive(silo, from, frame, Sink::ignore(), attempt, Passage { held, entering: None }).await;
                        }
                        Allow::End { call, expired } => {
                            let Kept { from, frame, loss, held, .. } = keeping.calls.remove(&call)?;
                            let own = call.origin.is_none();
                            if !expired {
                                return None;
                            }
                            let need = need_of::<S>(&frame);
                            let origin = frame.peer.unwrap_or(from);
                            // Whoever made a call here heard that its grain had
                            // no room, and nobody else has to.
                            if !own || loss != Loss::Refused {
                                lose(silo, frame.header, Some(origin.clone()), (need, loss), None);
                            }
                            if own {
                                return None;
                            }
                            if frame.header.kind == Kind::Send {
                                if let Some(continuation) = frame.continuation {
                                    let none = outcome_frame::<S>(continuation, Err(loss.into()), frame.header.trace);
                                    let _ingress_full = route_for(silo, none, Sink::owing(Owed::to(held, need)));
                                }
                                return None;
                            }
                            let none = answer_frame::<S>(frame.header, call.id, Err(loss.into()));
                            return Some(send_frame(silo, origin, none, Sink::owing(Owed::to(held, need))));
                        }
                    }
                    None
                }
            }

            /// File `answer` with the silo's calls grain, for the caller
            /// awaiting it.
            async fn file<S>(silo: &'static S, answer: Answer<BufferOf<S>>)
            where
                S: Silo,
                $($bounds)*
            {
                let calls = crate::cluster::calls::<S>;
                let _calls_gone = Delivery::<$kind>::to_pinned(silo, calls, (), answer, None, |key, answer| {
                    Envelope::internal(key, answer.into())
                })
                .await;
            }

            impl<S> Ingress<S, $task>
            where
                S: Route<SpawnApi<$task>>,
                S::Binding: $spawn,
                $($bounds)*
            {
                /// Take every frame `requests` brings until the silo stops,
                /// telling each sender that awaits it whether the silo took
                /// the frame once its grain's mailbox holds it, rather than
                /// once its turn here ends. The replies that found no task wait
                /// for room at their links [beside] all of this, and hold up
                /// none of it.
                async fn run(self, silo: &'static S, mut requests: Requests<S>) {
                    let mut responding = FuturesUnordered::<$task>::new();
                    let mut keeping = Keeping::<S>::new();
                    while let Some((envelope, passage)) = beside(&mut responding, poll_fn(|cx| {
                        if keeping.alarm.poll(silo, cx) {
                            crate::delivery::nudge(silo);
                        }
                        requests.poll_next(silo, cx)
                    }))
                    .await
                    {
                        let until = envelope.deadline();
                        let Envelope { request, sink, .. } = envelope;
                        let answering = match request {
                            teatro::system::IngressApiRequest::Receive(Receive { from, frame }) => {
                                let shut = passage.entering.is_some() && sink.awaited().is_some() && requests.shuts_out(frame.header.kind);
                                let attempt = if shut { Attempt::Shut { until } } else { Attempt::First { until } };
                                let receiving = self.receive(silo, from, frame, sink, attempt, passage);
                                beside(&mut responding, receiving).await
                            }
                            teatro::system::IngressApiRequest::Retry(retry) => {
                                let held = sink.into_held().unwrap_or(passage.held);
                                let origin = retry.frame.peer.as_ref().unwrap_or(&retry.from);
                                if let Some(call) = call_of(silo, (&retry.frame.header, retry.frame.id), origin) {
                                    let keep = self.keep(silo, &mut keeping, retry, call, held);
                                    beside(&mut responding, keep).await
                                } else {
                                    let Retry { from, frame, wait, loss, drained } = retry;
                                    let sink = Sink::nobody();
                                    let attempt = Attempt::Again { wait, loss, drained };
                                    let receiving = self.receive(silo, from, frame, sink, attempt, Passage { held, entering: None });
                                    beside(&mut responding, receiving).await
                                }
                            }
                            teatro::system::IngressApiRequest::Respond(Respond { to, frame }) => {
                                Some(send_frame(silo, to, frame, sink))
                            }
                            teatro::system::IngressApiRequest::Allow(word) => {
                                let allowing = self.allow(silo, &mut keeping, word);
                                beside(&mut responding, allowing).await
                            }
                            teatro::system::IngressApiRequest::__Phantom(_, never) => match never {},
                        };
                        responding.extend(answering);
                    }
                }
            }
        }
    };
}

each_flavor!(grain);

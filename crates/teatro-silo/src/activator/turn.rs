//! The activator's turn, and the tasks that stop and start activations,
//! stamped out for the local and the `Send` dispatch traits.

use alloc::vec::Vec;

use teatro::GrainInterface;

use super::Active;
use super::Asking;
use crate::binding::Silo;

/// What a turn awaits once it planned.
enum Step<I: GrainInterface, S: Silo, Q: 'static, W, A> {
    Done,
    Start(W, I::Key, Active<I, S, Q>, Vec<Asking<I, S, Q>>),
    StartEach(I::Key, Vec<Asking<I, S, Q>>, Option<A>),
    Ask(A),
}

macro_rules! dispatch {
    ($handle:ident, $task:ty, $flavor:ident, $kind:ty, [$($send:tt)*], [$($bounds:tt)*], [$($key:tt)*], [$($mail:tt)*]) => {
        mod $flavor {
            use alloc::boxed::Box;
            use alloc::vec::Vec;
            use alloc::vec;
            use core::convert::Infallible;
            use core::future::Future;
            use core::hash::Hash;
            use core::task::Poll;
            use core::time::Duration;

            use teatro::Message;
            use teatro::runtime::Encode;
            use teatro::runtime::Fingerprint;
            use teatro::system::Claim;
            use teatro::system::Spawn as Run;

            use crate::activator::Active;
            use crate::activator::Asking;
            use crate::activator::Decide;
            use crate::activator::Holds;
            use crate::activator::Plan;
            use crate::activator::Question;
            use crate::activator::Seed;
            use crate::activator::directory::claimed;
            use crate::activator::directory::$flavor::ask_directory;
            use crate::activator::directory::$flavor::boxed;
            use crate::activator::directory::$flavor::hand_over;
            use crate::activator::directory::$flavor::release;
            use crate::activator::directory::encoded_key;
            use crate::activator::directory::located;
            use crate::activator::directory::lookup;
            use crate::activator::prelude::*;
            use crate::activator::turn::Step;
            use crate::binding::Channels as _;
            use crate::binding::Route;
            use crate::cluster::CodecOf;
            use crate::context::Cx;
            use crate::host::Standing;

            /// Await `work`, fencing every activation as soon as a fence
            /// arrives meanwhile rather than at the next turn, and tell when
            /// the claims of the earliest such fence lapse.
            fn fencing<'a, I, S, Q, W>(
                this: &'a mut Activator<I, S, $task, Q>,
                silo: &'static S,
                work: W,
            ) -> impl Future<Output = (W::Output, Option<Duration>)> $($send)* + use<'a, I, S, Q, W>
            where
                I: GrainInterface<Key: Hash>,
                Q: 'static,
                S: Route<I, Mail = Q> + Route<SpawnApi<$task>>,
                W: Future $($send)* + 'a,
                $($bounds)*
                $($key)*
                $($mail)*
            {
                async move {
                    let mut work = core::pin::pin!(work);
                    let mut fenced = None::<Duration>;
                    let mut listening = true;
                    loop {
                        let fences = &mut this.fences;
                        let next = core::future::poll_fn(|cx| {
                            if listening
                                && let Poll::Ready(fence) = ChannelsOf::<S>::poll_recv(fences, cx)
                            {
                                return Poll::Ready(Err(fence));
                            }
                            work.as_mut().poll(cx).map(Ok)
                        })
                        .await;
                        match next {
                            Ok(output) => return (output, fenced),
                            Err(Some(standing)) => {
                                if let Standing::Fenced(lapse) = standing {
                                    fenced = Some(fenced.map_or(lapse, |before| before.min(lapse)));
                                }
                                this.stand(silo, standing);
                            }
                            Err(None) => listening = false,
                        }
                    }
                }
            }

            /// Have the activations that still hand requests on hold each drain
            /// of `asking`.
            async fn ask_to_hold<S>(silo: &'static S, asking: Holds<S>)
            where
                S: Route<SpawnApi<$task>>,
                $($bounds)*
            {
                for (stopper, done) in asking {
                    let sending = crate::delivery::Delivery::<$kind>::offer_for(silo, stopper, None, done, |done| done);
                    let _ended = sending.await;
                }
            }

            /// Drop the senders `turned_away`, give up every message queued in
            /// `abandoned`, and tell `asker`, the activator's own, which hears it
            /// as this turn runs, unless every message was
            /// [expendable](crate::host::Sink::expendable). An attempt among the
            /// messages goes unanswered, as whoever keeps its messages tries again.
            ///
            /// Of the senders it is told before they are dropped, for a drain that
            /// waits for the activator no more and may look at any time, and again
            /// after, for one that begins meanwhile.
            fn give_up_abandoned<I, S, Q>(
                silo: &'static S,
                turned_away: Vec<Asking<I, S, Q>>,
                abandoned: Vec<crate::host::Inbox<I, S, Q>>,
                asker: Asker<S>,
            ) -> impl Future<Output = ()> $($send)* + use<I, S, Q>
            where
                I: GrainInterface<Key: Hash>,
                Q: 'static,
                S: Route<I, Mail = Q> + Route<SpawnApi<$task>>,
                CodecOf<S>: Encode<I::Key>,
                $($bounds)*
                $($key)*
                $($mail)*
            {
                async move {
                    let now = || crate::binding::Binding::now(silo.binding());
                    let mut gave_up = None;
                    if !turned_away.is_empty() {
                        let (asker, at) = (asker.clone(), now());
                        let telling = crate::delivery::Delivery::<$kind>::offer_for(silo, asker, None, at, Ask::GaveUp);
                        let _activator_gone = telling.await;
                        drop(turned_away);
                        gave_up = Some(now());
                    }
                    for mut inbox in abandoned {
                        ChannelsOf::<S>::close(&mut inbox);
                        while let Some(envelope) = ChannelsOf::<S>::recv(&mut inbox).await {
                            if envelope.is_attempt() {
                                continue;
                            }
                            let loss = crate::cluster::Loss::Refused;
                            let expendable = envelope.sink.expendable();
                            crate::delivery::give_up::<I, S>(silo, envelope, None, loss);
                            if !expendable {
                                gave_up = Some(now());
                            }
                        }
                    }
                    if let Some(at) = gave_up {
                        let telling = crate::delivery::Delivery::<$kind>::offer_for(silo, asker, None, at, Ask::GaveUp);
                        let _activator_gone = telling.await;
                    }
                }
            }

            /// Hand the activation that starts from `seed` to the silo's spawner,
            /// or `seed` back when that did not take it.
            fn spawning<I, S, Q>(
                this: &Activator<I, S, $task, Q>,
                silo: &'static S,
                seed: Seed<I, S, Q>,
            ) -> impl Future<Output = Result<(), Seed<I, S, Q>>> $($send)* + use<I, S, Q>
            where
                I: GrainInterface<Key: Hash>,
                Q: 'static,
                S: Route<I, Mail = Q> + Route<SpawnApi<$task>>,
                CodecOf<S>: Encode<I::Key>,
                $($bounds)*
                $($key)*
                $($mail)*
            {
                let activate = this.activate;
                crate::delivery::Delivery::<$kind>::forward::<SpawnApi<$task>, S, _>(
                    silo,
                    (),
                    seed,
                    None,
                    move |key, seed: Seed<I, S, Q>| {
                        let Seed { key: of, inbox, lineage, .. } = seed;
                        Envelope::internal(key, Run(activate(silo, of, inbox, lineage)).into())
                    },
                )
            }

            /// Wait until the spawner took the activation `active` of `key`, and
            /// answer `replies` with it.
            fn start<'a, I, S, Q>(
                this: &'a mut Activator<I, S, $task, Q>,
                silo: &'static S,
                spawning: impl Future<Output = Result<(), Seed<I, S, Q>>> $($send)* + 'a,
                (key, active, replies): (I::Key, Active<I, S, Q>, Vec<Asking<I, S, Q>>),
            ) -> impl Future<Output = ()> $($send)* + 'a
            where
                I: GrainInterface<Key: Hash>,
                Q: 'static,
                S: Route<I, Mail = Q> + Route<SpawnApi<$task>>,
                CodecOf<S>: Encode<I::Key>,
                $($bounds)*
                $($key)*
                $($mail)*
            {
                async move {
                    match fencing(this, silo, spawning).await {
                        (Ok(()), fenced) => {
                            this.absorb(silo);
                            let fenced = match (fenced, this.lapse) {
                                (Some(during), Some(now)) => Some(during.min(now)),
                                (during, now) => during.or(now),
                            };
                            this.started(silo, key, active, &replies, fenced);
                        }
                        (Err(seed), fenced) => {
                            let unclaimed = this.unstarted(silo, seed, active.claim, fenced);
                            if let Some((key, claim)) = unclaimed {
                                let releasing = release::<I, S>(silo, key, claim);
                                let ((), _fenced) = fencing(this, silo, releasing).await;
                            }
                        }
                    }
                }
            }

            /// Start an activation of the stateless grain `key` for each of
            /// `replies` still waited for.
            fn start_each<'a, I, S, Q>(
                this: &'a mut Activator<I, S, $task, Q>,
                silo: &'static S,
                key: I::Key,
                replies: Vec<Asking<I, S, Q>>,
            ) -> impl Future<Output = ()> $($send)* + 'a
            where
                I: GrainInterface<Key: Hash>,
                Q: 'static,
                S: Route<I, Mail = Q> + Route<SpawnApi<$task>>,
                CodecOf<S>: Encode<I::Key>,
                $($bounds)*
                $($key)*
                $($mail)*
            {
                async move {
                    for reply in replies {
                        if !reply.waits() {
                            continue;
                        }
                        let (seed, active) = this.seed(silo, key.clone(), None, None);
                        let spawning = spawning(this, silo, seed);
                        start(this, silo, spawning, (key.clone(), active, vec![reply])).await;
                    }
                }
            }

            fn turn<I, S, Q>(
                this: &mut Activator<I, S, $task, Q>,
                silo: &'static S,
                plan: Plan<I, S, Q>,
            ) -> impl Future<Output = Result<(), Infallible>> $($send)*
            where
                I: GrainInterface<Key: Hash>,
                Q: 'static,
                S: Route<I, Mail = Q> + Route<SpawnApi<$task>>,
                CodecOf<S>: Encode<I::Key>,
                $($bounds)*
                $($key)*
                $($mail)*
            {
                let step: Step<I, S, Q, _, $task> = match plan {
                    Plan::Done => Step::Done,
                    Plan::Start(seed, active, replies) => {
                        let key = seed.key.clone();
                        Step::Start(spawning(this, silo, seed), key, active, replies)
                    }
                    Plan::StartEach(key, replies) => Step::StartEach(key, replies, None),
                    Plan::Claim(key, claim) => match encoded_key::<I, S>(silo, &key) {
                        Some(encoded) => Step::Ask(boxed(Box::pin(ask_directory::<I, S, Q, _>(
                            silo,
                            key,
                            Claim::<BufferOf<S>, PeerOf<S>>::new(
                                Fingerprint::interface::<I>(),
                                encoded,
                                claim,
                            ),
                            claimed::<S>,
                            (Question::Claim(claim), None),
                        )))),
                        None => {
                            this.slots.remove(&key);
                            Step::Done
                        }
                    },
                    Plan::Locate(key, question) => match encoded_key::<I, S>(silo, &key) {
                        Some(encoded) => Step::Ask(boxed(Box::pin(ask_directory::<I, S, Q, _>(
                            silo,
                            key,
                            lookup::<I, S>(encoded),
                            located::<S>,
                            (question, None),
                        )))),
                        None => {
                            this.slots.remove(&key);
                            Step::Done
                        }
                    },
                    Plan::Seek(key, question, by, late) => {
                        let asking = encoded_key::<I, S>(silo, &key).map(|encoded| {
                            boxed(Box::pin(ask_directory::<I, S, Q, _>(
                                silo,
                                key.clone(),
                                lookup::<I, S>(encoded),
                                located::<S>,
                                (question, Some(by)),
                            )))
                        });
                        if asking.is_none() {
                            this.slots.remove(&key);
                        }
                        Step::StartEach(key, late, asking)
                    }
                    Plan::Release(key, claim) => {
                        Step::Ask(boxed(Box::pin(release::<I, S>(silo, key, claim))))
                    }
                    Plan::Hand(key, claim, question) => match encoded_key::<I, S>(silo, &key) {
                        Some(encoded) => {
                            let handing = hand_over::<I, S, Q>(silo, key, encoded, (claim, question));
                            Step::Ask(boxed(Box::pin(handing)))
                        }
                        None => {
                            this.slots.remove(&key);
                            Step::Done
                        }
                    },
                };
                async move {
                    if !this.abandoned.is_empty() || !this.turned_away.is_empty() {
                        let turned_away = core::mem::take(&mut this.turned_away);
                        let abandoned = core::mem::take(&mut this.abandoned);
                        let asker = this.starting.clone();
                        let giving_up = Box::pin(give_up_abandoned::<I, S, Q>(silo, turned_away, abandoned, asker));
                        let ((), _fenced) = fencing(this, silo, giving_up).await;
                    }
                    match step {
                        Step::Done => {}
                        Step::Ask(asking) => {
                            let ((), _fenced) = fencing(this, silo, asking).await;
                        }
                        Step::Start(spawning, key, active, replies) => {
                            start(this, silo, spawning, (key, active, replies)).await;
                        }
                        Step::StartEach(key, replies, asking) => {
                            start_each(this, silo, key, replies).await;
                            if let Some(asking) = asking {
                                let ((), _fenced) = fencing(this, silo, asking).await;
                            }
                        }
                    }
                    let asking = core::mem::take(&mut this.asking);
                    let ((), _fenced) = fencing(this, silo, ask_to_hold::<S>(silo, asking)).await;
                    this.settle_drain();
                    Ok(())
                }
            }

            impl<I, S, Q, M> $handle<M, Cx<S, ActivatorApi<I, S, Q>>> for Activator<I, S, $task, Q>
            where
                I: GrainInterface<Key: Hash>,
                Q: 'static,
                S: Route<I, Mail = Q> + Route<SpawnApi<$task>>,
                CodecOf<S>: Encode<I::Key>,
                M: Message<Reply = ()>,
                Self: Decide<M, I, S, Q>,
                $($bounds)*
                $($key)*
                $($mail)*
            {
                fn handle(
                    &mut self,
                    msg: M,
                    cx: &mut Cx<S, ActivatorApi<I, S, Q>>,
                ) -> impl Future<Output = Result<(), Infallible>> $($send)* {
                    let silo = cx.silo();
                    self.absorb(silo);
                    let plan = self.decide(silo, msg);
                    turn(self, silo, plan)
                }
            }
        }
    };
}

each_flavor!(dispatch);

//! What a reminder grain does with each message, stamped out for the local
//! and the `Send` dispatch traits.

use super::Fire;
use super::Told;

macro_rules! flavor {
    (
        $flavor:ident,
        $handle:ident,
        $query:ident,
        $task:ty,
        $kind:ty,
        $request:ident,
        $outcome:ident,
        [$($send:tt)*],
        [$($wake:tt)*],
        [$($reminders:tt)*],
        [$($front:tt)*],
        $spawn:ident,
        [$($lookout:tt)*]
    ) => {
        pub(in crate::reminders) mod $flavor {
            use core::hash::Hash;

            use teatro::runtime::{DecodeMail, Encode, EncodeMail, Fingerprint};
            use teatro::system::{ReminderName, SpawnApi};
            use teatro::{Activation as _, NoReply, Persist as _, Persistence};

            use crate::binding::Binding as _;
            use crate::cluster::{CodecOf, encode_mail};
            use crate::context::Cx;
            use crate::host::Sink;
            use crate::reminders::Arm;
            use crate::reminders::ArmEncoded;
            use crate::reminders::Change;
            use crate::reminders::Disarm;
            use crate::reminders::Due;
            use crate::reminders::Entry;
            use crate::reminders::Fired;
            use crate::reminders::Firing;
            use crate::reminders::NotArmed;
            use crate::reminders::Reminders;
            use crate::reminders::Request;
            use crate::reminders::Sending;
            use crate::reminders::Timing;
            use crate::reminders::Waking;
            use crate::reminders::firing::expired;
            use crate::reminders::firing::table_now;
            use crate::reminders::firing::undated;
            use crate::reminders::firing::undecodable;
            use crate::reminders::prelude::*;

            pub(in crate::reminders) type Api<I, Q> = RemindersApi<I, Q>;

            /// Put the reminder `name` that delivers `request`, telling the
            /// clock; on refusal, keep the table as it was. In a store that
            /// outlives the silo the request of a silo with a network is kept
            /// encoded, as that store holds bytes.
            async fn keep<S, I, Q>(
                reminders: &mut Reminders<I, Q>,
                cx: &mut Cx<S, Api<I, Q>>,
                name: ReminderName,
                timing: Timing,
                request: Request<Q>,
            ) -> Result<(), NotArmed>
            where
                S: Route<ClockApi<$kind>>
                    + Route<Api<I, Q>>
                    + Route<I, Implements: EncodeMail<CodecOf<S>>>,
                I: GrainInterface<Key: Hash>,
                Q: Clone + 'static,
                Implemented<I, S>: From<Q>,
                Waking<S, Api<I, Q>>: crate::clock::Wake<$kind>,
                $($reminders)*
            {
                let silo = cx.silo();
                let outlives_silo = Route::<Api<I, Q>>::host(silo).store_outlives_silo();
                let Some(now) = table_now::<S, I, Q>(silo) else {
                    undated::<I>();
                    cx.persist(Persistence::Skip);
                    return Err(NotArmed);
                };
                let request = match request {
                    Request::Typed(request) if outlives_silo && silo.network().is_some() => {
                        let mail = Implemented::<I, S>::from(request);
                        let encoded = encode_mail::<S, <S as Route<I>>::Implements>(silo, &mail);
                        let Some((message, payload)) = encoded else {
                            cx.persist(Persistence::Skip);
                            return Err(NotArmed);
                        };
                        Request::Encoded(message, payload.as_ref().to_vec())
                    }
                    request => request,
                };
                let armed = reminders.number(now);
                let entry = Entry::started(armed, now, timing, request);
                let before = reminders.table.insert(name, entry);
                let key = cx.id().key().clone();
                let told = reminders.$flavor(silo, &key).await;
                if told.is_err() {
                    reminders.restore(name, before);
                }
                let change = match told {
                    Err(NotArmed) => Change::Nothing,
                    Ok(()) if outlives_silo => Change::Reminders,
                    Ok(()) => Change::Deferrable,
                };
                cx.persist(reminders.persistence(change));
                told
            }

            /// Send a firing to the grain `key`, its outcome coming back to
            /// the grain's reminder grain as [`Fired`]; `false` when it did
            /// not leave.
            async fn send<S, I, Q>(
                silo: &'static S,
                key: &I::Key,
                Sending { firing, request, until, deadline, fresh }: Sending<Implemented<I, S>>,
            ) -> bool
            where
                S: Route<ClockApi<$kind>>
                    + Route<Api<I, Q>>
                    + Route<I, Implements: EncodeMail<CodecOf<S>> + DecodeMail<CodecOf<S>>>
                    + Route<SpawnApi<$task>>,
                I: GrainInterface<Key: Hash + Send>,
                Q: Clone + 'static,
                CodecOf<S>: Encode<I::Key> + Encode<Firing>,
                Implemented<I, S>: From<Q>,
                $($reminders)*
            {
                let then = crate::context::acknowledged_into::<S, Delivery, Api<I, Q>, Fired, $task>(
                    key.clone(),
                    firing,
                    crate::context::$outcome::<S, Delivery, Api<I, Q>, Fired>,
                );
                let sink = Sink::then(silo, then);
                crate::delivery::Delivery::<$kind>::send_into::<I, S>(silo, key.clone(), request, sink, (until, deadline, fresh)).await
            }

            /// Tell the silo of the one-shot reminder `reminder` of the grain `key`,
            /// given up: as refused only if none of its firings can have run.
            fn give_up<S, I, Q>(silo: &'static S, key: &I::Key, reminder: Entry<Q>)
            where
                S: Route<I, Implements: EncodeMail<CodecOf<S>>>,
                I: GrainInterface,
                Implemented<I, S>: From<Q>,
            {
                use crate::cluster::Loss;

                let message = match reminder.request {
                    Request::Typed(request) => {
                        let mail = Implemented::<I, S>::from(request);
                        silo.network().and_then(|network| {
                            let encoded = <S as Route<I>>::Implements::encode_mail(&network.codec, &mail, &mut []);
                            encoded.map(|(message, _)| message)
                        })
                    }
                    Request::Encoded(message, _) => Some(message),
                };
                let loss = if reminder.ran { Loss::Lost } else { Loss::Refused };
                let interface = Fingerprint::interface::<I>();
                let to = (interface, I::VERSION, message.unwrap_or(interface));
                crate::delivery::report(silo, to, loss, Some((I::NAME, key)));
            }

            impl<S, I, Q> teatro::$handle<Arm<Q>, Cx<S, Api<I, Q>>> for Reminders<I, Q>
            where
                S: Route<ClockApi<$kind>>
                    + Route<Api<I, Q>>
                    + Route<I, Implements: EncodeMail<CodecOf<S>>>,
                I: GrainInterface<Key: Hash>,
                Q: Clone + 'static,
                Implemented<I, S>: From<Q>,
                Waking<S, Api<I, Q>>: crate::clock::Wake<$kind>,
                $($reminders)*
            {
                async fn handle(
                    &mut self,
                    Arm { name, schedule, ttl, pacing, firings, request }: Arm<Q>,
                    cx: &mut Cx<S, Api<I, Q>>,
                ) -> Result<Result<(), NotArmed>, NoReply> {
                    let timing = (schedule, ttl, pacing, firings);
                    Ok(keep(self, cx, name, timing, Request::Typed(request)).await)
                }
            }

            impl<S, I, Q> teatro::$handle<ArmEncoded, Cx<S, Api<I, Q>>> for Reminders<I, Q>
            where
                S: Route<ClockApi<$kind>>
                    + Route<Api<I, Q>>
                    + Route<I, Implements: EncodeMail<CodecOf<S>> + DecodeMail<CodecOf<S>>>,
                I: GrainInterface<Key: Hash>,
                Q: Clone + 'static,
                Implemented<I, S>: From<Q>,
                Waking<S, Api<I, Q>>: crate::clock::Wake<$kind>,
                $($reminders)*
            {
                async fn handle(
                    &mut self,
                    armed: ArmEncoded,
                    cx: &mut Cx<S, Api<I, Q>>,
                ) -> Result<Result<(), NotArmed>, NoReply> {
                    let ArmEncoded { name, schedule, ttl, pacing, firings, message, payload } = armed;
                    let request = Request::Encoded(Fingerprint::from(message), payload);
                    if request.of::<S, I>(cx.silo()).is_none() {
                        cx.persist(Persistence::Skip);
                        return Ok(Err(NotArmed));
                    }
                    Ok(keep(self, cx, name, (schedule, ttl, pacing, firings), request).await)
                }
            }

            impl<S, I, Q> teatro::$handle<Disarm, Cx<S, Api<I, Q>>> for Reminders<I, Q>
            where
                S: Route<ClockApi<$kind>> + Route<Api<I, Q>> + Route<I>,
                I: GrainInterface<Key: Hash>,
                Q: Clone + 'static,
                Waking<S, Api<I, Q>>: crate::clock::Wake<$kind>,
                $($reminders)*
            {
                async fn handle(
                    &mut self,
                    Disarm { name }: Disarm,
                    cx: &mut Cx<S, Api<I, Q>>,
                ) -> Result<(), NoReply> {
                    let removed = self.table.remove(name).is_some();
                    let key = cx.id().key().clone();
                    let _kept_for_its_deadline = self.$flavor(cx.silo(), &key).await;
                    cx.persist(self.persistence(removed.into()));
                    Ok(())
                }
            }

            impl<S, I, Q> teatro::$handle<Due, Cx<S, Api<I, Q>>> for Reminders<I, Q>
            where
                S: Route<ClockApi<$kind>>
                    + Route<Api<I, Q>>
                    + Route<I, Implements: EncodeMail<CodecOf<S>> + DecodeMail<CodecOf<S>>>
                    + Route<SpawnApi<$task>>,
                I: GrainInterface<Key: Hash + Send>,
                Q: Clone + 'static,
                CodecOf<S>: Encode<I::Key> + Encode<Firing>,
                Implemented<I, S>: From<Q>,
                Waking<S, Api<I, Q>>: crate::clock::Wake<$kind>,
                $($reminders)*
            {
                async fn handle(&mut self, Due: Due, cx: &mut Cx<S, Api<I, Q>>) -> Result<(), NoReply> {
                    let silo = cx.silo();
                    let key = cx.id().key().clone();
                    let clock = silo.binding().now();
                    let Some(now) = table_now::<S, I, Q>(silo) else {
                        if self.table.entries.is_empty() {
                            cx.persist(Persistence::Skip);
                            return Ok(());
                        }
                        // Unanswered, so that the clock that sent it keeps it.
                        undated::<I>();
                        return Err(NoReply);
                    };
                    let outlives_silo = Route::<Api<I, Q>>::host(silo).store_outlives_silo();
                    let super::Fire { firings, given_up, skipped, change } =
                        self.fire(now, clock, outlives_silo, |request| {
                            let opened = request.of::<S, I>(silo);
                            if opened.is_none() {
                                undecodable::<I, Q>(&key, request);
                            }
                            opened
                        });
                    for reminder in given_up {
                        give_up::<S, I, Q>(silo, &key, reminder);
                    }
                    for name in skipped {
                        expired::<I>(&key, name);
                    }
                    for sending in firings {
                        let firing = sending.firing;
                        if !send::<S, I, Q>(silo, &key, sending).await {
                            self.unsent(firing, table_now::<S, I, Q>(silo).unwrap_or(now));
                        }
                    }
                    self.told = super::Told::Unknown;
                    let told = self.$flavor(silo, &key).await;
                    cx.persist(self.persistence(change));
                    if told.is_err() && !self.table.entries.is_empty() {
                        return Err(NoReply);
                    }
                    Ok(())
                }
            }

            impl<S, I, Q> teatro::$handle<Fired, Cx<S, Api<I, Q>>> for Reminders<I, Q>
            where
                S: Route<ClockApi<$kind>> + Route<Api<I, Q>> + Route<I>,
                I: GrainInterface<Key: Hash>,
                Q: Clone + 'static,
                Waking<S, Api<I, Q>>: crate::clock::Wake<$kind>,
                $($reminders)*
            {
                async fn handle(&mut self, fired: Fired, cx: &mut Cx<S, Api<I, Q>>) -> Result<(), NoReply> {
                    let change = self.fired(fired, table_now::<S, I, Q>(cx.silo()));
                    let key = cx.id().key().clone();
                    let _kept_for_its_deadline = self.$flavor(cx.silo(), &key).await;
                    cx.persist(self.persistence(change));
                    Ok(())
                }
            }
        }
    };
}

each_flavor!(flavor);

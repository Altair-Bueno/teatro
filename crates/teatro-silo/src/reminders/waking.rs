//! Telling the silo's clock when to wake a reminder grain, stamped out for
//! the local and the `Send` dispatch traits.

use alloc::boxed::Box;
use core::any::Any;
use core::hash::Hash;
use core::hash::Hasher;
use core::time::Duration;

use teatro::GrainId;
use teatro::GrainInterface;

use super::Due;
use super::NotArmed;
use super::Reminders;
use super::RemindersApi;
use super::Told;
use super::Waking;
use super::firing::table_now;
use crate::binding::Route;
use crate::clock::ClockApi;
use crate::delivery::Whereabouts;
use crate::host::Implemented;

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
        impl<S, J> crate::clock::Wake<$kind> for Waking<S, J>
        where
            S: Route<J> + Route<ClockApi<$kind>>,
            J: teatro::Receives<Due>
                + GrainInterface<
                    Key: Hash,
                    Placement: crate::cluster::Sends<S, J, Due> + crate::cluster::Awaits<S, J, Due>,
                >,
            $($wake)*
        {
            fn tell(&self) -> <$kind as crate::flavor::Flavor>::Boxed<crate::clock::Told> {
                let silo = self.silo;
                let key = self.key.clone();
                Box::pin(async move {
                    match crate::delivery::Delivery::<$kind>::await_host::<J, S>(silo, key.clone()).await {
                        Whereabouts::Somewhere => {}
                        Whereabouts::Doubtful => return crate::clock::Told::Missed,
                        Whereabouts::Nowhere => {
                            let kept = Route::<J>::host(silo).store_outlives_silo();
                            return crate::clock::Told::Nowhere { kept };
                        }
                    }
                    let grain = GrainId::<J>::new(key);
                    let answered = match crate::context::Client::new(silo).$request::<J, Due>(&grain, Due).await {
                        Ok(awaiting) => awaiting.reply().await.is_ok(),
                        Err(_) => false,
                    };
                    if answered {
                        crate::clock::Told::Answered
                    } else {
                        crate::clock::Told::Missed
                    }
                })
            }

            fn another(&self) -> Box<<$kind as crate::clock::ClockFlavor>::Wake> {
                Box::new(Self { silo: self.silo, key: self.key.clone() })
            }

            fn due(&self, retry: Duration) -> $task {
                let silo = self.silo;
                let key = self.key.clone();
                Box::pin(async move {
                    let grain = GrainId::<J>::new(key.clone());
                    let told = match crate::context::Client::new(silo).$request::<J, Due>(&grain, Due).await {
                        Ok(awaiting) => awaiting.reply().await,
                        Err(undelivered) => Err(undelivered.error()),
                    };
                    if told.is_ok() {
                        return;
                    }
                    let wake: Box<<$kind as crate::clock::ClockFlavor>::Wake> = Box::new(Self { silo, key });
                    crate::clock::$flavor::missed(silo, wake, retry).await;
                })
            }

            fn hash_into(&self, mut state: &mut dyn Hasher) {
                self.key.hash(&mut state);
            }

            fn same(&self, other: &dyn Any) -> bool {
                other.downcast_ref::<Self>().is_some_and(|other| other.key == self.key)
            }

            fn as_any(&self) -> &dyn Any {
                self
            }
        }

        impl<I: GrainInterface, Q: Clone> Reminders<I, Q> {
            /// Tell the silo's clock what it does not know yet of this
            /// grain's earliest deadline.
            pub(in crate::reminders) async fn $flavor<S>(&mut self, silo: &'static S, key: &I::Key) -> Result<(), NotArmed>
            where
                S: Route<crate::clock::ClockApi<$kind>> + Route<RemindersApi<I, Q>> + Route<I>,
                I::Key: Hash,
                Q: 'static,
                RemindersApi<I, Q>: GrainInterface<Key = I::Key>,
                Waking<S, RemindersApi<I, Q>>: crate::clock::Wake<$kind>,
                $($reminders)*
            {
                use crate::binding::Binding as _;

                let Some(wanted) = self.untold() else {
                    return Ok(());
                };
                // The silo's clock sleeps on the monotonic one. The table's
                // time is read first, so that the clock is never early.
                let at = match wanted {
                    Told::At(at) => {
                        let now = table_now::<S, I, Q>(silo).ok_or(NotArmed)?;
                        Some(silo.binding().now().saturating_add(at.since(now)))
                    }
                    Told::Nothing | Told::Unknown => None,
                };
                let wake: Box<<$kind as crate::clock::ClockFlavor>::Wake> =
                    Box::new(Waking::<S, RemindersApi<I, Q>> { silo, key: key.clone() });
                let clock = GrainId::<crate::clock::ClockApi<$kind>>::new(());
                let asked = crate::context::Client::new(silo)
                    .$request::<ClockApi<$kind>, _>(&clock, crate::clock::WakeAt::<$kind> { at, wake })
                    .await;
                let told = match asked {
                    Ok(awaiting) => awaiting.reply().await,
                    Err(undelivered) => Err(undelivered.error()),
                };
                match told {
                    Ok(Ok(())) => {
                        self.told = wanted;
                        Ok(())
                    }
                    Ok(Err(crate::clock::ClockFull)) | Err(_) => Err(NotArmed),
                }
            }
        }
    };
}

each_flavor!(flavor);

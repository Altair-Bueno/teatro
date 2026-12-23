use alloc::sync::Arc;
use core::fmt;
use core::future::Future;
use core::future::ready;
use core::pin::pin;
use core::time::Duration;

use async_nats::jetstream::AckKind;
use async_nats::jetstream::Message;
use async_nats::jetstream::consumer::pull;
use async_nats::jetstream::stream::Stream;
use futures_util::FutureExt as _;
use futures_util::StreamExt as _;
use futures_util::future::Either;
use futures_util::future::select;
use teatro::GrainInterface;
use teatro::runtime::Decode;
use teatro::runtime::Fingerprint;
use teatro_silo::Binding as _;
use teatro_silo::Capacity;
use teatro_silo::CodecOf;
use teatro_silo::Silo;
use teatro_silo::fatal;

use crate::config::ReminderConfig;
use crate::reminders::Known;
use crate::reminders::MESSAGE;
use crate::reminders::key_of;

/// The fired reminders of grains of interface `I`, from
/// [`reminders`](crate::reminders), which `JetStream` hands out among the
/// silos running them.
///
/// Each is delivered until its grain answers it: again after the settings'
/// pause when the grain fails or cannot be reached, and by another silo when
/// this one stops working on it. Grains may therefore see a firing twice.
/// Firings of one reminder that wait for delivery collapse into the latest.
pub struct Firings<I: GrainInterface, S: Silo, F> {
    stream: Stream,
    consumer: pull::Config,
    due: String,
    codec: Arc<CodecOf<S>>,
    known: Known<I, S, F>,
    in_flight: Capacity,
    ack_wait: Duration,
    retry_every: Duration,
    attempts: Capacity,
}

impl<I: GrainInterface, S: Silo, F> fmt::Debug for Firings<I, S, F> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Firings")
            .field("due", &self.due)
            .field("known", &self.known)
            .field("in_flight", &self.in_flight)
            .finish_non_exhaustive()
    }
}

impl<I: GrainInterface, S: Silo, F> Firings<I, S, F> {
    pub(crate) fn new(
        stream: Stream,
        consumer: pull::Config,
        due: String,
        codec: Arc<CodecOf<S>>,
        known: Known<I, S, F>,
        settings: &ReminderConfig,
    ) -> Self {
        Self {
            stream,
            consumer,
            due,
            codec,
            known,
            in_flight: settings.in_flight,
            ack_wait: settings.ack_wait,
            retry_every: settings.retry_every,
            attempts: settings.delivery_attempts,
        }
    }
}

impl<I, S, F> Firings<I, S, F>
where
    I: GrainInterface,
    S: Silo,
    F: Future<Output = bool>,
    CodecOf<S>: Decode<I::Key>,
{
    /// Deliver fired reminders to their grains through `silo`, which must
    /// have started, until `shutdown` resolves and those under way are
    /// settled. While NATS is away, it keeps trying to reach it again.
    ///
    /// Resolve `shutdown`, and await this, before
    /// [draining](teatro_silo::Running::drain) the silo: a draining silo
    /// starts no grains, so its deliveries fail and count as attempts.
    ///
    /// Firings are taken from `JetStream` one by one, so that none waits in
    /// this silo for room while the time to settle it runs out.
    ///
    /// The returned future moves between threads when the silo and its
    /// deliveries do, and otherwise stays on the thread of the silo.
    ///
    /// A panic while it runs, such as of the codec, ends the process, as one
    /// in a grain does.
    pub async fn run(self, silo: &'static S, shutdown: impl Future<Output = ()>) {
        fatal("the NATS firings", self.hand_out(silo, shutdown)).await;
    }

    /// The loop of [`run`](Self::run).
    async fn hand_out(self, silo: &'static S, shutdown: impl Future<Output = ()>) {
        let shutdown = shutdown.shared();
        loop {
            if let Ok(consumer) = self.stream.create_consumer(self.consumer.clone()).await {
                let firings = consumer.stream().max_messages_per_batch(1).messages().await;
                if let Ok(firings) = firings {
                    firings
                        .take_while(|firing| ready(firing.is_ok()))
                        .filter_map(|firing| ready(firing.ok()))
                        .take_until(shutdown.clone())
                        .for_each_concurrent(self.in_flight.limit(), |firing| {
                            self.settle(silo, firing)
                        })
                        .await;
                }
            }
            let pause = pin!(silo.binding().sleep(self.retry_every));
            if let Either::Left(_) = select(shutdown.clone(), pause).await {
                return;
            }
        }
    }

    /// Deliver `firing` once and tell `JetStream` how that went, asking for
    /// more time while it lasts.
    async fn settle(&self, silo: &'static S, firing: Message) {
        let delivered = match self.deliver(silo, &firing) {
            Some(delivery) => {
                let mut delivery = pin!(delivery);
                loop {
                    let waited = pin!(silo.binding().sleep(self.ack_wait / 2));
                    match select(&mut delivery, waited).await {
                        Either::Left((delivered, _)) => break delivered,
                        Either::Right(_) => {
                            let _unsent = firing.ack_with(AckKind::Progress).await;
                        }
                    }
                }
            }
            None => false,
        };
        let verdict = if delivered {
            AckKind::Ack
        } else if self.is_last_attempt(&firing) {
            AckKind::Term
        } else {
            AckKind::Nak(Some(self.retry_every))
        };
        let _redelivered_if_unsent = firing.ack_with(verdict).await;
    }

    fn deliver(&self, silo: &'static S, firing: &Message) -> Option<F> {
        let message = firing.headers.as_ref()?.get(MESSAGE)?.as_str();
        let message = Fingerprint::from(u64::from_str_radix(message, 16).ok()?);
        let deliver = self.known.deliver(message)?;
        let suffix = firing.subject.strip_prefix(&self.due)?.strip_prefix('.')?;
        let key: I::Key = self.codec.decode(&key_of(suffix)?).ok()?;
        Some(deliver(silo, key, firing.payload.to_vec().into()))
    }

    fn is_last_attempt(&self, firing: &Message) -> bool {
        self.attempts.limit().is_some_and(|most| {
            firing.info().is_ok_and(|info| {
                usize::try_from(info.delivered).is_ok_and(|delivered| delivered >= most)
            })
        })
    }
}

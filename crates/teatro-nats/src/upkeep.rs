use core::fmt;
use core::time::Duration;
use std::collections::HashMap;

use bytes::Bytes;
use teatro_silo::Binding as _;
use teatro_silo::Silo;
use teatro_silo::SiloHandle;
use teatro_silo::fatal;

use crate::ledger::Ledger;
use crate::ledger::SessionId;
use crate::ledger::signature;
use crate::presence::forget;
use crate::trace;

/// The background work of a
/// [`NatsDirectory`](crate::directory::NatsDirectory), which removes what
/// ended sessions left in the stream.
///
/// See [opening and running](crate::directory#opening-and-running).
pub struct Upkeep {
    ledger: Ledger,
    sweep_every: Duration,
}

impl fmt::Debug for Upkeep {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Upkeep")
            .field("sweep_every", &self.sweep_every)
            .finish_non_exhaustive()
    }
}

impl Upkeep {
    pub(crate) const fn new(ledger: Ledger, sweep_every: Duration) -> Self {
        Self {
            ledger,
            sweep_every,
        }
    }

    /// Take turns with the other silos of the cluster at removing what
    /// ended sessions left, waiting on `silo`'s clock. Runs until dropped, and
    /// keeps the silo until then, also once that has stopped. A panic in it
    /// ends the process.
    pub async fn run<S: Silo>(self, silo: SiloHandle<S>) {
        fatal("the NATS upkeep", self.sweep(&*silo)).await;
    }

    /// Whoever takes the turn first sweeps; the turn expires for the next.
    async fn sweep<S: Silo>(&self, silo: &S) {
        let turn = self.ledger.turn();
        loop {
            silo.binding().sleep(self.sweep_every).await;
            let found = match self.ledger.read(&turn).await {
                Ok(found) => found,
                Err(error) => {
                    trace::cluster("taking the turn to sweep ended sessions", error);
                    continue;
                }
            };
            if found.value.is_some() {
                continue;
            }
            let taken = self
                .ledger
                .write(&turn, found.sequence, Bytes::new(), Some(self.sweep_every))
                .await;
            if matches!(taken, Ok(Ok(_)))
                && let Err(error) = self.clean().await
            {
                trace::cluster("sweeping ended sessions", error);
            }
        }
    }

    /// Remove the claims, advertisements and names of ended sessions.
    async fn clean(&self) -> Result<(), async_nats::Error> {
        let mut sessions = HashMap::new();
        for (kind, skipped) in [("claim", 0), ("advert", 2), ("name", 0)] {
            for (subject, sequence, session) in self.signed_under(kind, skipped).await? {
                let ended = if let Some(ended) = sessions.get(&session) {
                    *ended
                } else {
                    let ended = self.ledger.ended(session).await?;
                    sessions.insert(session, ended);
                    ended
                };
                if ended {
                    let _written_meanwhile = self.ledger.erase(&subject, Some(sequence)).await?;
                }
            }
        }
        forget(&self.ledger).await
    }

    /// The records under `kind` and the sessions that signed them, after
    /// `skipped` bytes of their values.
    async fn signed_under(
        &self,
        kind: &str,
        skipped: usize,
    ) -> Result<Vec<(String, u64, SessionId)>, async_nats::Error> {
        let records = self.ledger.walk(kind).await?;
        Ok(records
            .into_iter()
            .filter_map(|(subject, record)| {
                let value = record.value?;
                let (session, _) = signature(value.get(skipped..)?)?;
                Some((subject, record.sequence, session))
            })
            .collect())
    }
}

#[cfg(test)]
mod tests {
    use core::pin::pin;
    use core::time::Duration;

    use async_nats::jetstream;
    use async_nats::jetstream::consumer::DeliverPolicy;
    use async_nats::jetstream::consumer::pull::OrderedConfig;
    use bytes::Bytes;
    use futures_util::StreamExt as _;
    use futures_util::future::Either;
    use futures_util::future::select;
    use rstest::rstest;
    use teatro_fixtures::Nats;
    use teatro_fixtures::nats;
    use teatro_postcard::Postcard;
    use teatro_silo::Boot;
    use teatro_silo::Cluster;
    use teatro_silo::Silo;
    use teatro_silo::SiloConfig;
    use teatro_tokio::Tokio;

    use super::Upkeep;
    use crate::directory::DirectoryConfig;
    use crate::golden::written;
    use crate::ledger::Ledger;
    use crate::link::Peer;
    use crate::timer::Timer;

    enum OverNats {}

    impl Cluster for OverNats {
        type Codec = Postcard;
        type Buffer = Bytes;
        type Peer = Peer;
    }

    /// A silo that only lends the sweep its clock.
    struct Bare {
        binding: Tokio,
        config: SiloConfig,
    }

    impl Silo for Bare {
        type Binding = Tokio;
        type Flavor = teatro_silo::binding::Shared;
        type Cluster = OverNats;

        fn binding(&self) -> &Tokio {
            &self.binding
        }

        fn config(&self) -> &SiloConfig {
            &self.config
        }
    }

    teatro_silo::routes!(Bare {});
    teatro_silo::tasks!(Bare {});

    /// Silos take turns at sweeping ended sessions: whoever finds no record
    /// here writes one and sweeps, and the next can once it expired. A
    /// version that writes it without a time to live the server knows leaves
    /// it for good, and no silo of either version sweeps again. One with
    /// another subject takes turns of its own, so both sweep, which is only
    /// more work, as a sweep erases what has not changed since it looked.
    #[rstest]
    #[tokio::test]
    async fn the_turn_to_sweep_keeps_its_record(#[future(awt)] nats: Option<Nats>) {
        let Some(server) = nats else { return };
        let jetstream = jetstream::new(server.connect().await);
        let timer = Timer::new(&Tokio::current().unwrap());
        let ledger = Ledger::open(jetstream.clone(), &DirectoryConfig::default(), timer)
            .await
            .unwrap();
        // Watching from before the first turn, this is handed the record as
        // it is stored, however soon it expires.
        let watch = OrderedConfig {
            filter_subject: ledger.turn(),
            deliver_policy: DeliverPolicy::All,
            ..Default::default()
        };
        let stream = jetstream.get_stream("teatro-directory").await.unwrap();
        let consumer = stream.create_consumer(watch).await.unwrap();
        let mut stored = consumer.messages().await.unwrap();
        let silo = Bare {
            binding: Tokio::current().unwrap(),
            config: SiloConfig::default(),
        };
        let running = Boot::new().start(silo).unwrap();
        let upkeep = Upkeep::new(ledger, Duration::from_millis(100));

        let turn = match select(pin!(upkeep.run(running.handle())), pin!(stored.next())).await {
            Either::Left(_) => panic!("the upkeep ended"),
            Either::Right((turn, _)) => turn.unwrap().unwrap(),
        };
        let headers = turn.headers.clone().unwrap_or_default();
        // Whether this is the first turn taken or a later one says nothing
        // about the format.
        let turn = written(&turn.subject, &headers, &turn.payload)
            .replace("Sequence: 0\n", "Sequence: <revision>\n");

        insta::assert_snapshot!(turn);
    }
}

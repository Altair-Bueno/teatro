use core::fmt;
use core::time::Duration;
use std::collections::HashMap;

use bytes::Bytes;
use teatro_silo::Binding as _;
use teatro_silo::Silo;
use teatro_silo::fatal;

use crate::ledger::Ledger;
use crate::ledger::SessionId;
use crate::ledger::signature;
use crate::presence::forget;
use crate::trace;

/// The background work of a [`NatsDirectory`](crate::NatsDirectory), for
/// one silo of the cluster or more to run once started: in turns with the
/// others, it removes from the stream what ended sessions left.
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
    /// ended sessions left, waiting on `silo`'s clock. Runs until dropped. A
    /// panic in it ends the process.
    pub async fn run<S: Silo>(self, silo: &'static S) {
        fatal("the NATS upkeep", self.sweep(silo)).await;
    }

    /// Whoever takes the turn first sweeps; the turn expires for the next.
    async fn sweep<S: Silo>(&self, silo: &'static S) {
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

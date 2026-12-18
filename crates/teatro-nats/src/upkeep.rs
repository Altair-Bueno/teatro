use core::fmt;
use core::future::Future;
use core::marker::PhantomData;
use core::pin::pin;
use core::time::Duration;
use std::collections::HashMap;

use bytes::Bytes;
use futures_util::future::Either;
use futures_util::future::join;
use futures_util::future::select;
use teatro::GrainId;
use teatro::NoReply;
use teatro::system::Advertise;
use teatro::system::DirectoryApi;
use teatro::system::Eligible;
use teatro::system::Lapsed;
use teatro::system::LinkApi;
use teatro_silo::ActivatorApi;
use teatro_silo::Binding;
use teatro_silo::CallsApi;
use teatro_silo::Client;
use teatro_silo::Cluster;
use teatro_silo::Envelope;
use teatro_silo::Fencer;
use teatro_silo::Mailbox;
use teatro_silo::PeerOf;
use teatro_silo::ReplyReceiver;
use teatro_silo::ReplySender;
use teatro_silo::Resolution;
use teatro_silo::Resolver;
use teatro_silo::Route;
use teatro_silo::SendChannels;
use teatro_silo::Silo;

use crate::directory::keepalive;
use crate::ledger::Ledger;
use crate::ledger::SessionId;
use crate::ledger::signature;
use crate::presence::forget;
use crate::trace;

/// The background work of a [`NatsDirectory`](crate::NatsDirectory). Every
/// silo must run it once started. It is what makes a silo cut off from NATS
/// let go of its grains in time; without it, a silo that advertises nothing
/// also loses its session, and what dead silos claimed stays in the stream.
pub struct Upkeep<P> {
    ledger: Ledger,
    keepalive_every: Duration,
    sweep_every: Duration,
    peer: PhantomData<fn() -> P>,
}

impl<P> fmt::Debug for Upkeep<P> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Upkeep")
            .field("keepalive_every", &self.keepalive_every)
            .field("sweep_every", &self.sweep_every)
            .finish_non_exhaustive()
    }
}

type Api<P> = DirectoryApi<Bytes, P>;

impl<P: 'static> Upkeep<P> {
    pub(crate) const fn new(
        ledger: Ledger,
        keepalive_every: Duration,
        sweep_every: Duration,
    ) -> Self {
        Self {
            ledger,
            keepalive_every,
            sweep_every,
            peer: PhantomData,
        }
    }

    /// Keep the session of `silo` alive, and in turns with the other silos
    /// of the cluster remove what ended sessions left. Runs until dropped.
    ///
    /// The silo fences through `fencer` when its session is found to have
    /// ended, and when it could not be renewed for `lease`, the lease of the
    /// silo's cluster settings.
    pub async fn run<S>(self, silo: &'static S, fencer: Fencer<S>, lease: Duration)
    where
        P: Clone + Eq + fmt::Debug + Send,
        S: Route<Api<P>> + Silo<Cluster: Cluster<Buffer = Bytes, Peer = P>> + Sync,
        <S::Binding as Binding>::Channels: SendChannels,
        <S::Binding as Binding>::Sleep: Send,
        Envelope<Api<P>, S>: Send,
        Envelope<ActivatorApi<Api<P>, S>, S>: Send,
        Mailbox<Api<P>, S>: Send,
        Mailbox<ActivatorApi<Api<P>, S>, S>: Send,
        Resolution<Api<P>, S>: Send,
        Resolver<Api<P>, S>: Send,
        ReplySender<S>: Send,
        ReplyReceiver<S>: Send,
        Mailbox<CallsApi<S>, S>: Send,
        Envelope<CallsApi<S>, S>: Send,
        Mailbox<LinkApi<Bytes, P>, S>: Send,
        Envelope<LinkApi<Bytes, P>, S>: Send,
    {
        let renew = || async {
            let asked = Client::new(silo).request(&GrainId::<Api<P>>::new(()), renewal::<P>(lease));
            match asked.await {
                Ok(awaiting) => awaiting.reply().await,
                Err(_undelivered) => Err(NoReply),
            }
        };
        join(self.keep(silo, &fencer, lease, renew), self.sweep(silo)).await;
    }

    /// [`run`](Self::run), for a silo keeping its grains on the current
    /// thread.
    pub async fn run_local<S>(self, silo: &'static S, fencer: Fencer<S>, lease: Duration)
    where
        P: Clone + Eq + fmt::Debug,
        S: Route<Api<P>> + Silo<Cluster: Cluster<Buffer = Bytes, Peer = P>>,
    {
        let renew = || async {
            let asked =
                Client::new(silo).request_local(&GrainId::<Api<P>>::new(()), renewal::<P>(lease));
            match asked.await {
                Ok(awaiting) => awaiting.reply().await,
                Err(_undelivered) => Err(NoReply),
            }
        };
        join(self.keep(silo, &fencer, lease, renew), self.sweep(silo)).await;
    }

    /// Renew the session, and fence once it has not been confirmed for
    /// `lease`, even while a renewal hangs: with NATS out of reach that takes
    /// until its timeout, when another silo may hold the grains already.
    async fn keep<S, F>(
        &self,
        silo: &'static S,
        fencer: &Fencer<S>,
        lease: Duration,
        renew: impl Fn() -> F,
    ) where
        S: Silo,
        F: Future<Output = Result<Result<(), Lapsed>, NoReply>>,
    {
        let mut confirmed = silo.binding().now();
        let mut fence_due = true;
        loop {
            let mut asking = pin!(async {
                silo.binding().sleep(self.keepalive_every).await;
                let asked = silo.binding().now();
                renew().await.map(|renewal| (asked, renewal))
            });
            let answer = if fence_due {
                let silence = silo.binding().now().saturating_sub(confirmed);
                let deadline = pin!(silo.binding().sleep(lease.saturating_sub(silence)));
                match select(&mut asking, deadline).await {
                    Either::Left((answer, _)) => answer,
                    Either::Right(_) => {
                        fencer.fence();
                        fence_due = false;
                        asking.await
                    }
                }
            } else {
                asking.await
            };
            if let Ok((asked, renewal)) = answer {
                if renewal == Err(Lapsed) {
                    fencer.fence();
                }
                confirmed = asked;
                fence_due = true;
            }
        }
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

fn renewal<P: 'static>(lease: Duration) -> Advertise<Bytes> {
    Advertise {
        interface: keepalive::<P>(),
        version: 0,
        eligible: Eligible::AnyKey,
        lease,
    }
}

/// Take the silo behind `client` out of the cluster: end its session in its
/// [`NatsDirectory`](crate::NatsDirectory) at once and for good. What it
/// still holds is free for other silos, and a [`Publisher`](crate::Publisher)
/// announces that it left. Without this, that takes until the session
/// expires.
///
/// Call it once [`Running::drain`](teatro_silo::Running::drain) returned,
/// when the silo holds no activation any more. From then on its directory
/// refuses claims and advertisements. Its [`Upkeep`] has nothing left to do,
/// and may be dropped.
///
/// # Errors
///
/// When NATS does not confirm in time. The session is not renewed any more
/// even then, so it ends by itself; calling this again is fine.
pub async fn leave<S>(client: Client<S>) -> Result<(), NoReply>
where
    S: Route<Api<PeerOf<S>>> + Silo<Cluster: Cluster<Buffer = Bytes>> + Sync,
    PeerOf<S>: Send,
    <S::Binding as Binding>::Channels: SendChannels,
    <S::Binding as Binding>::Sleep: Send,
    Envelope<Api<PeerOf<S>>, S>: Send,
    Envelope<ActivatorApi<Api<PeerOf<S>>, S>, S>: Send,
    Mailbox<Api<PeerOf<S>>, S>: Send,
    Mailbox<ActivatorApi<Api<PeerOf<S>>, S>, S>: Send,
    Resolution<Api<PeerOf<S>>, S>: Send,
    Resolver<Api<PeerOf<S>>, S>: Send,
    ReplySender<S>: Send,
    ReplyReceiver<S>: Send,
    Mailbox<CallsApi<S>, S>: Send,
    Envelope<CallsApi<S>, S>: Send,
    Mailbox<LinkApi<Bytes, PeerOf<S>>, S>: Send,
    Envelope<LinkApi<Bytes, PeerOf<S>>, S>: Send,
{
    let directory = GrainId::<Api<PeerOf<S>>>::new(());
    let asked = client.request(&directory, renewal::<PeerOf<S>>(Duration::ZERO));
    let awaiting = asked.await.map_err(|_undelivered| NoReply)?;
    awaiting.reply().await.map(|_ended| ())
}

/// [`leave`], for a silo keeping its grains on the current thread.
///
/// # Errors
///
/// As [`leave`].
pub async fn leave_local<S>(client: Client<S>) -> Result<(), NoReply>
where
    S: Route<Api<PeerOf<S>>> + Silo<Cluster: Cluster<Buffer = Bytes>>,
{
    let directory = GrainId::<Api<PeerOf<S>>>::new(());
    let asked = client.request_local(&directory, renewal::<PeerOf<S>>(Duration::ZERO));
    let awaiting = asked.await.map_err(|_undelivered| NoReply)?;
    awaiting.reply().await.map(|_ended| ())
}

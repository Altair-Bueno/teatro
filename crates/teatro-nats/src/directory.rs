use alloc::collections::BTreeSet;
use core::fmt;
use core::marker::PhantomData;
use core::time::Duration;
use std::time::Instant;

use async_nats::jetstream::Context as JetStream;
use bytes::Bytes;
use teatro::Grain;
use teatro::NoReply;
use teatro::Pinned;
use teatro::runtime::Access;
use teatro::runtime::Decode;
use teatro::runtime::Dispatch;
use teatro::runtime::Encode;
use teatro::runtime::Fingerprint;
use teatro::runtime::LocalDispatch;
use teatro::runtime::Respond;
use teatro::system::Advertise;
use teatro::system::Claim;
use teatro::system::Claimed;
use teatro::system::DirectoryApi;
use teatro::system::DirectoryRequest;
use teatro::system::Eligible;
use teatro::system::Lapsed;
use teatro::system::Locate;
use teatro::system::Release;
use teatro::system::Renew;
use teatro_silo::ClusterConfig;

use crate::config::DirectoryConfig;
use crate::ledger::DirectoryError;
use crate::ledger::Ledger;
use crate::ledger::Outdated;
use crate::ledger::SessionId;
use crate::ledger::signature;
use crate::ledger::signed;
use crate::presence::Publisher;
use crate::presence::enroll;
use crate::trace;
use crate::upkeep::Upkeep;
use crate::wire::encode;

/// The silo's current session, or its last one if it left.
#[derive(Debug)]
struct Session {
    id: SessionId,
    /// The last renewal confirmed.
    sequence: u64,
    /// When that renewal was sent.
    renewed: Instant,
    /// The advertisements made in this session.
    adverts: BTreeSet<String>,
    /// Whether the silo ended it to leave the cluster.
    left: bool,
}

/// A silo's view of a cluster directory kept in a `JetStream` stream: the
/// pinned grain behind [`DirectoryApi`].
///
/// The silo runs a *session*, a record that expires unless renewed, which
/// every [`Renew`] of the silo does. Each claim is a record naming the
/// session that holds the grain, and counts for as long as that session
/// lasts. All records are written only if they are still what the writer
/// believes, so of several silos claiming a grain one wins.
///
/// A session that expired cannot be renewed. Its silo starts another one
/// with the next renewal, which answers [`Lapsed`] so the silo fences
/// at once; until then claims fail. Claims of the old session are void, even
/// for the silo that made them. A session outlives the silo's own lease by a
/// margin, so a silo cut off from NATS fences its activations before another
/// silo may claim them.
///
/// A silo that finished draining ends its session, instead of letting it
/// expire, and its directory refuses claims and advertisements from then
/// on. A silo that runs a [`Publisher`] tells the cluster's grains which
/// silos join and leave.
///
/// # Guarantees
///
/// They rest on NATS keeping what it confirmed. By default its servers
/// confirm writes before flushing them to disk, so machines failing together
/// may lose claims, and a grain may run on two silos until its state
/// conflicts at the next save. A silo whose own session went back in time
/// notices, and fences. Keep three replicas on machines that do not fail
/// together, and set the servers' `sync_interval` to `always` where that is
/// not enough.
///
/// Sessions expire by the clocks of the NATS servers, also while those are
/// down: silos fence when NATS stays away for longer than their lease.
///
/// A silo checks that its own session still stands, after claiming, with the
/// server leading the stream. One that was just deposed may answer from the
/// past; the silo then fences when its next renewal fails.
///
/// Lookups may be answered by any server, so they can be a moment behind. A
/// message sent to the wrong silo for it is passed on by that silo. They
/// fail for an interface more silos advertise than NATS hands out records
/// at once, which is 1024 in version 2.14.
pub struct NatsDirectory<P, C> {
    ledger: Ledger,
    session: Session,
    me: Bytes,
    name: Option<String>,
    codec: C,
    entropy: fn() -> u64,
    ttl: Duration,
    coalesce: Duration,
    sweep_every: Duration,
    retry_every: Duration,
    recheck_every: Duration,
    attempts: u32,
    max_key_len: usize,
    peer: PhantomData<fn() -> P>,
}

impl<P, C> fmt::Debug for NatsDirectory<P, C> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("NatsDirectory")
            .field("session", &self.session)
            .field("ttl", &self.ttl)
            .finish_non_exhaustive()
    }
}

impl<P: 'static, C: 'static> Grain for NatsDirectory<P, C> {
    type Interface = DirectoryApi<Bytes, P>;
    type Error = NoReply;
}

impl<P: 'static, C: 'static> Pinned for NatsDirectory<P, C> {}

fn unconfirmed(error: async_nats::Error) -> NoReply {
    trace::cluster("answering a directory request", error);
    NoReply
}

async fn start(
    ledger: &Ledger,
    entropy: fn() -> u64,
    me: &Bytes,
    name: Option<&str>,
    ttl: Duration,
    attempts: u32,
) -> Result<Session, async_nats::Error> {
    let id = SessionId(entropy());
    let renewed = Instant::now();
    let sequence = ledger
        .write(&ledger.session(id), 0, me.clone(), Some(ttl))
        .await?
        .map_err(|Outdated| "the session exists already")?;
    if let Some(name) = name {
        take_name(ledger, name, id, attempts).await?;
    }
    enroll(ledger, id, me, attempts).await?;
    Ok(Session {
        id,
        sequence,
        renewed,
        adverts: BTreeSet::new(),
        left: false,
    })
}

/// Run `session` under `name`, ending the one that did before.
async fn take_name(
    ledger: &Ledger,
    name: &str,
    session: SessionId,
    attempts: u32,
) -> Result<(), async_nats::Error> {
    let subject = ledger.name(name);
    for _ in 0..attempts {
        let found = ledger.read(&subject).await?;
        let before = found.value.as_deref().and_then(signature);
        if let Some((before, _)) = before.filter(|(before, _)| *before != session) {
            ledger.end(before).await?;
        }
        let taken = ledger
            .write(&subject, found.sequence, signed(session, &[]), None)
            .await?;
        if taken.is_ok() {
            return Ok(());
        }
    }
    Err("other silos keep starting under the same name".into())
}

impl<P: 'static, C> NatsDirectory<P, C> {
    /// Open the directory kept in `jetstream` as silo `me`, creating its
    /// stream if missing, and start the silo's session. `entropy` draws the
    /// ids of sessions and spreads lookups among the silos advertising a
    /// grain.
    ///
    /// # Errors
    ///
    /// When `me` cannot be encoded, or `JetStream` cannot be reached, has no
    /// suitable stream or refuses to create it. A cluster that just created
    /// the stream, or lost the server leading it, fails for a moment: try
    /// again.
    pub async fn open(
        jetstream: JetStream,
        me: &P,
        codec: C,
        entropy: fn() -> u64,
        cluster: &ClusterConfig,
        settings: &DirectoryConfig,
    ) -> Result<Self, DirectoryError>
    where
        C: Encode<P>,
    {
        let me = encode(&codec, me, settings.initial_buffer_len, cluster.frame_limit)
            .ok_or(DirectoryError::Encode)?
            .into();
        let ledger = Ledger::open(jetstream, settings).await?;
        let ttl = cluster.lease + cluster.renew_every + settings.ttl_margin + settings.coalesce;
        let name = settings.name.clone();
        let attempts = settings.claim_attempts;
        let session = start(&ledger, entropy, &me, name.as_deref(), ttl, attempts)
            .await
            .map_err(DirectoryError::Session)?;
        Ok(Self {
            ledger,
            session,
            me,
            name,
            codec,
            entropy,
            ttl,
            coalesce: settings.coalesce,
            sweep_every: settings.sweep_every,
            retry_every: settings.retry_every,
            recheck_every: settings.recheck_every,
            attempts,
            max_key_len: settings.max_key_len,
            peer: PhantomData,
        })
    }

    /// The work this directory needs done besides answering its silo, for
    /// the silo to run once started.
    #[must_use]
    pub fn upkeep(&self) -> Upkeep {
        Upkeep::new(self.ledger.clone(), self.sweep_every)
    }

    /// The silo's turn at publishing silo presence on the
    /// [`Silos`](teatro::system::Silos) topic, shared with every other silo
    /// of the cluster running one.
    #[must_use]
    pub fn publisher(&self) -> Publisher<P, C>
    where
        C: Clone,
    {
        Publisher::new(
            self.ledger.clone(),
            self.me.clone(),
            self.codec.clone(),
            self.retry_every,
            self.recheck_every,
        )
    }

    fn suffix(&self, interface: Fingerprint, key: &Bytes) -> Result<String, NoReply> {
        if key.len() > self.max_key_len {
            return Err(NoReply);
        }
        Ok(format!("{:016x}.k{}", interface.get(), hex::encode(key)))
    }

    fn decode(&self, peer: &[u8]) -> Result<P, NoReply>
    where
        C: Decode<P>,
    {
        self.codec.decode(peer).map_err(|_undecodable| NoReply)
    }

    /// End the session for good, as a silo that finished draining does.
    async fn leave(&mut self) -> Result<Result<(), Lapsed>, async_nats::Error> {
        self.session.left = true;
        self.ledger.end(self.session.id).await?;
        Ok(Ok(()))
    }

    /// Renew the session, or start another one if it ended. Fails for a silo
    /// that left.
    async fn renew(&mut self) -> Result<Result<(), Lapsed>, async_nats::Error> {
        if self.session.left {
            return Err("the silo left the cluster".into());
        }
        if self.session.renewed.elapsed() < self.coalesce {
            return Ok(Ok(()));
        }
        let subject = self.ledger.session(self.session.id);
        for _ in 0..self.attempts {
            let sent = Instant::now();
            let renewed = self
                .ledger
                .write(
                    &subject,
                    self.session.sequence,
                    self.me.clone(),
                    Some(self.ttl),
                )
                .await?;
            if let Ok(sequence) = renewed {
                self.session.sequence = sequence;
                self.session.renewed = sent;
                return Ok(Ok(()));
            }
            let found = self.ledger.read(&subject).await?;
            if found.value.is_some() && found.sequence > self.session.sequence {
                self.session.sequence = found.sequence;
                continue;
            }
            self.ledger.end(self.session.id).await?;
            self.session = start(
                &self.ledger,
                self.entropy,
                &self.me,
                self.name.as_deref(),
                self.ttl,
                self.attempts,
            )
            .await?;
            return Ok(Err(Lapsed));
        }
        Err("the session keeps changing".into())
    }

    async fn advertise(
        &mut self,
        advert: Advertise<Bytes>,
    ) -> Result<Result<(), Lapsed>, async_nats::Error>
    where
        P: 'static,
    {
        let session = |id: SessionId| {
            let eligible = match &advert.eligible {
                Eligible::AnyKey => String::from("any"),
                Eligible::Key(key) => format!("k{}", hex::encode(key)),
            };
            let interface = advert.interface.get();
            format!("{interface:016x}.{:016x}.{eligible}", id.0)
        };
        if advert.lease.is_zero() {
            let subject = self.ledger.under("advert", &session(self.session.id));
            self.session.adverts.remove(&subject);
            self.ledger.erase(&subject, None).await?.ok();
            return Ok(Ok(()));
        }
        let renewal = self.renew().await?;
        let subject = self.ledger.under("advert", &session(self.session.id));
        if !self.session.adverts.contains(&subject) {
            let mut value = advert.version.to_be_bytes().to_vec();
            value.extend_from_slice(&signed(self.session.id, &self.me));
            let found = self.ledger.read(&subject).await?;
            self.ledger
                .write(&subject, found.sequence, value.into(), None)
                .await?
                .map_err(|Outdated| "the advertisement changed meanwhile")?;
            self.session.adverts.insert(subject);
        }
        Ok(renewal)
    }

    /// Confirm a claim just made: it only counts if the session did not end
    /// before, as another silo may have taken the grain over then.
    async fn confirm(&self) -> Result<Result<(), Claimed<P>>, NoReply> {
        let session = self.ledger.session(self.session.id);
        let found = self.ledger.read(&session).await.map_err(unconfirmed)?;
        if found.value.is_some() {
            Ok(Ok(()))
        } else {
            Err(NoReply)
        }
    }

    async fn claim(&self, claim: Claim<Bytes, P>) -> Result<Result<(), Claimed<P>>, NoReply>
    where
        C: Decode<P>,
    {
        let subject = self
            .ledger
            .under("claim", &self.suffix(claim.interface, &claim.key)?);
        let mine = signed(self.session.id, &self.me);
        let mut expected = 0;
        for _ in 0..self.attempts {
            let written = self
                .ledger
                .write(&subject, expected, mine.clone(), None)
                .await
                .map_err(unconfirmed)?;
            if written.is_ok() {
                return self.confirm().await;
            }
            let held = self.ledger.read(&subject).await.map_err(unconfirmed)?;
            expected = held.sequence;
            let Some(value) = held.value else {
                continue;
            };
            let (session, peer) = signature(&value).ok_or(NoReply)?;
            if session == self.session.id {
                return self.confirm().await;
            }
            if peer == self.me {
                self.ledger.end(session).await.map_err(unconfirmed)?;
            } else if !self.ledger.ended(session).await.map_err(unconfirmed)? {
                return self.decode(peer).map(|holder| Err(Claimed(holder)));
            }
        }
        Err(NoReply)
    }

    async fn release(&self, release: Release<Bytes>) -> Result<(), NoReply> {
        let subject = self
            .ledger
            .under("claim", &self.suffix(release.interface, &release.key)?);
        let held = self.ledger.read(&subject).await.map_err(unconfirmed)?;
        let mine = held
            .value
            .as_deref()
            .and_then(signature)
            .is_some_and(|(session, _)| session == self.session.id);
        if mine {
            let _taken_over = self
                .ledger
                .erase(&subject, Some(held.sequence))
                .await
                .map_err(unconfirmed)?;
        }
        Ok(())
    }

    async fn locate(&self, locate: Locate<Bytes, P>) -> Result<Option<P>, NoReply>
    where
        C: Decode<P>,
    {
        let grain = self.suffix(locate.interface, &locate.key)?;
        let claim = self.ledger.under("claim", &grain);
        let (interface, only) = grain.split_once('.').ok_or(NoReply)?;
        let adverts = |who: &str| self.ledger.under("advert", &format!("{interface}.*.{who}"));
        let found = self
            .ledger
            .glance(&[claim.clone(), adverts("any"), adverts(only)])
            .await
            .map_err(unconfirmed)?;
        let (held, offers): (Vec<_>, Vec<_>) =
            found.iter().partition(|(subject, _)| *subject == claim);
        let holder = held.first().and_then(|(_, value)| signature(value));
        let offers: Vec<(u16, SessionId, &[u8])> = offers
            .iter()
            .filter_map(|(_, value)| {
                let (version, value) = value.split_first_chunk::<2>()?;
                let (session, peer) = signature(value)?;
                Some((u16::from_be_bytes(*version), session, peer))
            })
            .collect();
        let sessions: BTreeSet<String> = offers
            .iter()
            .map(|&(_, session, _)| session)
            .chain(holder.map(|(session, _)| session))
            .map(|session| self.ledger.session(session))
            .collect();
        if sessions.is_empty() {
            return Ok(None);
        }
        let sessions: Vec<String> = sessions.into_iter().collect();
        let alive: BTreeSet<String> = self
            .ledger
            .glance(&sessions)
            .await
            .map_err(unconfirmed)?
            .into_iter()
            .map(|(session, _)| session)
            .collect();
        let lives = |session| alive.contains(&self.ledger.session(session));
        if let Some((_, peer)) = holder.filter(|&(session, _)| lives(session)) {
            return self.decode(peer).map(Some);
        }
        let eligible: Vec<(u16, &[u8])> = offers
            .iter()
            .filter(|&&(_, session, _)| lives(session))
            .map(|&(version, _, peer)| (version, peer))
            .collect();
        let current = eligible
            .iter()
            .filter(|&&(version, _)| version >= locate.version)
            .map(|&(_, peer)| peer)
            .collect::<Vec<_>>();
        let pool = if current.is_empty() {
            eligible.iter().map(|&(_, peer)| peer).collect()
        } else {
            current
        };
        let Some(count) = u64::try_from(pool.len()).ok().filter(|&count| count > 0) else {
            return Ok(None);
        };
        let pick = usize::try_from((self.entropy)() % count).unwrap_or(0);
        pool.get(pick).map(|peer| self.decode(peer)).transpose()
    }

    /// Answer a request that leaves the session alone.
    async fn look<R>(
        &self,
        request: DirectoryRequest<Bytes, P>,
        responder: &mut R,
    ) -> Result<Result<(), NoReply>, DirectoryRequest<Bytes, P>>
    where
        P: 'static,
        C: Decode<P>,
        R: Respond<Claim<Bytes, P>> + Respond<Release<Bytes>> + Respond<Locate<Bytes, P>>,
    {
        Ok(match request {
            DirectoryRequest::Renew(_) | DirectoryRequest::Advertise(_) => return Err(request),
            DirectoryRequest::Claim(claim) => self
                .claim(claim)
                .await
                .map(|outcome| Respond::<Claim<Bytes, P>>::respond(responder, outcome)),
            DirectoryRequest::Release(release) => self
                .release(release)
                .await
                .map(|()| Respond::<Release<Bytes>>::respond(responder, ())),
            DirectoryRequest::Locate(locate) => self
                .locate(locate)
                .await
                .map(|found| Respond::<Locate<Bytes, P>>::respond(responder, found)),
        })
    }
}

macro_rules! dispatch {
    ($dispatch:ident, [$($bounds:tt)*]) => {
        impl<P, C, X, R> $dispatch<X, R> for NatsDirectory<P, C>
        where
            P: 'static,
            C: Decode<P> + 'static,
            R: Respond<Renew>
                + Respond<Advertise<Bytes>>
                + Respond<Claim<Bytes, P>>
                + Respond<Release<Bytes>>
                + Respond<Locate<Bytes, P>>,
            $($bounds)*
        {
            fn access(request: &DirectoryRequest<Bytes, P>) -> Access {
                match request {
                    DirectoryRequest::Renew(_) | DirectoryRequest::Advertise(_) => Access::Write,
                    DirectoryRequest::Claim(_)
                    | DirectoryRequest::Release(_)
                    | DirectoryRequest::Locate(_) => Access::Read,
                }
            }

            async fn dispatch(
                &mut self,
                request: DirectoryRequest<Bytes, P>,
                _: &mut X,
                responder: &mut R,
            ) -> Result<(), NoReply> {
                match self.look(request, responder).await {
                    Ok(answered) => answered,
                    Err(DirectoryRequest::Renew(renew)) if self.session.left && !renew.lease.is_zero() => {
                        Err(NoReply)
                    }
                    Err(DirectoryRequest::Advertise(advert)) if self.session.left && !advert.lease.is_zero() => {
                        Err(NoReply)
                    }
                    Err(DirectoryRequest::Renew(renew)) => {
                        let renewal = if renew.lease.is_zero() {
                            self.leave().await
                        } else {
                            self.renew().await
                        };
                        Respond::<Renew>::respond(responder, renewal.map_err(unconfirmed)?);
                        Ok(())
                    }
                    Err(DirectoryRequest::Advertise(advert)) => {
                        let renewal = self.advertise(advert).await.map_err(unconfirmed)?;
                        Respond::<Advertise<Bytes>>::respond(responder, renewal);
                        Ok(())
                    }
                    Err(_) => Err(NoReply),
                }
            }

            async fn query(
                &self,
                request: DirectoryRequest<Bytes, P>,
                _: &mut X,
                responder: &mut R,
            ) -> Result<Result<(), NoReply>, DirectoryRequest<Bytes, P>> {
                self.look(request, responder).await
            }
        }
    };
}

dispatch!(LocalDispatch, []);
dispatch!(Dispatch, [P: Send + Sync, C: Send + Sync, X: Send, R: Send,]);

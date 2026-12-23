use alloc::collections::BTreeSet;
use core::fmt;
use core::marker::PhantomData;
use core::time::Duration;

use async_nats::jetstream::Context as JetStream;
use bytes::Bytes;
use duplicate::duplicate;
use teatro::Grain;
use teatro::Handle;
use teatro::LocalHandle;
use teatro::LocalQuery;
use teatro::NoReply;
use teatro::Pinned;
use teatro::Query;
use teatro::runtime::Decode;
use teatro::runtime::Encode;
use teatro::runtime::Fingerprint;
use teatro::system::Advertise;
use teatro::system::Claim;
use teatro::system::Claimed;
use teatro::system::DirectoryApi;
use teatro::system::Eligible;
use teatro::system::Leave;
use teatro::system::Locate;
use teatro::system::Release;
use teatro::system::Renew;
use teatro::system::Superseded;
use teatro::system::Term;
use teatro_silo::Binding;
use teatro_silo::ClusterConfig;
use teatro_silo::Domain;
use teatro_silo::Draws;
use teatro_silo::Seed;
use teatro_silo::pace::Pace;
use teatro_silo::pick_advertiser;

use crate::config::DirectoryConfig;
use crate::ledger::DirectoryError;
use crate::ledger::Ledger;
use crate::ledger::Outdated;
use crate::ledger::SessionId;
use crate::ledger::claim_of;
use crate::ledger::claimed;
use crate::ledger::signature;
use crate::ledger::signed;
use crate::presence::Publisher;
use crate::presence::enroll;
use crate::timer::Timer;
use crate::trace;
use crate::upkeep::Upkeep;
use crate::wire::encode;

/// The silo's current session, or its last one if it left.
#[derive(Debug)]
enum Session {
    /// The silo runs it, and renews it.
    Running(Running),
    /// The silo ended it to leave the cluster, for good.
    Left { id: SessionId },
}

/// A session the silo runs.
#[derive(Debug)]
struct Running {
    id: SessionId,
    /// The last renewal confirmed.
    sequence: u64,
    /// When that renewal was sent.
    renewed: Duration,
    /// The advertisements made in this session.
    adverts: BTreeSet<String>,
}

/// What a renewal does on finding the session ended.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum OnLapse {
    /// Start another session, with the next [`Term`].
    Restart,
    /// Leave the session as it is, and get no reply.
    Refuse,
}

impl Session {
    const fn id(&self) -> SessionId {
        match self {
            Self::Running(running) => running.id,
            Self::Left { id } => *id,
        }
    }

    /// The session the silo runs; a silo that left gets no reply.
    const fn running(&self) -> Result<&Running, NoReply> {
        match self {
            Self::Running(running) => Ok(running),
            Self::Left { .. } => Err(NoReply),
        }
    }

    /// Like [`running`](Self::running), to change it.
    const fn running_mut(&mut self) -> Result<&mut Running, NoReply> {
        match self {
            Self::Running(running) => Ok(running),
            Self::Left { .. } => Err(NoReply),
        }
    }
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
/// with the next renewal, which answers another [`Term`] from then on, so the
/// silo fences at once; until then claims fail, and advertisements and
/// withdrawals get no reply, as only a renewal starts a session. Claims of the
/// old session are void, even for the silo that made them. A session outlives
/// the silo's own lease by a margin, so a silo cut off from NATS fences its
/// activations before another silo may claim them.
///
/// A silo that finished draining ends its session, instead of letting it
/// expire, and its directory refuses claims and advertisements from then
/// on. A silo that runs a [`Publisher`] tells the cluster's grains which
/// silos join and leave.
///
/// Every nats-server that keeps the directory must be 2.14 or later, as
/// [`open`](Self::open) says.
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
#[derive(teatro::LocalDispatch, teatro::Dispatch)]
pub struct NatsDirectory<P, C> {
    ledger: Ledger,
    session: Session,
    /// Goes up with each session given up for another.
    term: Term,
    me: Bytes,
    name: Option<String>,
    codec: C,
    seed: Seed,
    sessions: Draws,
    ttl: Duration,
    coalesce: Duration,
    sweep_every: Duration,
    retry_every: Duration,
    retry_max: Duration,
    retry_jitter: bool,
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

/// `time` in nanoseconds, for a mix of the seed.
fn nanos(time: Duration) -> u64 {
    u64::try_from(time.as_nanos()).unwrap_or(u64::MAX)
}

fn unconfirmed(error: async_nats::Error) -> NoReply {
    trace::cluster("answering a directory request", error);
    NoReply
}

async fn start(
    ledger: &Ledger,
    sessions: &mut Draws,
    me: &Bytes,
    name: Option<&str>,
    ttl: Duration,
    attempts: u32,
) -> Result<Running, async_nats::Error> {
    let id = SessionId(sessions.draw());
    let renewed = ledger.now();
    let sequence = ledger
        .write(&ledger.session(id), 0, me.clone(), Some(ttl))
        .await?
        .map_err(|Outdated| "the session exists already")?;
    if let Some(name) = name {
        take_name(ledger, name, id, attempts).await?;
    }
    enroll(ledger, id, me, attempts).await?;
    Ok(Running {
        id,
        sequence,
        renewed,
        adverts: BTreeSet::new(),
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
    /// stream if missing, and start the silo's session. The directory waits on
    /// the clock of `binding`, the one its silo runs on. The silo's `seed`
    /// draws the ids of its sessions, one after the other, and spreads
    /// lookups among the silos advertising a grain: two silos from one seed
    /// draw the same sessions, and the second fails to start.
    ///
    /// Every nats-server that keeps the stream must be 2.14 or later. Older
    /// ones may lose what they confirmed: some 2.11 releases erase a claim
    /// made as the mark of a released one expires, so that two silos hold
    /// the grain, and replicas may expire marks each on its own and then
    /// refuse later writes. Only the server the client is connected to is
    /// checked, as it does not tell the version of the others.
    ///
    /// # Errors
    ///
    /// When `me` cannot be encoded, when the client's server is older than
    /// 2.14, or when `JetStream` cannot be reached, has no suitable stream or
    /// refuses to create it. A cluster that just created
    /// the stream, or lost the server leading it, fails for a moment: try
    /// again.
    pub async fn open<B>(
        jetstream: JetStream,
        me: &P,
        binding: &B,
        codec: C,
        seed: Seed,
        cluster: &ClusterConfig,
        settings: &DirectoryConfig,
    ) -> Result<Self, DirectoryError>
    where
        C: Encode<P>,
        B: Binding + Clone + Send + Sync,
        B::Sleep: Send + 'static,
    {
        let me = encode(&codec, me, settings.initial_buffer_len, cluster.frame_limit)
            .ok_or(DirectoryError::Encode)?
            .into();
        let ledger = Ledger::open(jetstream, settings, Timer::new(binding)).await?;
        let ttl = cluster.lease + cluster.renew_every + settings.ttl_margin + settings.coalesce;
        let name = cluster.name.clone();
        let attempts = settings.claim_attempts;
        let mut sessions = seed.draws(Domain::Session);
        let session = start(&ledger, &mut sessions, &me, name.as_deref(), ttl, attempts)
            .await
            .map_err(DirectoryError::Session)?;
        Ok(Self {
            ledger,
            session: Session::Running(session),
            term: Term::OPENING,
            me,
            name,
            codec,
            seed,
            sessions,
            ttl,
            coalesce: settings.coalesce,
            sweep_every: settings.sweep_every,
            retry_every: settings.retry_every,
            retry_max: settings.retry_max,
            retry_jitter: settings.retry_jitter,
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
            Pace::new(
                self.retry_every,
                self.retry_max,
                self.retry_jitter,
                self.seed.mix(Domain::Pace, &[nanos(self.ledger.now())]),
            ),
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
    async fn leave(&mut self) -> Result<(), async_nats::Error> {
        let id = self.session.id();
        self.session = Session::Left { id };
        self.ledger.end(id).await
    }

    /// Renew the session. If it ended, start another one when `lapsed` says
    /// to, or else get no reply. A silo that left gets no reply.
    async fn renew(&mut self, lapsed: OnLapse) -> Result<Term, NoReply> {
        let now = self.ledger.now();
        let session = self.session.running_mut()?;
        if now.saturating_sub(session.renewed) < self.coalesce {
            return Ok(self.term);
        }
        let subject = self.ledger.session(session.id);
        for _ in 0..self.attempts {
            let sent = self.ledger.now();
            let renewed = self
                .ledger
                .write(&subject, session.sequence, self.me.clone(), Some(self.ttl))
                .await
                .map_err(unconfirmed)?;
            if let Ok(sequence) = renewed {
                session.sequence = sequence;
                session.renewed = sent;
                return Ok(self.term);
            }
            let found = self.ledger.read(&subject).await.map_err(unconfirmed)?;
            if found.value.is_some() && found.sequence > session.sequence {
                session.sequence = found.sequence;
                continue;
            }
            if lapsed == OnLapse::Refuse {
                return Err(NoReply);
            }
            self.ledger.end(session.id).await.map_err(unconfirmed)?;
            let started = start(
                &self.ledger,
                &mut self.sessions,
                &self.me,
                self.name.as_deref(),
                self.ttl,
                self.attempts,
            )
            .await
            .map_err(unconfirmed)?;
            self.session = Session::Running(started);
            self.term = Term(self.term.0 + 1);
            return Ok(self.term);
        }
        Err(unconfirmed("the session keeps changing".into()))
    }

    /// Advertise, or withdraw with a zero lease. A silo that left gets no
    /// reply, to either, nor does one whose session expired, until a renewal
    /// starts another.
    async fn advertise(&mut self, advert: Advertise<Bytes>) -> Result<(), NoReply>
    where
        P: 'static,
    {
        let subject = |ledger: &Ledger, id: SessionId| {
            let eligible = match &advert.eligible {
                Eligible::AnyKey => String::from("any"),
                Eligible::Key(key) => format!("k{}", hex::encode(key)),
            };
            let interface = advert.interface.get();
            ledger.under(
                "advert",
                &format!("{interface:016x}.{:016x}.{eligible}", id.0),
            )
        };
        if advert.lease.is_zero() {
            let id = self.session.running()?.id;
            let stands = self
                .ledger
                .read(&self.ledger.session(id))
                .await
                .map_err(unconfirmed)?
                .value
                .is_some();
            if !stands {
                return Err(NoReply);
            }
            let session = self.session.running_mut()?;
            let subject = subject(&self.ledger, session.id);
            session.adverts.remove(&subject);
            self.ledger
                .erase(&subject, None)
                .await
                .map_err(unconfirmed)?
                .ok();
            return Ok(());
        }
        self.renew(OnLapse::Refuse).await?;
        let session = self.session.running_mut()?;
        let subject = subject(&self.ledger, session.id);
        if !session.adverts.contains(&subject) {
            let mut value = advert.version.to_be_bytes().to_vec();
            value.extend_from_slice(&signed(session.id, &self.me));
            let found = self.ledger.read(&subject).await.map_err(unconfirmed)?;
            self.ledger
                .write(&subject, found.sequence, value.into(), None)
                .await
                .map_err(unconfirmed)?
                .map_err(|Outdated| unconfirmed("the advertisement changed meanwhile".into()))?;
            session.adverts.insert(subject);
        }
        Ok(())
    }

    /// Confirm a claim just made: it only counts if the session did not end
    /// before, as another silo may have taken the grain over then.
    async fn confirm(&self, id: SessionId) -> Result<Result<(), Claimed<P>>, NoReply> {
        let session = self.ledger.session(id);
        let found = self.ledger.read(&session).await.map_err(unconfirmed)?;
        found.value.map(|_stands| Ok(())).ok_or(NoReply)
    }

    async fn claim(&self, claim: Claim<Bytes, P>) -> Result<Result<(), Claimed<P>>, NoReply>
    where
        C: Decode<P>,
    {
        let id = self.session.running()?.id;
        let subject = self
            .ledger
            .under("claim", &self.suffix(claim.interface, &claim.key)?);
        let mine = claimed(id, claim.number, &self.me);
        let mut expected = 0;
        for _ in 0..self.attempts {
            let written = self
                .ledger
                .write(&subject, expected, mine.clone(), None)
                .await
                .map_err(unconfirmed)?;
            if written.is_ok() {
                return self.confirm(id).await;
            }
            let held = self.ledger.read(&subject).await.map_err(unconfirmed)?;
            expected = held.sequence;
            let Some(value) = held.value else {
                continue;
            };
            let (session, number, peer) = claim_of(&value).ok_or(NoReply)?;
            if session == id {
                if number >= claim.number {
                    return self.confirm(id).await;
                }
                continue;
            }
            if peer == self.me {
                self.ledger.end(session).await.map_err(unconfirmed)?;
            } else if !self.ledger.ended(session).await.map_err(unconfirmed)? {
                return self.decode(peer).map(|holder| Err(Claimed(holder)));
            }
        }
        Err(NoReply)
    }

    /// Remove the claim of this session, unless its number is higher than the
    /// one released. The record may change while it is read, as a lower claim
    /// of this session may still land.
    async fn release(&self, release: Release<Bytes>) -> Result<(), NoReply> {
        let subject = self
            .ledger
            .under("claim", &self.suffix(release.interface, &release.key)?);
        for _ in 0..self.attempts {
            let held = self.ledger.read(&subject).await.map_err(unconfirmed)?;
            let covered =
                held.value
                    .as_deref()
                    .and_then(claim_of)
                    .is_some_and(|(session, number, _)| {
                        session == self.session.id() && number <= release.number
                    });
            if !covered {
                return Ok(());
            }
            let erased = self.ledger.erase(&subject, Some(held.sequence)).await;
            if erased.map_err(unconfirmed)?.is_ok() {
                return Ok(());
            }
        }
        Err(unconfirmed("the claim keeps changing".into()))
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
        let holder = held
            .first()
            .and_then(|(_, value)| claim_of(value))
            .map(|(session, _, peer)| (session, peer));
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
        let inputs = [locate.interface.get(), nanos(self.ledger.now())];
        let draw = self.seed.mix_bytes(Domain::Locate, &inputs, &locate.key);
        pick_advertiser(eligible, locate.version, draw)
            .map(|peer| self.decode(peer))
            .transpose()
    }
}

duplicate! {
    [
        handle_trait query_trait shared_bounds;
        [LocalHandle] [LocalQuery] [];
        [Handle] [Query] [P: Send + Sync, C: Send + Sync, X: Send,];
    ]
    impl<P, C, X> handle_trait<Renew, X> for NatsDirectory<P, C>
    where
        P: 'static,
        C: 'static,
        shared_bounds
    {
        async fn handle(&mut self, _: Renew, _: &mut X) -> Result<Result<Term, Superseded>, NoReply> {
            self.renew(OnLapse::Restart).await.map(Ok)
        }
    }

    impl<P, C, X> handle_trait<Leave, X> for NatsDirectory<P, C>
    where
        P: 'static,
        C: 'static,
        shared_bounds
    {
        async fn handle(&mut self, _: Leave, _: &mut X) -> Result<(), NoReply> {
            self.leave().await.map_err(unconfirmed)
        }
    }

    impl<P, C, X> handle_trait<Advertise<Bytes>, X> for NatsDirectory<P, C>
    where
        P: 'static,
        C: 'static,
        shared_bounds
    {
        async fn handle(
            &mut self,
            advert: Advertise<Bytes>,
            _: &mut X,
        ) -> Result<(), NoReply> {
            self.advertise(advert).await
        }
    }

    impl<P, C, X> query_trait<Claim<Bytes, P>, X> for NatsDirectory<P, C>
    where
        P: 'static,
        C: Decode<P> + 'static,
        shared_bounds
    {
        async fn query(
            &self,
            claim: Claim<Bytes, P>,
            _: &mut X,
        ) -> Result<Result<(), Claimed<P>>, NoReply> {
            self.claim(claim).await
        }
    }

    impl<P, C, X> query_trait<Release<Bytes>, X> for NatsDirectory<P, C>
    where
        P: 'static,
        C: 'static,
        shared_bounds
    {
        async fn query(&self, release: Release<Bytes>, _: &mut X) -> Result<(), NoReply> {
            self.release(release).await
        }
    }

    impl<P, C, X> query_trait<Locate<Bytes, P>, X> for NatsDirectory<P, C>
    where
        P: 'static,
        C: Decode<P> + 'static,
        shared_bounds
    {
        async fn query(&self, locate: Locate<Bytes, P>, _: &mut X) -> Result<Option<P>, NoReply> {
            self.locate(locate).await
        }
    }
}

//! The directory of a cluster, kept in a `JetStream` stream.
//!
//! A [`NatsDirectory`] tells which silo holds each grain. Each silo opens one:
//! [`join`](crate::join) does, together with links over NATS, and
//! [the parts](crate#the-parts) of the crate page show it alone, for links of
//! another kind.
//!
//! What any directory must do is told in [`teatro::system::directory`]. This
//! page says what NATS makes different.
//!
//! # Opening and running
//!
//! Open the directory before the silo starts, and take the handles that run
//! next to it: [`NatsDirectory::upkeep`], and [`NatsDirectory::publisher`] if
//! grains are to hear of silos.
//!
//! ```no_run
//! # use async_nats::jetstream::Context;
//! # use teatro_nats::directory::{DirectoryConfig, DirectoryError, NatsDirectory};
//! # use teatro_nats::link::Peer;
//! # use teatro_postcard::Postcard;
//! # use teatro_silo::ClusterConfig;
//! # use teatro_silo::seed::Seed;
//! # use teatro_tokio::Tokio;
//! async fn open(
//!     js: Context,
//!     me: &Peer,
//!     binding: &Tokio,
//!     seed: Seed,
//!     // This silo's own, such as the name of its pod: a silo starting under
//!     // the name of another one supersedes it.
//!     name: &str,
//! ) -> Result<NatsDirectory<Peer, Postcard>, DirectoryError> {
//!     let cluster = ClusterConfig::builder().name(name).build();
//!     let settings = DirectoryConfig::builder()
//!         .stream("shop-directory")
//!         .prefix("shop.directory")
//!         .replicas(3)
//!         .build();
//!     NatsDirectory::open(js, me, binding, Postcard, seed, &cluster, &settings).await
//! }
//! ```
//!
//! Start the silo soon after. Its session begins as the directory is opened,
//! its own lease only when it starts. If it starts more than
//! [`start_allowance`](DirectoryConfig::start_allowance) and
//! [`coalesce`](DirectoryConfig::coalesce) later, 16 seconds by default, calls
//! to grains it would have to claim fail until its first renewal is confirmed.
//! If by then the session is too old to be renewed, they fail until it is over.
//! A silo that dies before that renewal keeps others from its grains for the
//! allowance longer than one that dies later.
//!
//! ## A directory that does not open
//!
//! A cluster that just created the stream, or lost the server leading it,
//! fails for a moment: try again with another seed, since the session drawn
//! from this one may have been used up. A session that was begun is ended, if
//! NATS can be reached. Dropping the future of [`NatsDirectory::open`] instead
//! ends nothing, and the session it may have begun lasts until it expires. One
//! that took the silo's name and could not end its session keeps a former run
//! of the silo [`Superseded`] until that
//! session expires, unless the directory is opened again.
//!
//! ## Upkeep
//!
//! The [`Upkeep`] removes what ended sessions left in the stream. Spawn
//! [`Upkeep::run`] once the silo started. Silos take turns at it, so run it on
//! as many as you like, and on at least one.
//!
//! # Telling grains who joined
//!
//! A [`Publisher`] sends each silo that joins or leaves to the topic
//! [`Silos`](teatro::system::directory::Silos). Spawn
//! [`Publisher::publish`] next to the silo once it started, or
//! [`Publisher::publish_local`] when its grains stay on one thread. The silo
//! routes `TopicApi<Silos<Peer>>`, to a topic it hosts or one of another silo.
//!
//! ```no_run
//! # use bytes::Bytes;
//! # use teatro::system::directory::Silos;
//! # use teatro::system::spawn::SpawnApi;
//! # use teatro::system::topic::TopicApi;
//! # use teatro_nats::directory::Publisher;
//! # use teatro_nats::link::Peer;
//! # use teatro_postcard::Postcard;
//! # use teatro_silo::binding::SendTask;
//! # use teatro_silo::host::Host;
//! # use teatro_silo::silo::{Client, Silo, SiloConfig};
//! # use teatro_silo::{Cluster, Network};
//! # use teatro_tokio::Tokio;
//! # enum Lan {}
//! # impl Cluster for Lan {
//! #     type Codec = Postcard;
//! #     type Buffer = Bytes;
//! #     type Peer = Peer;
//! # }
//! # struct Node {
//! #     binding: Tokio,
//! #     config: SiloConfig,
//! #     spawner: Host<SpawnApi<SendTask>, Self>,
//! #     feed: Host<TopicApi<Silos<Peer>>, Self>,
//! #     network: Network<Self>,
//! # }
//! # impl Silo for Node {
//! #     type Binding = Tokio;
//! #     type Flavor = teatro_silo::binding::Shared;
//! #     type Cluster = Lan;
//! #     fn binding(&self) -> &Tokio {
//! #         &self.binding
//! #     }
//! #     fn config(&self) -> &SiloConfig {
//! #         &self.config
//! #     }
//! #     fn network(&self) -> Option<&Network<Self>> {
//! #         Some(&self.network)
//! #     }
//! # }
//! # teatro_silo::routes!(Node {
//! #     SpawnApi<SendTask> => spawner,
//! #     TopicApi<Silos<Peer>> => feed,
//! # });
//! # teatro_silo::tasks!(Node {});
//! fn announce(publisher: Publisher<Peer, Postcard>, silo: &'static Node) {
//!     tokio::spawn(publisher.publish(Client::new(silo)));
//! }
//! ```
//!
//! Every silo may run a publisher, but only one publishes at a time; the others
//! stand by and take over once its session ends. The directory remembers what
//! was announced of every silo, so the next publisher announces what changed
//! while none ran. It also announces the leaving of every silo whose joining a
//! subscriber may have heard of, whatever became of the silo that published the
//! joining. A silo that joined and left while none ran may be announced as both
//! or not at all.
//!
//! An event counts as published once the topic replied to it. Until then the
//! publisher tries again, first after
//! [`retry_every`](DirectoryConfig::retry_every) and then ever later, up to
//! [`retry_max`](DirectoryConfig::retry_max), holding back the events after it.
//! So an event may be published more than once:
//! [presence](teatro::system::directory#presence) says how a subscriber drops
//! repeats.
//!
//! A silo left when its session ended, not when it stopped answering: at once
//! if it finished [draining](teatro_silo::lifecycle::Running::drain) or
//! another one took its name, otherwise when the session expires. One whose
//! session lapsed while it kept running leaves and joins again.
//!
//! # Sessions
//!
//! A silo runs a *session*, a record that expires unless renewed, which every
//! renewal of the silo does. Each claim is a record naming the session that
//! holds the grain, and counts for as long as that session lasts. A record is
//! written only if it is still what the writer believes, so of several silos
//! claiming a grain one wins.
//!
//! A session lasts longer than the silo's own lease, by its renewal period,
//! [`coalesce`](DirectoryConfig::coalesce) and
//! [`ttl_margin`](DirectoryConfig::ttl_margin), so a silo cut off from NATS
//! stops its activations before another silo may claim them. By default it
//! lasts 56 seconds after its last renewal, and so do the claims of a silo that
//! died.
//!
//! What a renewal does depends on how long ago, by the silo's clock, the last
//! one was sent that NATS confirmed in time:
//!
//! - Within [`coalesce`](DirectoryConfig::coalesce) it writes nothing.
//! - Until the silo's lease, a renewal period and `coalesce` have passed, 41
//!   seconds by default, it renews the session.
//! - After that it gets no reply, for as long as `ttl_margin`. NATS may erase
//!   what it confirms just as the session expires, and turns that still run
//!   count on the session. So a silo that could not renew in time, even if NATS
//!   came back a little before, stays fenced until the first renewal after the
//!   margin.
//! - Then it ends the session, whatever NATS still holds of it, and starts
//!   another.
//!
//! A session that ended cannot be renewed. The next renewal starts another,
//! with another [term](teatro::system::directory#terms), so the silo fences.
//! Until the new one stands, claims fail, and advertisements and withdrawals
//! get no reply. A silo without a
//! [name](teatro_silo::ClusterConfig::name) is never
//! [superseded](teatro::system::directory#a-later-run-of-the-same-name).
//!
//! # What survives a failure
//!
//! The guarantees rest on NATS keeping what it confirmed. By default its
//! servers confirm writes before flushing them to disk, so machines failing
//! together may lose claims, and a grain may run on two silos until its state
//! conflicts at the next save. A silo whose own session went back in time
//! notices, and fences. Keep three replicas on machines that do not fail
//! together, and set the servers' `sync_interval` to `always` where that is not
//! enough.
//!
//! Sessions expire by the clocks of the NATS servers, also while those are
//! down: silos fence when NATS stays away for longer than their lease. The
//! margin must exceed how far apart the clocks of the servers are.
//!
//! A silo checks that its own session still stands, after claiming, with the
//! server leading the stream. One that was just deposed may answer from the
//! past; the silo then fences when its next renewal fails. Lookups may be
//! answered by any server, so they can be a moment behind. A message sent to
//! the wrong silo for it is passed on by that silo.
//!
//! Nothing can be written while the stream has no leader, though its servers
//! may be up. No further change is announced until it has one again. A silo
//! that finishes draining meanwhile tries to end its session for up to a
//! [`lease`](teatro_silo::ClusterConfig::lease), and only if no try succeeds is
//! it told to have left when the session expires. Silos that keep running
//! cannot renew their session either, and fence once their lease ends.
//!
//! # Servers and limits
//!
//! `JetStream` must be on, and every server that keeps the directory must be
//! nats-server 2.14 or later. Older ones may lose what they confirmed: some
//! 2.11 releases erase a claim made as the mark of a released one expires, so
//! that two silos hold the grain, and replicas may expire marks each on its own
//! and then refuse later writes. Only the server the client is connected to is
//! checked, as it does not tell the version of the others.
//!
//! Lookups fail for an interface that more silos advertise than NATS hands out
//! records at once, which is 1024 in version 2.14.
//!
//! A claim costs a write and then a check of the session with the leader of
//! the stream, and a renewal after `coalesce` costs a write.

use alloc::collections::BTreeMap;
use alloc::collections::BTreeSet;
use core::fmt;
use core::future::Future;
use core::marker::PhantomData;
use core::pin::pin;
use core::time::Duration;

use async_nats::jetstream::Context as JetStream;
use bytes::Bytes;
use duplicate::duplicate;
use futures_util::future::Either;
use futures_util::future::select;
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
use teatro::system::Hosting;
use teatro::system::Leave;
use teatro::system::Locate;
use teatro::system::Located;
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

pub use crate::config::DirectoryConfig;
use crate::headers::nanos;
pub use crate::ledger::DirectoryError;
use crate::ledger::Ledger;
use crate::ledger::Outdated;
use crate::ledger::SessionId;
use crate::ledger::advert_of;
use crate::ledger::advertised;
use crate::ledger::claim_of;
use crate::ledger::claimed;
use crate::ledger::signature;
use crate::ledger::signed;
pub use crate::presence::Publisher;
use crate::presence::enroll;
use crate::timer::Timer;
use crate::trace;
pub use crate::upkeep::Upkeep;
use crate::wire::encode;

/// What the silo has of a session: one at most, whatever became of those
/// before.
#[derive(Debug)]
enum Session {
    /// The silo runs it.
    Running(Running),
    /// The silo gave its last one up, or is only starting its first, and has
    /// no other yet. How old the last one was matters no more.
    Between(Past),
    /// The silo left the cluster, for good.
    Left(Past),
}

/// A session the silo runs.
#[derive(Debug)]
struct Running {
    id: SessionId,
    /// The last renewal confirmed.
    sequence: u64,
    /// When the last renewal that counts was sent.
    renewed: Duration,
    /// How much longer the session lasts, in the one the directory was opened
    /// with, until a [`Renew`] is answered: until then the silo may have
    /// started, and count its own lease from, any time since.
    opening: Option<Duration>,
    /// The advertisements made in this session, and what each says.
    adverts: BTreeMap<String, Bytes>,
}

/// What a silo without a session remembers of those it had.
#[derive(Debug, Clone, Copy)]
struct Past {
    /// The last session that could make claims.
    last: Option<SessionId>,
    /// The session still to be ended. There is one at most, as the silo
    /// starts none before it ended the one before.
    owed: Option<Owed>,
}

/// A session of which something may be left.
#[derive(Debug, Clone, Copy)]
enum Owed {
    /// The silo wrote it.
    Stored(SessionId),
    /// The silo tried to write it and does not know whether it did, nor
    /// whether another silo runs it.
    Unconfirmed(SessionId),
}

/// How far a session is, by the silo's clock, since the last renewal that
/// counts was sent.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Age {
    /// The last renewal does for another.
    Fresh,
    /// The session can be renewed.
    Standing,
    /// A renewal might arrive just as the session expires, and be erased by
    /// the server after it was confirmed. Turns that ran as the silo fenced may
    /// still count on the session, so it is not ended either.
    Late,
    /// Nothing counts on the session any more.
    Over,
}

/// The ages at which a session changes.
#[derive(Debug, Clone, Copy)]
struct Ages {
    coalesce: Duration,
    late: Duration,
    over: Duration,
}

/// Whether the session the silo runs is still its own.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Kept {
    Stands,
    Lost,
}

/// How a session comes to be started.
#[derive(Debug, Clone, Copy)]
enum Start {
    /// The directory is opened: the silo takes its name from whoever has it,
    /// and its session lasts this much longer.
    Opening(Duration),
    /// A renewal replaces the session given up: the silo takes its name only
    /// if its record is still the one with this sequence.
    Again { name: u64 },
}

impl Session {
    /// The session that made the silo's claims.
    const fn id(&self) -> Option<SessionId> {
        match self {
            Self::Running(running) => Some(running.id),
            Self::Between(past) | Self::Left(past) => past.last,
        }
    }

    /// The session the silo runs; a silo without one gets no reply.
    const fn running(&self) -> Result<&Running, NoReply> {
        match self {
            Self::Running(running) => Ok(running),
            Self::Between(_) | Self::Left(_) => Err(NoReply),
        }
    }

    /// Like [`running`](Self::running), to change it.
    const fn running_mut(&mut self) -> Result<&mut Running, NoReply> {
        match self {
            Self::Running(running) => Ok(running),
            Self::Between(_) | Self::Left(_) => Err(NoReply),
        }
    }

    /// What is left of it once the silo runs it no more.
    const fn past(&self) -> Past {
        match self {
            Self::Running(running) => Past {
                last: Some(running.id),
                owed: Some(Owed::Stored(running.id)),
            },
            Self::Between(past) | Self::Left(past) => *past,
        }
    }

    /// Remember which session is still to be ended, if the silo runs none.
    const fn owe(&mut self, session: Option<Owed>) {
        match self {
            Self::Running(_) => {}
            Self::Between(past) | Self::Left(past) => past.owed = session,
        }
    }
}

impl Ages {
    fn of(&self, session: &Running, now: Duration) -> Age {
        let age = now.saturating_sub(session.renewed);
        let longer = session.opening.unwrap_or_default();
        if age < self.coalesce {
            Age::Fresh
        } else if age < self.late + longer {
            Age::Standing
        } else if age < self.over + longer {
            Age::Late
        } else {
            Age::Over
        }
    }

    /// Whether the silo may claim grains. One that started so late after
    /// opening the directory that its own lease could outlast its session may
    /// not, until a renewal was answered.
    fn claims(&self, session: &Running, now: Duration) -> bool {
        let age = now.saturating_sub(session.renewed);
        session
            .opening
            .is_none_or(|longer| age < self.coalesce + longer)
    }
}

/// A silo's view of a cluster directory kept in a `JetStream` stream: the
/// pinned grain behind [`DirectoryApi`].
///
/// The silo runs a session, which its claims hang from. See
/// [sessions](crate::directory#sessions) for when claims are void, and
/// [what survives a failure](crate::directory#what-survives-a-failure) for
/// what a grain may see twice.
#[derive(teatro::LocalDispatch, teatro::Dispatch)]
pub struct NatsDirectory<P, C> {
    ledger: Ledger,
    session: Session,
    /// Goes up with each session given up for another.
    term: Term,
    me: Bytes,
    /// What the silo's session records say: its address, and a mark that
    /// tells this directory from one that another silo opened from the same
    /// seed, which often has the same address too.
    record: Bytes,
    name: Option<String>,
    codec: C,
    seed: Seed,
    sessions: Draws,
    ages: Ages,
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
            .field("ages", &self.ages)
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
    /// draws the ids of its sessions and spreads lookups among silos: two
    /// silos from one seed draw the same sessions, and the second fails to
    /// start.
    ///
    /// Start the silo soon after, see
    /// [opening and running](crate::directory#opening-and-running).
    ///
    /// # Errors
    ///
    /// When `me` cannot be encoded, when the client's server is older than
    /// 2.14, or when `JetStream` cannot be reached, has no suitable stream or
    /// refuses to create it. See [a directory that does not
    /// open](crate::directory#a-directory-that-does-not-open) for when to try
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
        let me: Bytes = encode(
            &codec,
            me,
            settings.initial_buffer_len,
            settings.max_peer_len,
        )
        .ok_or(DirectoryError::Encode)?
        .into();
        let mark = jetstream.client().new_inbox();
        let record = [&me[..], mark.as_bytes()].concat().into();
        let ledger = Ledger::open(jetstream, settings, Timer::new(binding)).await?;
        let late = cluster.lease + cluster.renew_every + settings.coalesce;
        let mut directory = Self {
            ledger,
            session: Session::Between(Past {
                last: None,
                owed: None,
            }),
            term: Term::OPENING,
            me,
            record,
            name: cluster.name.clone(),
            codec,
            seed,
            sessions: seed.draws(Domain::Session),
            ages: Ages {
                coalesce: settings.coalesce,
                late,
                over: late + settings.ttl_margin,
            },
            sweep_every: settings.sweep_every,
            retry_every: settings.retry_every,
            retry_max: settings.retry_max,
            retry_jitter: settings.retry_jitter,
            recheck_every: settings.recheck_every,
            attempts: settings.claim_attempts,
            max_key_len: settings.max_key_len,
            peer: PhantomData,
        };
        let begun = directory.begin(Start::Opening(settings.start_allowance));
        let error = match begun.await {
            Ok(Ok(())) => return Ok(directory),
            Ok(Err(Outdated)) => "another silo took the name".into(),
            Err(error) => error,
        };
        if let Err(error) = directory.settle().await {
            trace::cluster("ending a session that failed to start", error);
        }
        Err(DirectoryError::Session(error))
    }

    /// The work this directory needs done besides answering its silo, for
    /// the silo to run once started.
    #[must_use]
    pub fn upkeep(&self) -> Upkeep {
        Upkeep::new(self.ledger.clone(), self.sweep_every)
    }

    /// The silo's turn at publishing silo presence on the
    /// [`Silos`](teatro::system::directory::Silos) topic, shared with every other silo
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

    /// End the session for good, as a silo that finished draining does, or
    /// what an earlier attempt left of it.
    async fn leave(&mut self) -> Result<(), async_nats::Error> {
        self.session = Session::Left(self.session.past());
        self.settle().await
    }

    /// End the session that the silo owes the cluster to end, if any.
    ///
    /// Of one whose first write was not confirmed, whatever NATS holds then
    /// decides whose it is.
    async fn settle(&mut self) -> Result<(), async_nats::Error> {
        match self.session.past().owed {
            Some(Owed::Stored(id)) => self.ledger.end(id).await?,
            Some(Owed::Unconfirmed(id)) => {
                self.ledger.disown(id, &self.record, self.attempts).await?;
            }
            None => {}
        }
        self.session.owe(None);
        Ok(())
    }

    /// Start a session, which the silo runs from then on. If the silo's name
    /// went to somebody else meanwhile, or this fails, the silo owes to end
    /// what was begun.
    async fn begin(&mut self, start: Start) -> Result<Result<(), Outdated>, async_nats::Error> {
        let id = SessionId(self.sessions.draw());
        let opening = match start {
            Start::Opening(longer) => Some(longer),
            Start::Again { .. } => None,
        };
        let ttl = self.ages.over + opening.unwrap_or_default();
        let subject = self.ledger.session(id);
        self.session.owe(Some(Owed::Unconfirmed(id)));
        let renewed = self.ledger.now();
        let written = self
            .ledger
            .write(&subject, 0, self.record.clone(), Some(ttl));
        // It may be this very write that is there, sent again after being
        // stored, so the session stays owed: ending it spares another's.
        let Ok(sequence) = written.await? else {
            return Err("the session exists already".into());
        };
        self.session.owe(Some(Owed::Stored(id)));
        if let Some(name) = &self.name {
            match start {
                Start::Opening(_) => take_name(&self.ledger, name, id, self.attempts).await?,
                Start::Again { name: expected } => {
                    let subject = self.ledger.name(name);
                    let taken = self
                        .ledger
                        .write(&subject, expected, signed(id, &[]), None)
                        .await?;
                    if taken.is_err() {
                        return Ok(Err(Outdated));
                    }
                }
            }
        }
        enroll(&self.ledger, id, &self.me, self.attempts).await?;
        self.session = Session::Running(Running {
            id,
            sequence,
            renewed,
            opening,
            adverts: BTreeMap::new(),
        });
        Ok(Ok(()))
    }

    /// The sequence of the record of this silo's name, if the silo may take
    /// it: nobody runs under it. The sessions of this silo all ended by now.
    async fn vacancy(&self) -> Result<Option<u64>, async_nats::Error> {
        let Some(name) = &self.name else {
            return Ok(Some(0));
        };
        let found = self.ledger.read(&self.ledger.name(name)).await?;
        let holder = found.value.as_deref().and_then(signature);
        if let Some((holder, _)) = holder
            && !self.ledger.ended(holder).await?
        {
            return Ok(None);
        }
        Ok(Some(found.sequence))
    }

    /// Start another session in place of the one given up, unless a later run
    /// of the silo's name has one.
    async fn restart(&mut self) -> Result<Result<Term, Superseded>, async_nats::Error> {
        for _ in 0..self.attempts {
            self.settle().await?;
            let Some(name) = self.vacancy().await? else {
                return Ok(Err(Superseded));
            };
            if self.begin(Start::Again { name }).await?.is_ok() {
                return Ok(Ok(self.term));
            }
        }
        Err("other silos keep starting under the same name".into())
    }

    /// Run the session no more, as it ended. The next renewal starts another
    /// one, with the next [`Term`].
    fn give_up(&mut self) {
        self.session = Session::Between(self.session.past());
        self.term = Term(self.term.0 + 1);
    }

    /// Renew the session, or start another one if it ended. A silo that left
    /// gets no reply.
    async fn renew(&mut self) -> Result<Result<Term, Superseded>, NoReply> {
        match self.session {
            Session::Running(_) => {
                if self.keep().await? == Kept::Stands {
                    self.session.running_mut()?.opening = None;
                    return Ok(Ok(self.term));
                }
                self.give_up();
            }
            Session::Between(_) => {}
            Session::Left(_) => return Err(NoReply),
        }
        self.restart().await.map_err(unconfirmed)
    }

    /// Renew the session the silo runs if its [`Age`] asks for it, and tell
    /// whether it stands. No reply means that this is not known, or that the
    /// session can neither be renewed nor ended yet.
    async fn keep(&mut self) -> Result<Kept, NoReply> {
        let session = self.session.running_mut()?;
        let subject = self.ledger.session(session.id);
        for _ in 0..self.attempts {
            let sent = self.ledger.now();
            match self.ages.of(session, sent) {
                Age::Fresh => return Ok(Kept::Stands),
                Age::Standing => {}
                Age::Late => {
                    return Err(unconfirmed("the session is too old to be renewed".into()));
                }
                Age::Over => return Ok(Kept::Lost),
            }
            let ttl = self.ages.over + session.opening.unwrap_or_default();
            let renewed = self
                .ledger
                .write(&subject, session.sequence, self.record.clone(), Some(ttl))
                .await
                .map_err(unconfirmed)?;
            if let Ok(sequence) = renewed {
                if self.ages.of(session, self.ledger.now()) == Age::Over {
                    return Err(unconfirmed("the renewal was confirmed too late".into()));
                }
                session.sequence = sequence;
                session.renewed = sent;
                return Ok(Kept::Stands);
            }
            let found = self.ledger.read(&subject).await.map_err(unconfirmed)?;
            if found.value.is_none() || found.sequence <= session.sequence {
                return Ok(Kept::Lost);
            }
            session.sequence = found.sequence;
        }
        Err(unconfirmed("the session keeps changing".into()))
    }

    /// Advertise, or withdraw. A silo that left gets no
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
        if advert.hosting == Hosting::Withdrawn {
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
        if self.keep().await? == Kept::Lost {
            self.give_up();
            return Err(NoReply);
        }
        let session = self.session.running_mut()?;
        let subject = subject(&self.ledger, session.id);
        let drains = advert.hosting == Hosting::Draining;
        let value = advertised(advert.version, session.id, drains, advert.sharing, &self.me);
        if session.adverts.get(&subject) != Some(&value) {
            let found = self.ledger.read(&subject).await.map_err(unconfirmed)?;
            self.ledger
                .write(&subject, found.sequence, value.clone(), None)
                .await
                .map_err(unconfirmed)?
                .map_err(|Outdated| unconfirmed("the advertisement changed meanwhile".into()))?;
            session.adverts.insert(subject, value);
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

    /// What `request` answers, unless it takes longer than
    /// [`request_timeout`](DirectoryConfig::request_timeout) as a whole. A
    /// renewal waits for it to end, as for every request being served.
    async fn within<T>(
        &self,
        request: impl Future<Output = Result<T, NoReply>>,
    ) -> Result<T, NoReply> {
        let limit = self.ledger.sleep(self.ledger.timeout());
        match select(pin!(limit), pin!(request)).await {
            Either::Left(_) => Err(unconfirmed("the request took too long".into())),
            Either::Right((answer, _)) => answer,
        }
    }

    async fn claim(&self, claim: Claim<Bytes, P>) -> Result<Result<(), Claimed<P>>, NoReply>
    where
        C: Decode<P>,
    {
        let session = self.session.running()?;
        if !self.ages.claims(session, self.ledger.now()) {
            return Err(NoReply);
        }
        let id = session.id;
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
                        Some(session) == self.session.id() && number <= release.number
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

    async fn locate(&self, locate: Locate<Bytes, P>) -> Result<Located<P>, NoReply>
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
        let offers: Vec<_> = offers
            .iter()
            .filter_map(|(_, value)| advert_of(value))
            .collect();
        let sessions: BTreeSet<String> = offers
            .iter()
            .map(|&(_, session, ..)| session)
            .chain(holder.map(|(session, _)| session))
            .map(|session| self.ledger.session(session))
            .collect();
        if sessions.is_empty() {
            return Ok(Located::Nowhere);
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
            return self.decode(peer).map(Located::At);
        }
        let advertisers = offers
            .iter()
            .filter(|&&(_, session, ..)| lives(session))
            .map(|&(version, _, hosting, sharing, peer)| (version, hosting, sharing, peer));
        let inputs = [locate.interface.get(), nanos(self.ledger.now())];
        let draw = self.seed.mix_bytes(Domain::Locate, &inputs, &locate.key);
        match pick_advertiser(advertisers, locate.version, draw) {
            Located::At(peer) => self.decode(peer).map(Located::At),
            Located::Among(peers) => {
                let silos: Vec<P> = peers
                    .into_iter()
                    .filter_map(|peer| self.decode(peer).ok())
                    .collect();
                if silos.is_empty() {
                    Err(NoReply)
                } else {
                    Ok(Located::Among(silos))
                }
            }
            Located::Draining => Ok(Located::Draining),
            Located::Nowhere => Ok(Located::Nowhere),
        }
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
            self.renew().await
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
            self.within(self.claim(claim)).await
        }
    }

    impl<P, C, X> query_trait<Release<Bytes>, X> for NatsDirectory<P, C>
    where
        P: 'static,
        C: 'static,
        shared_bounds
    {
        async fn query(&self, release: Release<Bytes>, _: &mut X) -> Result<(), NoReply> {
            self.within(self.release(release)).await
        }
    }

    impl<P, C, X> query_trait<Locate<Bytes, P>, X> for NatsDirectory<P, C>
    where
        P: 'static,
        C: Decode<P> + 'static,
        shared_bounds
    {
        async fn query(&self, locate: Locate<Bytes, P>, _: &mut X) -> Result<Located<P>, NoReply> {
            self.within(self.locate(locate)).await
        }
    }
}

#[cfg(test)]
mod tests {
    use core::time::Duration;

    use async_nats::jetstream;
    use bytes::Bytes;
    use rstest::rstest;
    use teatro::runtime::Fingerprint;
    use teatro::system::Advertise;
    use teatro::system::Claim;
    use teatro::system::ClaimNumber;
    use teatro::system::Eligible;
    use teatro::system::Hosting;
    use teatro::system::Release;
    use teatro::system::Sharing;
    use teatro_fixtures::Nats;
    use teatro_fixtures::nats;
    use teatro_postcard::Postcard;
    use teatro_silo::ClusterConfig;
    use teatro_tokio::Tokio;

    use super::NatsDirectory;
    use crate::directory::DirectoryConfig;
    use crate::golden::records;

    type Directory = NatsDirectory<u8, Postcard>;

    /// The directory of the silo `1`, named `north`, with every time that
    /// reaches a header set.
    async fn directory(server: &Nats) -> Directory {
        let cluster = ClusterConfig {
            name: Some("north".to_owned()),
            lease: Duration::from_secs(30),
            renew_every: Duration::from_secs(10),
            ..ClusterConfig::default()
        };
        let settings = DirectoryConfig::builder()
            .coalesce(Duration::from_secs(1))
            .ttl_margin(Duration::from_secs(15))
            .start_allowance(Duration::from_secs(15))
            .marker_ttl(Duration::from_secs(60))
            .build();
        Directory::open(
            jetstream::new(server.connect().await),
            &1,
            &Tokio::current().unwrap(),
            Postcard,
            teatro_tokio::seed().unwrap(),
            &cluster,
            &settings,
        )
        .await
        .unwrap()
    }

    /// The records of `kind`, with the id of the session of `directory` read
    /// as `<session>`.
    async fn kept(server: &Nats, directory: &Directory, kind: &str) -> String {
        let session = format!("{:016x}", directory.session.id().unwrap().0);
        let mark = hex::encode(&directory.record[directory.me.len()..]);
        records(
            server.connect().await,
            "teatro-directory",
            &format!("teatro.directory.{kind}."),
            &[(session, "<session>"), (mark, "<inbox>")],
        )
        .await
    }

    /// A silo whose session another cannot find is taken to have ended, so a
    /// version that looks under another subject takes over the grains of
    /// running silos, and two silos hold one grain. One that does not read
    /// the mark of an ended session as an end leaves that session's grains
    /// taken.
    #[rstest]
    #[tokio::test]
    async fn sessions_keep_their_records(#[future(awt)] nats: Option<Nats>) {
        let Some(server) = nats else { return };
        let mut directory = directory(&server).await;
        let runs = kept(&server, &directory, "session").await;
        let session = format!("{:016x}", directory.session.id().unwrap().0);
        directory.leave().await.unwrap();
        let ended = records(
            server.connect().await,
            "teatro-directory",
            "teatro.directory.session.",
            &[(session, "<session>")],
        )
        .await;

        insta::assert_snapshot!(format!("running\n{runs}left\n{ended}"));
    }

    /// A silo that starts under a name ends the session it finds there. A
    /// version that keeps names otherwise does not end the earlier run,
    /// whose claims then stand until its session expires.
    #[rstest]
    #[tokio::test]
    async fn names_keep_their_records(#[future(awt)] nats: Option<Nats>) {
        let Some(server) = nats else { return };
        let directory = directory(&server).await;

        insta::assert_snapshot!(kept(&server, &directory, "name").await);
    }

    /// The publisher announces the silos it reads in these records. A silo
    /// whose record the publishing version cannot find or read is never
    /// announced, as joined or as left.
    #[rstest]
    #[tokio::test]
    async fn members_keep_their_records(#[future(awt)] nats: Option<Nats>) {
        let Some(server) = nats else { return };
        let directory = directory(&server).await;

        insta::assert_snapshot!(kept(&server, &directory, "member").await);
    }

    /// Claims keep one activation per grain. A silo of a version that names
    /// the subject otherwise does not see this claim, and one that reads
    /// another session out of the value finds no such session and takes
    /// the claim over: either way two silos hold the grain. A release it
    /// does not read as one leaves the grain taken.
    #[rstest]
    #[tokio::test]
    async fn claims_keep_their_records(#[future(awt)] nats: Option<Nats>) {
        let Some(server) = nats else { return };
        let directory = directory(&server).await;
        let interface = Fingerprint::from(0xab);
        let key = Bytes::from_static(b"\x01/");
        let claim = Claim::new(interface, key.clone(), ClaimNumber(7));
        assert_eq!(directory.claim(claim).await, Ok(Ok(())));
        let claimed = kept(&server, &directory, "claim").await;
        let release = Release {
            interface,
            key,
            number: ClaimNumber(7),
        };
        assert_eq!(directory.release(release).await, Ok(()));
        let released = kept(&server, &directory, "claim").await;

        insta::assert_snapshot!(format!("claimed\n{claimed}released\n{released}"));
    }

    /// Advertisements say which silos host an interface. A version that
    /// lays them out otherwise does not find these hosts, or reads a wrong
    /// version, session, state or address for them, until the advertising silo
    /// is replaced too.
    #[rstest]
    #[tokio::test]
    async fn advertisements_keep_their_records(#[future(awt)] nats: Option<Nats>) {
        let Some(server) = nats else { return };
        let mut directory = directory(&server).await;
        let advert = |eligible, hosting, sharing| Advertise {
            interface: Fingerprint::from(0xab),
            version: 0x0102,
            eligible,
            hosting,
            sharing,
        };
        let keyed = Eligible::Key(Bytes::from_static(b"\xff\x00"));
        for (eligible, sharing) in [
            (Eligible::AnyKey, Sharing::Each),
            (keyed.clone(), Sharing::One),
        ] {
            let advert = advert(eligible, Hosting::Open, sharing);
            assert_eq!(directory.advertise(advert).await, Ok(()));
        }
        let advertised = kept(&server, &directory, "advert").await;
        let drain = advert(Eligible::AnyKey, Hosting::Draining, Sharing::Each);
        assert_eq!(directory.advertise(drain).await, Ok(()));
        let draining = kept(&server, &directory, "advert").await;
        let withdraw = advert(keyed, Hosting::Withdrawn, Sharing::One);
        assert_eq!(directory.advertise(withdraw).await, Ok(()));
        let withdrawn = kept(&server, &directory, "advert").await;

        insta::assert_snapshot!(format!(
            "advertised\n{advertised}one draining\n{draining}the other withdrawn\n{withdrawn}"
        ));
    }
}

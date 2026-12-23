use alloc::boxed::Box;
use alloc::collections::VecDeque;
use alloc::format;
use alloc::string::String;
use alloc::vec;
use alloc::vec::Vec;
use core::fmt;
use core::future::Future;
use core::marker::PhantomData;
use core::time::Duration;

use duplicate::duplicate;
use etcd_client::Compare;
use etcd_client::CompareOp;
use etcd_client::ConnectOptions;
use etcd_client::Event;
use etcd_client::EventType;
use etcd_client::GetOptions;
use etcd_client::KeyValue;
use etcd_client::LeaseGrantOptions;
use etcd_client::PutOptions;
use etcd_client::ResponseHeader;
use etcd_client::Txn;
use etcd_client::TxnOp;
use etcd_client::TxnOpResponse;
use etcd_client::WatchOptions;
use etcd_client::WatchStream;
use futures_util::future::join;
use teatro::Anywhere;
use teatro::Grain;
use teatro::GrainId;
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
use teatro::system::ClaimNumber;
use teatro::system::Claimed;
use teatro::system::DirectoryApi;
use teatro::system::Eligible;
use teatro::system::Leave;
use teatro::system::LinkApi;
use teatro::system::Locate;
use teatro::system::Presence;
use teatro::system::Publish;
use teatro::system::Release;
use teatro::system::Renew;
use teatro::system::Silos;
use teatro::system::Superseded;
use teatro::system::Term;
use teatro::system::TopicApi;
use teatro_silo::ActivatorApi;
use teatro_silo::Awaits;
use teatro_silo::Binding;
use teatro_silo::BufferOf;
use teatro_silo::CallsApi;
use teatro_silo::Client as SiloClient;
use teatro_silo::ClusterConfig;
use teatro_silo::Domain;
use teatro_silo::Envelope;
use teatro_silo::Mail;
use teatro_silo::Mailbox;
use teatro_silo::PeerOf;
use teatro_silo::ReplyReceiver;
use teatro_silo::ReplySender;
use teatro_silo::Resolution;
use teatro_silo::Resolver;
use teatro_silo::Route;
use teatro_silo::Seed;
use teatro_silo::SendChannels;
use teatro_silo::Sends;
use teatro_silo::fatal;
use teatro_silo::pace::Pace;
use teatro_silo::pick_advertiser;
use tokio::sync::mpsc;

use crate::EtcdConfig;
use crate::members::Members;
use crate::members::Repeat;
use crate::timer::Timer;

/// Why the directory could not reach etcd or set up its lease there.
#[derive(Debug)]
pub enum Error {
    /// etcd refused the request, or connecting to it failed, or a step of
    /// it took longer than [`connect_timeout`](EtcdConfig::connect_timeout),
    /// or its connection broke or was given up, as
    /// [`keep_alive_interval`](EtcdConfig::keep_alive_interval) says. It may
    /// still have done what it was asked.
    Etcd(etcd_client::Error),
    /// etcd did not answer within
    /// [`request_timeout`](EtcdConfig::request_timeout). It may still have
    /// done what it was asked.
    Timeout,
    /// The codec could not encode this silo's address.
    Encode,
    /// Another silo with this silo's name, or with its address when it has
    /// no name, holds the silo's presence under a lease of its own, as one
    /// started from the same seed does.
    Held,
}

impl fmt::Display for Error {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Etcd(error) => write!(f, "etcd: {error}"),
            Self::Timeout => f.write_str("etcd did not answer in time"),
            Self::Encode => f.write_str("the silo address could not be encoded"),
            Self::Held => f.write_str("another silo holds this silo's presence"),
        }
    }
}

impl core::error::Error for Error {}

impl From<etcd_client::Error> for Error {
    fn from(error: etcd_client::Error) -> Self {
        Self::Etcd(error)
    }
}

fn eligibility(eligible: &Eligible<impl AsRef<[u8]>>) -> String {
    match eligible {
        Eligible::AnyKey => String::from("any"),
        Eligible::Key(key) => format!("key-{}", hex::encode(key.as_ref())),
    }
}

#[derive(Debug, Clone)]
struct Keys {
    base: String,
}

impl Keys {
    fn new(prefix: &str, cluster: &str) -> Self {
        Self {
            base: format!(
                "/{}/{}",
                prefix.trim_matches('/'),
                cluster.trim_matches('/')
            ),
        }
    }

    fn silos(&self) -> String {
        format!("{}/silos/", self.base)
    }

    fn leader(&self) -> String {
        format!("{}/presence/leader", self.base)
    }

    fn cursor(&self) -> String {
        format!("{}/presence/cursor", self.base)
    }

    fn adverts(&self, interface: Fingerprint) -> String {
        format!("{}/advertise/{:016x}/", self.base, interface.get())
    }

    fn claim(&self, interface: Fingerprint, key: &[u8]) -> String {
        format!(
            "{}/claims/{:016x}/{}",
            self.base,
            interface.get(),
            hex::encode(key)
        )
    }
}

fn ttl_seconds(ttl: Duration) -> i64 {
    let whole = ttl
        .as_secs()
        .saturating_add(u64::from(ttl.subsec_nanos() > 0));
    i64::try_from(whole.max(1)).unwrap_or(i64::MAX)
}

/// What names a run of a silo in its claims and as the leader: its lease id,
/// then its encoded address.
fn record(id: i64, me: &[u8]) -> Vec<u8> {
    let mut record = id.to_be_bytes().to_vec();
    record.extend_from_slice(me);
    record
}

fn split_record(record: &[u8]) -> Option<(i64, &[u8])> {
    let (id, peer) = record.split_first_chunk::<8>()?;
    Some((i64::from_be_bytes(*id), peer))
}

/// The value of a silo's presence key: its lease id, the number drawn for
/// writing the key, then the silo's encoded address.
fn presence(id: i64, number: u64, me: &[u8]) -> Vec<u8> {
    let mut presence = id.to_be_bytes().to_vec();
    presence.extend_from_slice(&number.to_be_bytes());
    presence.extend_from_slice(me);
    presence
}

fn split_presence(presence: &[u8]) -> Option<(i64, u64, &[u8])> {
    let (id, rest) = split_record(presence)?;
    let (number, peer) = rest.split_first_chunk::<8>()?;
    Some((id, u64::from_be_bytes(*number), peer))
}

/// A silo's presence key as one write created it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct Held {
    lease: i64,
    /// Drawn for that write, and never 0. etcd counts its revisions from the
    /// start again when it lost its data, so `created` alone may be that of
    /// an earlier key.
    number: u64,
    /// The revision that created the key. A write repeated by `take` that
    /// arrives after the key went creates another with the same number.
    created: i64,
}

impl Held {
    fn of(kv: &KeyValue) -> Option<Self> {
        let (lease, number, _) = split_presence(kv.value())?;
        Some(Self {
            lease,
            number,
            created: kv.create_revision(),
        })
    }
}

/// The value of a claim: the [`record`] of its silo's run, then its number.
/// Of one run, a higher claim has the greater value.
fn claimed(mut run: Vec<u8>, ClaimNumber(number): ClaimNumber) -> Vec<u8> {
    run.extend_from_slice(&number.to_be_bytes());
    run
}

/// The lease id and the encoded address of the run that made a [`claimed`]
/// value.
fn claimant(value: &[u8]) -> Option<(i64, &[u8])> {
    let (run, _number) = value.split_last_chunk::<8>()?;
    split_record(run)
}

/// Whether `run` claimed `key` with a value below `value`, which starts with
/// `run` too.
fn claimed_below(key: &str, run: Vec<u8>, value: Vec<u8>) -> [Compare; 2] {
    [
        Compare::value(key, CompareOp::Greater, run),
        Compare::value(key, CompareOp::Less, value),
    ]
}

/// Idle connections are not pinged: etcd allows them one PING in two hours.
pub(crate) fn connect_options(config: &EtcdConfig) -> ConnectOptions {
    let mut options = ConnectOptions::new()
        .with_connect_timeout(config.connect_timeout)
        .with_keep_alive(config.keep_alive_interval, config.keep_alive_timeout)
        .with_keep_alive_while_idle(false);
    if let Some(credentials) = &config.credentials {
        options = options
            .with_user(credentials.user(), credentials.password())
            .with_auto_token_refresh(true);
    }
    #[cfg(feature = "tls")]
    if let Some(tls) = &config.tls {
        use etcd_client::Certificate;
        use etcd_client::Identity;
        use etcd_client::TlsOptions;
        let mut client = TlsOptions::new().timeout(config.connect_timeout);
        if let Some(ca) = tls.ca() {
            client = client.ca_certificate(Certificate::from_pem(ca));
        }
        if let Some(identity) = tls.identity() {
            client = client.identity(Identity::from_pem(identity.certificate(), identity.key()));
        }
        if let Some(domain) = tls.domain() {
            client = client.domain_name(domain);
        }
        options = options.with_tls(client);
    }
    options
}

/// What etcd-client reports when keeping alive a lease etcd does not know.
const LEASE_NOT_FOUND: &str = "lease not found";

/// What etcd answers when revoking a lease it does not know.
const LEASE_GONE: &str = "requested lease not found";

/// `time` in nanoseconds, for a mix of the seed.
fn nanos(time: Duration) -> u64 {
    u64::try_from(time.as_nanos()).unwrap_or(u64::MAX)
}

/// What a try at taking the silo's presence found.
enum Taken {
    /// The presence key is under a lease granted to this connect.
    Mine(Held),
    /// The presence key is under a lease of another silo.
    Held,
    /// The presence key went away between the write and the read: try
    /// again.
    Gone,
}

/// The silo's etcd lease, which its claims, advertisements and presence
/// key hang from.
#[derive(Clone)]
struct Lease {
    members: Members,
    id: i64,
    ttl: i64,
    presence: String,
    me: Vec<u8>,
    timer: Timer,
}

impl Lease {
    /// One try at taking the silo's presence: grant a lease whose id etcd
    /// picks, add it to `granted`, and write the presence key under it
    /// unless the key exists. A key under a lease in `granted` is the
    /// silo's own, written by an earlier try of the same connect whose
    /// answer was lost.
    ///
    /// Both requests may be repeated. A lease granted twice leaves one that
    /// holds no key, and expires. The key is written only while there is
    /// none, and a repeat finds the one written before; with its lease gone,
    /// etcd refuses it.
    async fn take(&self, granted: &mut Vec<i64>, number: u64) -> Result<Taken, Error> {
        let fresh = self
            .members
            .ask(Repeat::Unanswered, |mut client| async move {
                client.lease_grant(self.ttl, None).await
            })
            .await?
            .id();
        granted.push(fresh);
        let held = self.appear(Repeat::Unanswered, fresh, number).await?;
        Ok(match held {
            Some(held) if granted.contains(&held.lease) => Taken::Mine(held),
            Some(_) => Taken::Held,
            None => Taken::Gone,
        })
    }

    /// Write the presence key under the lease `id`, with `number`, unless the
    /// key exists. Returns the key as it is then, if it can be read.
    async fn appear(&self, repeat: Repeat, id: i64, number: u64) -> Result<Option<Held>, Error> {
        let put = PutOptions::new().with_lease(id);
        let txn = Txn::new()
            .when([Compare::create_revision(
                self.presence.clone(),
                CompareOp::Equal,
                0,
            )])
            .and_then([TxnOp::put(
                self.presence.clone(),
                presence(id, number, &self.me),
                Some(put),
            )])
            .or_else([TxnOp::get(self.presence.clone(), None)]);
        let response = self.members.txn(repeat, txn).await?;
        if response.succeeded() {
            return Ok(Some(Held {
                lease: id,
                number,
                created: response.header().map_or(0, ResponseHeader::revision),
            }));
        }
        Ok(match response.op_responses().first() {
            Some(TxnOpResponse::Get(found)) => found.kvs().first().and_then(Held::of),
            _ => None,
        })
    }

    /// The presence key, if it exists and can be read, and etcd's revision.
    /// A member cut off from the others does not answer it.
    async fn held(&self) -> Result<(Option<Held>, i64), Error> {
        let found = self.members.get(self.presence.clone(), None).await?;
        let revision = found.header().map_or(0, ResponseHeader::revision);
        Ok((found.kvs().first().and_then(Held::of), revision))
    }

    /// Revoke every lease in `granted` but the one the silo keeps, as far
    /// as etcd answers: a lease left behind holds no key, and expires.
    /// Nobody is granted these ids again, so revoking may be repeated.
    async fn release(&self, granted: &[i64], kept: Option<i64>) {
        for id in granted.iter().filter(|id| Some(**id) != kept) {
            let _revoked_or_gone = self.revoke(Repeat::Unanswered, *id).await;
        }
    }

    /// Grant the lease again after it ended. A lease that another task
    /// granted first is taken as granted, and one that was not granted takes
    /// no presence key.
    ///
    /// It is not repeated once sent. The lease has the same id each time, so
    /// a grant that arrives after the lease ended again brings it back, and
    /// the silo could claim under it before a renewal told of the lapse.
    async fn grant(&self) {
        let options = LeaseGrantOptions::new().with_id(self.id);
        let _granted_or_held = self
            .members
            .ask(Repeat::Unsent, |mut client| {
                let options = options.clone();
                async move { client.lease_grant(self.ttl, Some(options)).await }
            })
            .await;
    }

    /// Write `key` under the lease, replacing what it holds. It is not
    /// repeated once sent: one that arrives late would undo what was
    /// written or deleted since.
    async fn put(&self, key: String, value: Vec<u8>) -> Result<(), Error> {
        let put = PutOptions::new().with_lease(self.id);
        self.members
            .ask(Repeat::Unsent, |mut client| {
                let (key, value, put) = (key.clone(), value.clone(), put.clone());
                async move { client.put(key, value, Some(put)).await }
            })
            .await?;
        Ok(())
    }

    /// Revoke the lease `id`, repeating it as `repeat` allows. A lease
    /// revoked twice may, between the two, be granted again to its silo,
    /// which the second then lapses once more.
    async fn revoke(&self, repeat: Repeat, id: i64) -> Result<(), Error> {
        self.members
            .ask(
                repeat,
                |mut client| async move { client.lease_revoke(id).await },
            )
            .await?;
        Ok(())
    }

    /// Revoke the lease `id`, repeating it when no answer came. One already
    /// gone counts as revoked, as it does when an earlier try revoked it.
    async fn end(&self, id: i64) -> Result<(), Error> {
        match self.revoke(Repeat::Unanswered, id).await {
            Err(Error::Etcd(etcd_client::Error::GRpcStatus(status)))
                if status.message().ends_with(LEASE_GONE) =>
            {
                Ok(())
            }
            revoked => revoked,
        }
    }

    /// Keep the lease alive once, and report whether it still existed. It
    /// may be repeated: one that arrives late makes the lease last longer
    /// than the silo counts on, and does not bring back one that ended.
    async fn alive(&self) -> Result<bool, Error> {
        let kept = self
            .members
            .ask(Repeat::Unanswered, |mut client| async move {
                client.lease_keep_alive(self.id).await
            })
            .await;
        match kept {
            Ok(_kept) => Ok(true),
            Err(Error::Etcd(etcd_client::Error::LeaseKeepAliveError(message)))
                if message == LEASE_NOT_FOUND =>
            {
                Ok(false)
            }
            Err(error) => Err(error),
        }
    }
}

/// Revokes a silo's etcd lease, from [`EtcdDirectory::revoker`].
#[derive(Clone)]
pub struct Revoker {
    lease: Lease,
}

impl fmt::Debug for Revoker {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Revoker")
            .field("lease", &self.lease.id)
            .finish_non_exhaustive()
    }
}

impl Revoker {
    /// Revoke the silo's lease, dropping its claims, advertisements and
    /// presence at once, as an operator would. A silo whose
    /// [`Running::drain`](teatro_silo::Running::drain) returned revoked it
    /// already, unless activations outlasted the drain's window; a silo still
    /// running is told at its next renewal, and fences. Its claims are free
    /// before that, so until then, and while the turns it runs last, another
    /// silo may run its grains beside it.
    ///
    /// After a drain that was
    /// [cut short](teatro_silo::Drained::cut_short), revoke only once the
    /// process stopped: a turn that still runs would lose its claim, and
    /// another silo could run its grain beside it.
    ///
    /// # Errors
    ///
    /// Fails if etcd cannot be reached.
    pub async fn revoke(&self) -> Result<(), Error> {
        // A silo still running is granted the same id again, which a
        // repeated request could revoke in turn.
        self.lease.revoke(Repeat::Unsent, self.lease.id).await
    }
}

/// Whether the silo is in the cluster, or left it for good.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Phase {
    Joined,
    Left,
}

/// A silo's view of a cluster directory kept in etcd: the pinned grain
/// behind [`DirectoryApi`].
///
/// The silo holds one etcd lease, granted on [`connect`](Self::connect)
/// and kept alive by every [`Renew`] of the silo, and revoked by its
/// [`Leave`], as the silo finished draining; the directory refuses the silo
/// from then on. Claims, advertisements and the
/// silo's presence key hang from it, so etcd drops them once the silo is
/// gone. A renewal is confirmed only after etcd kept the lease alive, and
/// the lease outlives the silo's own by a margin, so a silo cut off from
/// etcd fences its activations before another silo may claim them.
///
/// A lease that ended while etcd stayed reachable, revoked by an operator
/// or lost with etcd's data, is granted again by the next renewal. Until
/// then claims fail, as etcd refuses keys under a lease it does not know, and
/// advertisements and withdrawals get no reply: only a renewal starts the new
/// lease. The presence key went with the lease, and the renewal writes
/// another one with a number of its own, from which every renewal takes the
/// [`Term`] it answers, so the silo fences with the first answer that reaches
/// it. This holds too when a renewal was granted the lease but failed to write
/// the key: the next one finds the key missing.
///
/// An etcd restored from a backup is no lapse: the lease, the presence key and
/// with it the term come back as they were, and the silo does not notice that
/// claims made since the backup are gone.
///
/// While another silo holds the presence key under a lease of its own, as the
/// next run of a silo with the same name does, renewals answer [`Superseded`]
/// and end the lease of this one. So a former run that goes on fences with its
/// next renewal, and stays fenced for as long as the later one keeps its
/// lease. Once that ended, the former one may come back, as after any lapse.
///
/// Peers of type `P` are written with the codec `C`; keys of type `B`
/// are the cluster's encoded grain keys.
#[derive(teatro::LocalDispatch, teatro::Dispatch)]
#[dispatch(reads(Renew, Advertise<B>))]
pub struct EtcdDirectory<B, P, C> {
    phase: Phase,
    lease: Lease,
    /// The presence key as connecting wrote it.
    opening: Held,
    keys: Keys,
    codec: C,
    silo: String,
    retry_every: Duration,
    retry_max: Duration,
    retry_jitter: bool,
    seed: Seed,
    leaving: Vec<mpsc::UnboundedSender<()>>,
    types: PhantomData<fn() -> (B, P)>,
}

impl<B, P, C> fmt::Debug for EtcdDirectory<B, P, C> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("EtcdDirectory")
            .field("lease", &self.lease.id)
            .field("ttl", &self.lease.ttl)
            .field("base", &self.keys.base)
            .field("silo", &self.silo)
            .field("retry_every", &self.retry_every)
            .finish_non_exhaustive()
    }
}

impl<B: 'static, P: 'static, C> EtcdDirectory<B, P, C> {
    /// Connect to etcd as silo `me`, take a lease whose id etcd picks, and
    /// announce the silo's presence under it, unless another silo holds
    /// that presence. The directory waits on the clock of `binding`, the
    /// one its silo runs on. The silo's `seed` spreads lookups among the
    /// silos advertising a grain.
    ///
    /// The presence key is named after the silo's
    /// [`name`](teatro_silo::ClusterConfig::name), or its address when it
    /// has none. With a name that an earlier incarnation of the silo, at
    /// another address, still holds, that incarnation's lease is revoked
    /// first, dropping its claims and advertisements. A presence held under
    /// a lease of another silo with the same address, as one started from
    /// the same seed has, is never shared: connecting fails with
    /// [`Error::Held`].
    ///
    /// Connecting tries up to
    /// [`connect_attempts`](EtcdConfig::connect_attempts) times, each with
    /// a lease of its own, and remembers the leases it was granted: a try
    /// whose answer was lost after etcd wrote the presence key leaves the
    /// key under one of them, and the next try keeps that lease as the
    /// silo's own. Leases it does not keep are revoked as far as etcd
    /// answers. A caller that calls `connect` again after it failed is
    /// another connect, which knows none of those leases: until a presence
    /// key an earlier call wrote expires with its lease, the new call is
    /// refused with [`Error::Held`].
    ///
    /// # Errors
    ///
    /// Fails if `me` cannot be encoded within the cluster's frame limit, if
    /// etcd cannot be reached or refuses the lease on every try, or with
    /// [`Error::Held`] when another silo holds the presence. When reading or
    /// revoking the earlier presence failed, that error is returned in place
    /// of [`Error::Held`], even if another silo holds the name.
    pub async fn connect<T>(
        me: &P,
        binding: &T,
        codec: C,
        seed: Seed,
        cluster: &ClusterConfig,
        config: &EtcdConfig,
    ) -> Result<Self, Error>
    where
        C: Encode<P>,
        T: Binding + Clone + Send + Sync,
        T::Sleep: Send + 'static,
    {
        Self::connect_with(Vec::new(), me, binding, codec, seed, cluster, config).await
    }

    /// [`connect`](Self::connect), counting the leases in `granted` as
    /// granted to earlier tries of the same connect.
    async fn connect_with<T>(
        mut granted: Vec<i64>,
        me: &P,
        binding: &T,
        codec: C,
        seed: Seed,
        cluster: &ClusterConfig,
        config: &EtcdConfig,
    ) -> Result<Self, Error>
    where
        C: Encode<P>,
        T: Binding + Clone + Send + Sync,
        T::Sleep: Send + 'static,
    {
        let mut me_bytes = vec![0; cluster.frame_limit];
        let written = codec
            .encode(me, &mut me_bytes)
            .map_err(|_unencodable| Error::Encode)?;
        me_bytes.truncate(written);
        let timer = Timer::of(binding);
        let members = Box::pin(Members::connect(
            &config.endpoints,
            connect_options(config),
            config.request_timeout,
            timer.clone(),
        ))
        .await?;
        let keys = Keys::new(&config.prefix, &config.cluster);
        let silo = hex::encode(&me_bytes);
        let known_as = cluster
            .name
            .as_deref()
            .map_or_else(|| silo.clone(), |name| hex::encode(name.as_bytes()));
        let mut lease = Lease {
            members,
            id: 0,
            ttl: ttl_seconds(cluster.lease + cluster.renew_every + config.ttl_margin),
            presence: format!("{}{known_as}", keys.silos()),
            me: me_bytes,
            timer,
        };
        // A request of this that failed may leave nothing in the way, so the
        // silo goes on. Only a name it finds taken may be its doing.
        let superseded = Box::pin(lease.supersede()).await;
        let number = seed
            .mix(Domain::Session, &[nanos(lease.timer.now())])
            .max(1);
        let mut failed = Error::Timeout;
        let mut taken = None;
        for _ in 0..config.connect_attempts.max(1) {
            match Box::pin(lease.take(&mut granted, number)).await {
                Ok(Taken::Mine(held)) => {
                    taken = Some(held);
                    break;
                }
                Ok(Taken::Held) => {
                    failed = Error::Held;
                    break;
                }
                Ok(Taken::Gone) => {}
                Err(error) => failed = error,
            }
        }
        let kept = taken.map(|held| held.lease);
        Box::pin(lease.release(&granted, kept)).await;
        let opening = taken.ok_or(match (failed, superseded) {
            (Error::Held, Err(error)) => error,
            (failed, _) => failed,
        })?;
        lease.id = opening.lease;
        Ok(Self {
            lease,
            opening,
            keys,
            codec,
            silo,
            retry_every: config.retry_every,
            retry_max: config.retry_max,
            retry_jitter: config.retry_jitter,
            seed,
            leaving: Vec::new(),
            phase: Phase::Joined,
            types: PhantomData,
        })
    }

    fn pace(&self) -> Pace {
        Pace::new(
            self.retry_every,
            self.retry_max,
            self.retry_jitter,
            self.seed
                .mix(Domain::Pace, &[nanos(self.lease.timer.now())]),
        )
    }

    /// A handle that revokes the silo's lease, kept after the directory
    /// moved into its silo.
    #[must_use]
    pub fn revoker(&self) -> Revoker {
        Revoker {
            lease: self.lease.clone(),
        }
    }

    /// A watch of the silo's own lease, kept after the directory moved into
    /// its silo: run it with the silo's [`Fencer`](teatro_silo::Fencer) so
    /// the silo fences as soon as etcd drops the lease. It ends without
    /// fencing once the silo ended the lease itself, as it does when it
    /// finished draining.
    #[must_use]
    pub fn lease_watch(&mut self) -> LeaseWatch {
        let (leave, leaving) = mpsc::unbounded_channel();
        self.leaving.push(leave);
        LeaseWatch {
            lease: self.lease.clone(),
            pace: self.pace(),
            leaving,
        }
    }

    /// The silo's turn at publishing silo presence on the [`Silos`] topic,
    /// shared with every other silo of the cluster running one.
    #[must_use]
    pub fn publisher(&self) -> Publisher<P, C>
    where
        C: Clone,
    {
        Publisher {
            lease: self.lease.clone(),
            keys: self.keys.clone(),
            codec: self.codec.clone(),
            retry_every: self.retry_every,
            pace: self.pace(),
            role: Role::StandingBy { resync_below: None },
        }
    }

    /// Revoke the silo's lease, dropping its claims, advertisements and
    /// presence at once, as a silo that finished draining does.
    /// [`Revoker::revoke`] tells when that lets a grain run twice.
    ///
    /// # Errors
    ///
    /// Fails if etcd cannot be reached.
    pub async fn revoke(&self) -> Result<(), Error> {
        self.revoker().revoke().await
    }

    /// Watch silos join and leave the cluster: one [`Presence`] per silo
    /// whose lease was granted or dropped from now on.
    ///
    /// # Errors
    ///
    /// Fails if etcd cannot be reached.
    pub async fn presence(&self) -> Result<Presences<P, C>, Error>
    where
        C: Clone,
    {
        let prefix = self.keys.silos();
        let options = WatchOptions::new().with_prefix().with_prev_key();
        let stream = self.lease.members.watch(prefix.clone(), options).await?;
        Ok(Presences {
            stream,
            prefix,
            codec: self.codec.clone(),
            pending: VecDeque::new(),
            peer: PhantomData,
        })
    }

    /// Refuse a silo that left: it renews, advertises and claims nothing
    /// any more.
    fn joined(&self) -> Result<(), NoReply> {
        match self.phase {
            Phase::Joined => Ok(()),
            Phase::Left => Err(NoReply),
        }
    }

    fn decode(&self, bytes: &[u8]) -> Result<P, NoReply>
    where
        C: Decode<P>,
    {
        self.codec.decode(bytes).map_err(|_undecodable| NoReply)
    }

    /// Advertise, or withdraw with a zero lease. A silo whose lease ended
    /// gets no reply, to either, until a renewal grants it another.
    ///
    /// An advertisement etcd holds already is only looked up, which may be
    /// repeated: a silo renews all of them each time. The lookup reads the
    /// key, though its value is not used, because a member cut off from the
    /// others answers a transaction that only compares from what it holds,
    /// however old. With a read in it, etcd answers once most members agree.
    async fn advertise(&self, advert: Advertise<B>) -> Result<(), NoReply>
    where
        B: AsRef<[u8]>,
    {
        let key = format!(
            "{}{}/{}",
            self.keys.adverts(advert.interface),
            self.silo,
            eligibility(&advert.eligible)
        );
        if advert.lease.is_zero() {
            let txn = Txn::new()
                .when([Compare::lease(
                    self.lease.presence.clone(),
                    CompareOp::Equal,
                    self.lease.id,
                )])
                .and_then([TxnOp::delete(key, None)]);
            // Arriving late, it would delete a newer advertisement.
            let response = self
                .lease
                .members
                .txn(Repeat::Unsent, txn)
                .await
                .map_err(|_unreachable| NoReply)?;
            return if response.succeeded() {
                Ok(())
            } else {
                Err(NoReply)
            };
        }
        let mut value = advert.version.to_be_bytes().to_vec();
        value.extend_from_slice(&self.lease.me);
        let held = Txn::new()
            .when([
                Compare::value(key.clone(), CompareOp::Equal, value.clone()),
                Compare::lease(key.clone(), CompareOp::Equal, self.lease.id),
            ])
            .and_then([TxnOp::get(key.clone(), None)]);
        let found = self
            .lease
            .members
            .txn(Repeat::Unanswered, held)
            .await
            .map_err(|_unreachable| NoReply)?;
        if found.succeeded() {
            return Ok(());
        }
        self.lease
            .put(key, value)
            .await
            .map_err(|_unreachable_or_lapsed| NoReply)
    }

    /// Revoke the silo's lease for good, telling its lease watches it is
    /// leaving; a lease already gone counts as revoked. It may be repeated,
    /// as a silo that left is not granted its lease again.
    async fn leave(&self) -> Result<(), Error> {
        for leave in &self.leaving {
            let _watch_gone = leave.send(());
        }
        self.lease.end(self.lease.id).await
    }

    /// Keep the silo's lease alive, or grant it again if it ended, and name
    /// it by the presence key under it, writing that key if it is missing.
    ///
    /// The write is not repeated once sent, so that one number never creates
    /// two keys. One that arrives late finds the key there, or creates it,
    /// and either way the next renewal answers what it reads.
    ///
    /// With the key under another lease, or not readable as one of this
    /// silo's, it is that of a later run. The silo then gives up the lease it
    /// may still have, under which it could claim.
    async fn renew(&self) -> Result<Result<Term, Superseded>, Error> {
        let (alive, found) = join(self.lease.alive(), self.lease.held()).await;
        let (alive, (found, revision)) = (alive?, found?);
        let held = match found {
            Some(held) if alive || held.lease != self.lease.id => Some(held),
            Some(_) | None => {
                if !alive {
                    self.lease.grant().await;
                }
                let inputs = [
                    nanos(self.lease.timer.now()),
                    u64::try_from(revision).unwrap_or(0),
                ];
                let number = self.seed.mix(Domain::Session, &inputs).max(1);
                self.lease
                    .appear(Repeat::Unsent, self.lease.id, number)
                    .await?
            }
        };
        let Some(held) = held.filter(|held| held.lease == self.lease.id) else {
            if alive || found.is_none() {
                // Late, it ends a lease granted since, as any lapse does.
                let _revoked_or_gone = self.lease.revoke(Repeat::Unsent, self.lease.id).await;
            }
            return Ok(Err(Superseded));
        };
        Ok(Ok(if held == self.opening {
            Term::OPENING
        } else {
            Term(held.number)
        }))
    }

    async fn claim(&self, claim: Claim<B, P>) -> Result<Result<(), Claimed<P>>, NoReply>
    where
        B: AsRef<[u8]>,
        C: Decode<P>,
    {
        self.joined()?;
        let key = self.keys.claim(claim.interface, claim.key.as_ref());
        let run = record(self.lease.id, &self.lease.me);
        let mine = claimed(run.clone(), claim.number);
        let options = PutOptions::new().with_lease(self.lease.id);
        let put = TxnOp::put(key.clone(), mine.clone(), Some(options));
        let again = Txn::new()
            .when(claimed_below(&key, run, mine))
            .and_then([put.clone()])
            .or_else([TxnOp::get(key.clone(), None)]);
        let txn = Txn::new()
            .when([Compare::create_revision(key, CompareOp::Equal, 0)])
            .and_then([put])
            .or_else([TxnOp::txn(again)]);
        // A repeat would find the claim made before, but one that arrives
        // after the silo released it would claim the grain again, for no
        // activation.
        let response = self
            .lease
            .members
            .txn(Repeat::Unsent, txn)
            .await
            .map_err(|_unreachable_or_lapsed| NoReply)?;
        if response.succeeded() {
            return Ok(Ok(()));
        }
        let Some(TxnOpResponse::Txn(again)) = response.op_responses().into_iter().next() else {
            return Err(NoReply);
        };
        if again.succeeded() {
            return Ok(Ok(()));
        }
        let held = first_value(again.op_responses().first()).ok_or(NoReply)?;
        let (lease, holder) = claimant(&held).ok_or(NoReply)?;
        if lease == self.lease.id {
            return Ok(Ok(()));
        }
        self.decode(holder).map(|holder| Err(Claimed(holder)))
    }

    async fn release(&self, release: Release<B>) -> Result<(), NoReply>
    where
        B: AsRef<[u8]>,
    {
        let key = self.keys.claim(release.interface, release.key.as_ref());
        let run = record(self.lease.id, &self.lease.me);
        let mut above = claimed(run.clone(), release.number);
        above.push(0);
        let txn = Txn::new()
            .when(claimed_below(&key, run, above))
            .and_then([TxnOp::delete(key, None)]);
        // Arriving late, it leaves a newer claim of this silo alone, by its
        // number, so it could be repeated as well. It is not yet.
        self.lease
            .members
            .txn(Repeat::Unsent, txn)
            .await
            .map(drop)
            .map_err(|_unreachable| NoReply)
    }

    async fn locate(&self, locate: Locate<B, P>) -> Result<Option<P>, NoReply>
    where
        B: AsRef<[u8]>,
        C: Decode<P>,
    {
        let key = locate.key.as_ref();
        let adverts = self.keys.adverts(locate.interface);
        let txn = Txn::new().and_then([
            TxnOp::get(self.keys.claim(locate.interface, key), None),
            TxnOp::get(adverts.clone(), Some(GetOptions::new().with_prefix())),
        ]);
        let response = self
            .lease
            .members
            .txn(Repeat::Unanswered, txn)
            .await
            .map_err(|_unreachable| NoReply)?;
        let responses = response.op_responses();
        if let Some(held) = first_value(responses.first()) {
            let (_, holder) = claimant(&held).ok_or(NoReply)?;
            return self.decode(holder).map(Some);
        }
        let only = format!("key-{}", hex::encode(key));
        let eligible: Vec<(u16, &[u8])> = match responses.get(1) {
            Some(TxnOpResponse::Get(found)) => found
                .kvs()
                .iter()
                .filter_map(|kv| advertiser(kv, &adverts, &only))
                .collect(),
            _ => Vec::new(),
        };
        let inputs = [locate.interface.get(), nanos(self.lease.timer.now())];
        let draw = self.seed.mix_bytes(Domain::Locate, &inputs, key);
        pick_advertiser(eligible, locate.version, draw)
            .map(|peer| self.decode(peer))
            .transpose()
    }
}

impl Lease {
    /// Revoke the lease of an earlier incarnation known by the same name,
    /// so its claims and advertisements go with it.
    ///
    /// Revoking is repeated when no answer came, so that a member that hangs
    /// does not leave the lease, and this silo refused. That incarnation may
    /// still run and be granted the same id again, and a late copy then ends
    /// that lease too: another silo may claim a grain it claimed anew and
    /// still runs, until its next renewal or its
    /// [`LeaseWatch`](crate::LeaseWatch) tells it. A revoke sent once, or a
    /// supervisor that starts the silo again, opens the same window; here
    /// each copy may, at most one more than there are endpoints. It harms
    /// only an incarnation still running under a name another took. No other
    /// silo is granted that id, and the key is read only once, so no lease of
    /// a silo that took the name since is ended.
    async fn supersede(&self) -> Result<(), Error> {
        let found = self.members.get(self.presence.clone(), None).await?;
        let found = found.kvs().first();
        let Some((id, _, peer)) = found.and_then(|kv| split_presence(kv.value())) else {
            return Ok(());
        };
        if peer != self.me.as_slice() {
            self.end(id).await?;
        }
        Ok(())
    }
}

fn first_value(response: Option<&TxnOpResponse>) -> Option<Vec<u8>> {
    match response {
        Some(TxnOpResponse::Get(found)) => found.kvs().first().map(|kv| kv.value().to_vec()),
        _ => None,
    }
}

fn advertiser<'a>(kv: &'a KeyValue, adverts: &str, only: &str) -> Option<(u16, &'a [u8])> {
    let rest = kv.key_str().ok()?.strip_prefix(adverts)?;
    let (_, eligible) = rest.split_once('/')?;
    if eligible != "any" && eligible != only {
        return None;
    }
    match kv.value() {
        [high, low, peer @ ..] => Some((u16::from_be_bytes([*high, *low]), peer)),
        _ => None,
    }
}

impl<B: 'static, P: 'static, C: 'static> Grain for EtcdDirectory<B, P, C> {
    type Interface = DirectoryApi<B, P>;
    type Error = NoReply;
}

impl<B: 'static, P: 'static, C: 'static> Pinned for EtcdDirectory<B, P, C> {}

duplicate! {
    [
        query_trait maybe_send message reply body;
        [LocalQuery] [] [Renew] [Result<Term, Superseded>] [
            let Renew { lease: _ } = msg;
            let renewal = self.joined().map(|()| self.renew());
            async move { renewal?.await.map_err(|_unconfirmed| NoReply) }
        ];
        [LocalQuery] [] [Advertise<B>] [()] [
            let advertised = self.joined().map(|()| self.advertise(msg));
            async move { advertised?.await }
        ];
        [LocalQuery] [] [Claim<B, P>] [Result<(), Claimed<P>>] [self.claim(msg)];
        [LocalQuery] [] [Release<B>] [()] [self.release(msg)];
        [LocalQuery] [] [Locate<B, P>] [Option<P>] [self.locate(msg)];
        [Query] [+ Send] [Renew] [Result<Term, Superseded>] [
            let Renew { lease: _ } = msg;
            let renewal = self.joined().map(|()| self.renew());
            async move { renewal?.await.map_err(|_unconfirmed| NoReply) }
        ];
        [Query] [+ Send] [Advertise<B>] [()] [
            let advertised = self.joined().map(|()| self.advertise(msg));
            async move { advertised?.await }
        ];
        [Query] [+ Send] [Claim<B, P>] [Result<(), Claimed<P>>] [self.claim(msg)];
        [Query] [+ Send] [Release<B>] [()] [self.release(msg)];
        [Query] [+ Send] [Locate<B, P>] [Option<P>] [self.locate(msg)];
    ]
    impl<B, P, C, X> query_trait<message, X> for EtcdDirectory<B, P, C>
    where
        B: AsRef<[u8]> + Send + Sync + 'static,
        P: Send + Sync + 'static,
        C: Decode<P> + Send + Sync + 'static,
    {
        fn query(
            &self,
            msg: message,
            _: &mut X,
        ) -> impl Future<Output = Result<reply, NoReply>> maybe_send {
            body
        }
    }
}

duplicate! {
    [
        handle_trait maybe_send;
        [LocalHandle] [];
        [Handle] [+ Send];
    ]
    impl<B, P, C, X> handle_trait<Leave, X> for EtcdDirectory<B, P, C>
    where
        B: Send + Sync + 'static,
        P: Send + Sync + 'static,
        C: Send + Sync + 'static,
    {
        fn handle(
            &mut self,
            Leave: Leave,
            _: &mut X,
        ) -> impl Future<Output = Result<(), NoReply>> maybe_send {
            self.phase = Phase::Left;
            let left = self.leave();
            async move { left.await.map_err(|_unconfirmed| NoReply) }
        }
    }
}

/// Silos joining and leaving the cluster, from
/// [`EtcdDirectory::presence`].
pub struct Presences<P, C> {
    stream: WatchStream,
    prefix: String,
    codec: C,
    pending: VecDeque<Presence<P>>,
    peer: PhantomData<fn() -> P>,
}

impl<P, C> fmt::Debug for Presences<P, C> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Presences")
            .field("prefix", &self.prefix)
            .field("pending", &self.pending.len())
            .finish_non_exhaustive()
    }
}

/// The silo joining or leaving that a watch event of the silos' presence
/// keys tells, if any: a presence key written for the first time, or one
/// deleted.
fn presence_of<P>(event: &Event, codec: &impl Decode<P>) -> Option<Presence<P>> {
    let revision = revision_of(event.kv()?.mod_revision());
    let (joined, kv) = match event.event_type() {
        EventType::Put => (true, event.kv().filter(|kv| kv.version() == 1)?),
        EventType::Delete => (false, event.prev_kv()?),
    };
    let silo = peer_of(kv, codec)?;
    Some(if joined {
        Presence::Joined { silo, revision }
    } else {
        Presence::Left { silo, revision }
    })
}

/// The silo a presence key names.
fn peer_of<P>(kv: &KeyValue, codec: &impl Decode<P>) -> Option<P> {
    split_presence(kv.value()).and_then(|(_, _, peer)| codec.decode(peer).ok())
}

fn revision_of(revision: i64) -> u64 {
    u64::try_from(revision).unwrap_or(0)
}

impl<P, C: Decode<P>> Presences<P, C> {
    /// The next silo to join or leave; `None` once etcd ends the watch, as
    /// it does when the watch's member is cut off from most of the cluster.
    pub async fn next(&mut self) -> Option<Presence<P>> {
        loop {
            if let Some(presence) = self.pending.pop_front() {
                return Some(presence);
            }
            let response = self.stream.message().await.ok()??;
            // etcd leaves the stream of a watch it cancelled open.
            if response.canceled() {
                return None;
            }
            for event in response.events() {
                if let Some(presence) = presence_of(event, &self.codec) {
                    self.pending.push_back(presence);
                }
            }
        }
    }
}

/// Watches the silo's own lease, from [`EtcdDirectory::lease_watch`].
pub struct LeaseWatch {
    lease: Lease,
    pace: Pace,
    leaving: mpsc::UnboundedReceiver<()>,
}

impl fmt::Debug for LeaseWatch {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("LeaseWatch")
            .field("lease", &self.lease.id)
            .field("pace", &self.pace)
            .finish_non_exhaustive()
    }
}

impl LeaseWatch {
    /// Run `lost` whenever the silo's lease ends while the silo held it:
    /// revoked by an operator, lost with etcd's data, expired, or
    /// superseded by a newer incarnation of the same name. Hand it the
    /// silo's [`Fencer::fence`](teatro_silo::Fencer::fence), so the silo
    /// fences as soon as etcd drops its presence key instead of at its next
    /// renewal. Runs until dropped, or until the silo ended its lease itself;
    /// spawn it once the silo started. The future moves between threads when
    /// `lost` does. A panic in it, or in `lost`, ends the process.
    pub async fn run(self, lost: impl Fn() + 'static) {
        let watching = async move {
            let (id, me) = (self.lease.id, self.lease.me.clone());
            let mine = move |kv: &KeyValue| {
                split_presence(kv.value()).is_some_and(|(lease, _, peer)| lease == id && peer == me)
            };
            let key = self.lease.presence.clone();
            let mut held = true;
            let mut pace = self.pace;
            let mut leaving = self.leaving;
            let mut track = move |present: bool| {
                if held && !present {
                    if leaving.try_recv().is_ok() {
                        return false;
                    }
                    lost();
                }
                held = present;
                true
            };
            loop {
                if let Ok(found) = self.lease.members.get(key.clone(), None).await {
                    if !track(found.kvs().first().is_some_and(&mine)) {
                        return;
                    }
                    let from = found.header().map_or(0, ResponseHeader::revision) + 1;
                    let options = WatchOptions::new().with_start_revision(from);
                    if let Ok(mut stream) = self.lease.members.watch(key.clone(), options).await {
                        pace.reset();
                        while let Ok(Some(response)) = stream.message().await {
                            if response.canceled() {
                                break;
                            }
                            for event in response.events() {
                                let present = event.event_type() == EventType::Put
                                    && event.kv().is_some_and(&mine);
                                if !track(present) {
                                    return;
                                }
                            }
                        }
                    }
                }
                self.lease.timer.sleep(pace.wait()).await;
            }
        };
        fatal("the etcd lease watch", watching).await;
    }
}

/// One silo's turn at publishing silo presence on the [`Silos`] topic,
/// from [`EtcdDirectory::publisher`].
///
/// Every silo of the cluster may run one, but only the one holding the
/// cluster's presence leader key, on its lease, publishes; the others
/// stand by and take over once that lease goes. The publishing silo keeps
/// the revision of the last event it published in etcd, and its successor
/// resumes from there, so no event is lost on the way. The first silo to
/// publish in a cluster starts by announcing every silo already
/// registered.
///
/// An event counts as published once the topic replied to it. Until then
/// the publishing silo tries again every
/// [`retry_every`](crate::EtcdConfig::retry_every), holding back the
/// events after it. An event is published again when the topic took it but
/// its reply did not arrive in time, or when its publisher could not record
/// it; every copy carries the same [`Presence::revision`], so subscribers
/// drop the repeats.
///
/// When etcd compacted its history past the last published event, the
/// events in between are gone: the publishing silo announces every silo
/// registered now again and resumes after that. A silo that joined in the
/// compacted range is announced then; one that left in it is never
/// announced as gone. Silos announced before carry the same revision as
/// the first time, so subscribers drop them as repeats.
pub struct Publisher<P, C> {
    lease: Lease,
    keys: Keys,
    codec: C,
    retry_every: Duration,
    pace: Pace,
    role: Role<P>,
}

/// Whether a silo's [`Publisher`] publishes presence or stands by.
enum Role<P> {
    /// Another silo publishes, or none does yet. `resync_below` is the
    /// oldest revision etcd kept when it compacted its history under this
    /// silo's watch: a bid that would resume below it announces the silos
    /// registered now instead.
    StandingBy { resync_below: Option<i64> },
    /// This silo publishes the events of `stream`, `pending` first.
    Leading {
        stream: Box<WatchStream>,
        pending: VecDeque<(Presence<P>, i64)>,
    },
}

impl<P, C> fmt::Debug for Publisher<P, C> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Publisher")
            .field("lease", &self.lease.id)
            .field("leading", &matches!(self.role, Role::Leading { .. }))
            .finish_non_exhaustive()
    }
}

/// How a silo's bid to publish presence went: leading from a revision,
/// after announcing the silos already registered when nobody published
/// before, or standing by as of a revision.
enum Bid<P> {
    Leading {
        from: i64,
        registered: Vec<(Presence<P>, i64)>,
    },
    Standing(i64),
}

impl<P, C: Decode<P>> Publisher<P, C> {
    fn mine(&self) -> Vec<u8> {
        record(self.lease.id, &self.lease.me)
    }

    fn leads(&self) -> Compare {
        Compare::value(self.keys.leader(), CompareOp::Equal, self.mine())
    }

    /// Whether this silo still holds the leader key. It reads the key as
    /// well, so that no member cut off from the others answers.
    async fn leading(&self) -> Result<bool, Error> {
        let txn = Txn::new()
            .when([self.leads()])
            .and_then([TxnOp::get(self.keys.leader(), None)]);
        let response = self.lease.members.txn(Repeat::Unanswered, txn).await?;
        Ok(response.succeeded())
    }

    /// Take the leader key if nobody holds it, and tell where to resume
    /// from: right after the last published event, or, when nobody
    /// published yet or etcd compacted past it, after announcing every
    /// silo registered now.
    ///
    /// The bid may be repeated: it takes the key only while nobody holds it,
    /// the key goes only with the silo's lease, and a silo that finds itself
    /// there leads.
    async fn bid(&self) -> Result<Bid<P>, Error> {
        let leader = self.keys.leader();
        let put = PutOptions::new().with_lease(self.lease.id);
        let txn = Txn::new()
            .when([Compare::create_revision(
                leader.clone(),
                CompareOp::Equal,
                0,
            )])
            .and_then([TxnOp::put(leader.clone(), self.mine(), Some(put))])
            .or_else([TxnOp::get(leader, None)]);
        let response = self.lease.members.txn(Repeat::Unanswered, txn).await?;
        let revision = response.header().map_or(0, ResponseHeader::revision);
        let held = response.succeeded()
            || first_value(response.op_responses().first()).is_some_and(|held| held == self.mine());
        if !held {
            return Ok(Bid::Standing(revision));
        }
        let cursor = self.lease.members.get(self.keys.cursor(), None).await?;
        let published = cursor
            .kvs()
            .first()
            .and_then(|kv| kv.value().first_chunk::<8>())
            .map(|revision| i64::from_be_bytes(*revision));
        let compacted = |published: &i64| match self.role {
            Role::StandingBy {
                resync_below: Some(below),
            } => published + 1 < below,
            Role::StandingBy { resync_below: None } | Role::Leading { .. } => false,
        };
        if let Some(published) = published.filter(|published| !compacted(published)) {
            return Ok(Bid::Leading {
                from: published + 1,
                registered: Vec::new(),
            });
        }
        self.registered().await
    }

    /// Announce every silo registered now, oldest first, and lead from the
    /// revision after; the last announcement records that revision as
    /// published.
    async fn registered(&self) -> Result<Bid<P>, Error> {
        let options = GetOptions::new().with_prefix();
        let found = self
            .lease
            .members
            .get(self.keys.silos(), Some(options))
            .await?;
        let as_of = found.header().map_or(0, ResponseHeader::revision);
        let mut silos: Vec<(i64, P)> = found
            .kvs()
            .iter()
            .filter_map(|kv| Some((kv.create_revision(), peer_of(kv, &self.codec)?)))
            .collect();
        silos.sort_by_key(|(joined, _)| *joined);
        let last = silos.len().saturating_sub(1);
        let registered = silos
            .into_iter()
            .enumerate()
            .map(|(at, (joined, silo))| {
                let presence = Presence::Joined {
                    silo,
                    revision: revision_of(joined),
                };
                (presence, if at == last { as_of } else { joined })
            })
            .collect();
        Ok(Bid::Leading {
            from: as_of + 1,
            registered,
        })
    }

    /// Wait until the leader key is deleted after `revision`, or for
    /// `retry_every`, whichever comes first.
    async fn stand_by(&self, revision: i64) {
        let options = WatchOptions::new().with_start_revision(revision + 1);
        let watching = self.lease.members.watch(self.keys.leader(), options);
        let deleted = async {
            let Ok(mut stream) = watching.await else {
                return;
            };
            while let Ok(Some(response)) = stream.message().await {
                if response.canceled()
                    || response
                        .events()
                        .iter()
                        .any(|event| event.event_type() == EventType::Delete)
                {
                    return;
                }
            }
        };
        let _waited = Box::pin(self.lease.timer.timeout(self.retry_every, deleted)).await;
    }

    /// Start leading from revision `from`.
    async fn lead(&mut self, from: i64) {
        let options = WatchOptions::new()
            .with_prefix()
            .with_prev_key()
            .with_start_revision(from);
        match self.lease.members.watch(self.keys.silos(), options).await {
            Ok(stream) => {
                #[cfg(feature = "tracing")]
                tracing::info!(target: "teatro::cluster", from, "publishing silo presence");
                self.pace.reset();
                self.role = Role::Leading {
                    stream: Box::new(stream),
                    pending: VecDeque::new(),
                };
            }
            Err(_unreachable) => self.lease.timer.sleep(self.pace.wait()).await,
        }
    }

    /// Stand by, remembering where etcd compacted its history if that is
    /// why.
    fn step_down(&mut self, resync_below: Option<i64>) {
        self.role = Role::StandingBy { resync_below };
    }

    /// The next silo to join or leave, with the revision it happened at,
    /// once this silo leads and still did when it returned.
    async fn next(&mut self) -> (Presence<P>, i64) {
        loop {
            let Role::Leading { stream, pending } = &mut self.role else {
                match self.bid().await {
                    Ok(Bid::Leading { from, registered }) => {
                        self.lead(from).await;
                        if let Role::Leading { pending, .. } = &mut self.role {
                            pending.extend(registered);
                        }
                    }
                    Ok(Bid::Standing(revision)) => Box::pin(self.stand_by(revision)).await,
                    Err(_unreachable) => self.lease.timer.sleep(self.pace.wait()).await,
                }
                continue;
            };
            if let Some(next) = pending.pop_front() {
                if matches!(self.leading().await, Ok(true)) {
                    return next;
                }
                self.step_down(None);
                continue;
            }
            match stream.message().await {
                Ok(Some(response)) if !response.canceled() => {
                    self.pace.reset();
                    for event in response.events() {
                        if let Some(presence) = presence_of(event, &self.codec) {
                            let revision = i64::try_from(presence.revision()).unwrap_or(0);
                            pending.push_back((presence, revision));
                        }
                    }
                }
                Ok(Some(response)) if response.compact_revision() > 0 => {
                    #[cfg(feature = "tracing")]
                    tracing::warn!(
                        target: "teatro::cluster",
                        "etcd compacted silo presence not published yet"
                    );
                    self.step_down(Some(response.compact_revision()));
                }
                _ => {
                    self.step_down(None);
                    self.lease.timer.sleep(self.pace.wait()).await;
                }
            }
        }
    }

    /// Record that the event at `revision` was published, if this silo
    /// still leads. It is not repeated once sent: one that arrives late would
    /// set the record back behind events published since.
    async fn published(&mut self, revision: i64) {
        let txn = Txn::new().when([self.leads()]).and_then([TxnOp::put(
            self.keys.cursor(),
            revision.to_be_bytes().to_vec(),
            None,
        )]);
        if !matches!(
            self.lease.members.txn(Repeat::Unsent, txn).await,
            Ok(response) if response.succeeded()
        ) {
            self.step_down(None);
        }
    }

    /// Publish every silo joining or leaving on the silo's [`Silos`]
    /// topic while this silo leads, standing by while another does. Spawn
    /// it next to the silo once it started; it runs until dropped. A panic
    /// in it, such as of the codec, ends the process.
    pub async fn publish<S>(mut self, client: SiloClient<S>)
    where
        P: Clone + Send + 'static,
        S: Route<TopicApi<Silos<P>>> + Sync,
        C: Send,
        Anywhere: Sends<S, TopicApi<Silos<P>>, Publish<Silos<P>>>
            + Awaits<S, TopicApi<Silos<P>>, Publish<Silos<P>>>,
        <S::Binding as Binding>::Channels: SendChannels,
        Envelope<TopicApi<Silos<P>>, S, Mail<TopicApi<Silos<P>>, S>>: Send,
        Envelope<ActivatorApi<TopicApi<Silos<P>>, S, Mail<TopicApi<Silos<P>>, S>>, S>: Send,
        Mailbox<TopicApi<Silos<P>>, S, Mail<TopicApi<Silos<P>>, S>>: Send,
        Mailbox<ActivatorApi<TopicApi<Silos<P>>, S, Mail<TopicApi<Silos<P>>, S>>, S>: Send,
        Resolution<TopicApi<Silos<P>>, S, Mail<TopicApi<Silos<P>>, S>>: Send,
        Resolver<TopicApi<Silos<P>>, S, Mail<TopicApi<Silos<P>>, S>>: Send,
        <S::Binding as Binding>::Sleep: Send,
        ReplySender<S>: Send,
        ReplyReceiver<S>: Send,
        Mailbox<CallsApi<S>, S>: Send,
        Envelope<CallsApi<S>, S>: Send,
        Mailbox<LinkApi<BufferOf<S>, PeerOf<S>>, S>: Send,
        Envelope<LinkApi<BufferOf<S>, PeerOf<S>>, S>: Send,
    {
        let feed = GrainId::<TopicApi<Silos<P>>>::new(());
        let publishing = async move {
            loop {
                let (presence, revision) = self.next().await;
                let taken = match client.request(&feed, Publish(presence.clone())).await {
                    Ok(awaiting) => awaiting.reply().await.is_ok(),
                    Err(_undelivered) => false,
                };
                if taken {
                    self.pace.reset();
                    self.published(revision).await;
                } else {
                    if let Role::Leading { pending, .. } = &mut self.role {
                        pending.push_front((presence, revision));
                    }
                    self.lease.timer.sleep(self.pace.wait()).await;
                }
            }
        };
        fatal("the etcd presence publisher", publishing).await;
    }
}

#[cfg(test)]
mod tests {
    use core::time::Duration;

    use etcd_client::GetOptions;
    use etcd_client::KeyValue;
    use etcd_client::LeaseStatus;
    use etcd_client::PutOptions;
    use etcd_client::WatchOptions;
    use etcd_client::WatchStream;
    use rstest::rstest;
    use teatro::NoReply;
    use teatro::runtime::Fingerprint;
    use teatro::runtime::Postcard;
    use teatro::system::Advertise;
    use teatro::system::Claim;
    use teatro::system::ClaimNumber;
    use teatro::system::Eligible;
    use teatro::system::Presence;
    use teatro::system::Term;
    use teatro_fixtures::Etcd;
    use teatro_fixtures::etcd;
    use teatro_silo::ClusterConfig;
    use teatro_tokio::Tokio;
    use tokio::sync::mpsc;
    use tokio::sync::mpsc::error::TryRecvError;

    use super::Bid;
    use super::EtcdDirectory;
    use super::Keys;
    use super::Role;
    use super::connect_options;
    use super::presence;
    use super::record;
    use super::split_presence;
    use super::split_record;
    use super::ttl_seconds;
    use crate::EtcdConfig;
    use crate::members::Members;
    use crate::timer::Timer;

    type Directory = EtcdDirectory<Vec<u8>, u8, Postcard>;

    async fn connect(me: u8, server: &Etcd) -> Directory {
        let config = EtcdConfig::builder()
            .endpoints(vec![server.endpoint().to_owned()])
            .build();
        Box::pin(Directory::connect(
            &me,
            &Tokio::current().unwrap(),
            Postcard,
            teatro_tokio::seed().unwrap(),
            &ClusterConfig::default(),
            &config,
        ))
        .await
        .unwrap()
    }

    #[rstest]
    #[tokio::test]
    async fn a_compaction_seen_once_resolved_by_another_leader_loses_no_silo_leaving(
        #[future(awt)] etcd: Option<Etcd>,
    ) {
        let Some(server) = etcd else { return };
        let first = connect(1, &server).await;
        let second = connect(2, &server).await;
        let keys = Keys::new("teatro", "default");
        let mut admin = server.client().await.unwrap();
        let rewound = admin
            .put(keys.cursor(), 1_i64.to_be_bytes().to_vec(), None)
            .await
            .unwrap();
        let head = rewound.header().unwrap().revision();
        admin.compact(head, None).await.unwrap();

        let mut leading = first.publisher();
        let Ok(Bid::Leading { from, .. }) = leading.bid().await else {
            panic!("the first silo to bid leads");
        };
        leading.lead(from).await;

        first.revoke().await.unwrap();
        let mut successor = second.publisher();
        let (resynced, at) = tokio::time::timeout(Duration::from_secs(10), successor.next())
            .await
            .unwrap();
        assert!(
            matches!(resynced, Presence::Joined { silo: 2, .. }),
            "{resynced:?}"
        );
        successor.published(at).await;

        let stood_by = tokio::time::timeout(Duration::from_millis(500), leading.next()).await;
        assert!(stood_by.is_err(), "published {stood_by:?} without leading");
        assert_ne!(first.renew().await.unwrap(), Ok(Term::OPENING));
        second.leave().await.unwrap();

        let mut heard = Vec::new();
        while let Ok((presence, revision)) =
            tokio::time::timeout(Duration::from_secs(5), leading.next()).await
        {
            leading.published(revision).await;
            let gone = matches!(presence, Presence::Left { silo: 2, .. });
            heard.push(presence);
            if gone {
                return;
            }
        }
        panic!("the second silo leaving was lost, only heard {heard:?}");
    }

    /// Has `server` lose the majority of its cluster for good.
    async fn cut_off(server: &Etcd) {
        let mut admin = server.client().await.unwrap();
        // The second member never starts, and two need each other.
        admin
            .member_add(["http://127.0.0.1:1"], None)
            .await
            .unwrap();
    }

    /// Reads `watch` until it ends.
    async fn ends(watch: &mut WatchStream) {
        while let Ok(Some(response)) = watch.message().await {
            if response.canceled() {
                break;
            }
        }
    }

    /// A member cut off from most of its cluster still answers from what it
    /// holds, which may be long out of date. It confirms neither an
    /// advertisement nor that a silo leads, and ends its watches rather than
    /// stay silent, without the silo's lease counting as lost.
    #[rstest]
    #[tokio::test]
    async fn a_member_cut_off_from_its_cluster_confirms_nothing(#[future(awt)] etcd: Option<Etcd>) {
        let Some(server) = etcd else { return };
        let mut directory = connect(1, &server).await;
        let (lost, mut heard_lost) = mpsc::unbounded_channel();
        let watched = tokio::spawn(directory.lease_watch().run(move || {
            let _test_gone = lost.send(());
        }));
        let advert = || Advertise {
            interface: Fingerprint::from(7),
            version: 1,
            eligible: Eligible::AnyKey,
            lease: Duration::from_secs(30),
        };
        let mut publisher = directory.publisher();
        let Ok(Bid::Leading { from, .. }) = publisher.bid().await else {
            panic!("the only silo to bid leads");
        };
        publisher.lead(from).await;
        assert_eq!(directory.advertise(advert()).await, Ok(()));
        assert_eq!(directory.advertise(advert()).await, Ok(()));
        assert!(matches!(publisher.leading().await, Ok(true)));

        let mut presence = directory.presence().await.unwrap();
        let key = directory.lease.presence.clone();
        let options = WatchOptions::new();
        // What the lease watch keeps open.
        let mut own = directory.lease.members.watch(key, options).await.unwrap();

        cut_off(&server).await;
        let (advertised, leading) =
            tokio::join!(directory.advertise(advert()), publisher.leading());
        assert_eq!(advertised, Err(NoReply));
        assert!(leading.is_err(), "{leading:?}");

        let Role::Leading { stream, .. } = &mut publisher.role else {
            panic!("the publisher led before the member was cut off");
        };
        let ended = tokio::time::timeout(Duration::from_secs(30), async {
            tokio::join!(presence.next(), ends(stream), ends(&mut own)).0
        })
        .await;
        assert!(matches!(ended, Ok(None)), "a watch stays open: {ended:?}");
        assert!(directory.presence().await.is_err());
        assert_eq!(heard_lost.try_recv(), Err(TryRecvError::Empty));
        watched.abort();
    }

    /// A watch is not opened on a member cut off from its cluster while
    /// another endpoint has a leader. The two here are clusters of their
    /// own, so the watch tells which one it was opened on.
    #[rstest]
    #[tokio::test]
    async fn watches_open_on_a_member_that_has_a_leader(
        #[future(awt)]
        #[from(etcd)]
        cut: Option<Etcd>,
        #[future(awt)]
        #[from(etcd)]
        healthy: Option<Etcd>,
    ) {
        let (Some(cut), Some(healthy)) = (cut, healthy) else {
            return;
        };
        let config = EtcdConfig::builder()
            .endpoints(vec![
                cut.endpoint().to_owned(),
                healthy.endpoint().to_owned(),
            ])
            .build();
        cut_off(&cut).await;
        let timer = Timer::of(&Tokio::current().unwrap());
        let options = connect_options(&config);
        let members = Members::connect(&config.endpoints, options, config.request_timeout, timer)
            .await
            .unwrap();
        // Until it noticed, the member cut off still has a leader.
        let mut admin = cut.client().await.unwrap();
        while admin.status().await.unwrap().leader() != 0 {}
        let mut admin = healthy.client().await.unwrap();
        // Without the need for a leader about one opening in four goes to the
        // member cut off, so none of these does only once in 10^12.
        for _ in 0..100 {
            let options = WatchOptions::new();
            let mut watch = members.watch("key".to_owned(), options).await.unwrap();
            admin.put("key", "value", None).await.unwrap();
            let heard = tokio::time::timeout(Duration::from_secs(10), async {
                loop {
                    let response = watch.message().await.unwrap().unwrap();
                    if !response.events().is_empty() {
                        break;
                    }
                }
            });
            assert!(heard.await.is_ok(), "watching the member cut off");
        }
    }

    /// etcd cancels a watch it cannot serve, such as one that lagged behind
    /// its compaction, and leaves the stream open.
    #[rstest]
    #[tokio::test]
    async fn presence_ends_when_etcd_cancels_its_watch(#[future(awt)] etcd: Option<Etcd>) {
        let Some(server) = etcd else { return };
        let directory = connect(1, &server).await;
        let mut admin = server.client().await.unwrap();
        let written = admin.put("unrelated", "", None).await.unwrap();
        let head = written.header().unwrap().revision();
        admin.compact(head, None).await.unwrap();
        let mut presence = directory.presence().await.unwrap();
        let options = WatchOptions::new().with_prefix().with_start_revision(1);
        let prefix = directory.keys.silos();
        presence.stream = directory
            .lease
            .members
            .watch(prefix, options)
            .await
            .unwrap();
        let heard = tokio::time::timeout(Duration::from_secs(10), presence.next()).await;
        assert!(matches!(heard, Ok(None)), "{heard:?}");
    }

    #[test]
    fn records_read_back_what_was_recorded() {
        for peer in [&b""[..], b"\0silo"] {
            assert_eq!(split_record(&record(-7, peer)), Some((-7, peer)));
            let written = presence(-7, 9, peer);
            assert_eq!(split_presence(&written), Some((-7, 9, peer)));
        }
        assert_eq!(split_record(b"1234567"), None);
        assert_eq!(split_presence(b"123456781234567"), None);
    }

    #[test]
    fn leases_round_up_to_whole_seconds_of_at_least_one() {
        assert_eq!(ttl_seconds(Duration::ZERO), 1);
        assert_eq!(ttl_seconds(Duration::from_millis(1_001)), 2);
        assert_eq!(ttl_seconds(Duration::from_secs(30)), 30);
        assert_eq!(ttl_seconds(Duration::MAX), i64::MAX);
    }

    /// A connect whose earlier attempt wrote the silo's presence key under
    /// the lease it was granted, but timed out before etcd answered, takes
    /// that key as its own on its next attempt: it keeps that lease,
    /// revokes the one it was granted again, and does not write the key a
    /// second time, so the silo joins once.
    #[rstest]
    #[tokio::test]
    async fn an_attempt_takes_the_presence_its_earlier_attempt_wrote(
        #[future(awt)] etcd: Option<Etcd>,
    ) {
        let Some(server) = etcd else { return };
        let mut admin = server.client().await.unwrap();
        let earlier = admin.lease_grant(60, None).await.unwrap().id();
        let key = format!("{}01", Keys::new("teatro", "default").silos());
        let put = PutOptions::new().with_lease(earlier);
        admin
            .put(key.clone(), presence(earlier, 5, &[1]), Some(put))
            .await
            .unwrap();
        let config = EtcdConfig::builder()
            .endpoints(vec![server.endpoint().to_owned()])
            .build();
        let directory = Box::pin(Directory::connect_with(
            vec![earlier],
            &1,
            &Tokio::current().unwrap(),
            Postcard,
            teatro_tokio::seed().unwrap(),
            &ClusterConfig::default(),
            &config,
        ))
        .await
        .unwrap();
        assert_eq!(directory.lease.id, earlier);
        assert_eq!(directory.renew().await.unwrap(), Ok(Term::OPENING));
        let held: Vec<i64> = admin
            .leases()
            .await
            .unwrap()
            .leases()
            .iter()
            .map(LeaseStatus::id)
            .collect();
        assert_eq!(held, [earlier], "the lease granted again was kept");
        let found = admin.get(key, None).await.unwrap();
        let versions: Vec<i64> = found.kvs().iter().map(KeyValue::version).collect();
        assert_eq!(versions, [1], "the presence key was written again");
    }

    /// Connect the silo `me`, known by `name`, to the cluster `prod`.
    async fn joined(me: u8, name: Option<&str>, server: &Etcd) -> Directory {
        let config = EtcdConfig::builder()
            .endpoints(vec![server.endpoint().to_owned()])
            .prefix("/teatro/")
            .cluster("/prod/")
            .build();
        let cluster = ClusterConfig {
            name: name.map(str::to_owned),
            ..ClusterConfig::default()
        };
        Box::pin(Directory::connect(
            &me,
            &Tokio::current().unwrap(),
            Postcard,
            teatro_tokio::seed().unwrap(),
            &cluster,
            &config,
        ))
        .await
        .unwrap()
    }

    /// What etcd holds under `part` of the cluster: each key, its value in
    /// hex, and whether it goes with the lease of `directory`. That lease's
    /// id, which etcd picks, reads `<lease>`.
    ///
    /// A snapshot that changed means that silos of the old and the new
    /// version keep something else in etcd, so they may not find or
    /// understand each other's records while both run.
    async fn records(server: &Etcd, directory: &Directory, part: &str) -> String {
        let id = directory.lease.id;
        let lease = hex::encode(id.to_be_bytes());
        let options = GetOptions::new().with_prefix();
        let mut admin = server.client().await.unwrap();
        let found = admin
            .get(format!("/teatro/prod/{part}"), Some(options))
            .await
            .unwrap();
        let lines: Vec<String> = found
            .kvs()
            .iter()
            .map(|kv| {
                let key = kv.key_str().unwrap();
                let value = hex::encode(kv.value()).replace(&lease, "<lease>");
                let held = match kv.lease() {
                    0 => "no lease",
                    of if of == id => "<lease>",
                    _ => "another lease",
                };
                format!("{key} = {value} under {held}\n")
            })
            .collect();
        lines.concat()
    }

    /// `records` of a presence key, with the number drawn for writing it,
    /// which follows the lease id, read as `<number>`.
    fn without_number(records: &str) -> String {
        let (key, value) = records.split_once("<lease>").unwrap();
        let (_number, rest) = value.split_at(16);
        format!("{key}<lease><number>{rest}")
    }

    /// Claims keep one activation per grain. A silo of a version that names
    /// the key otherwise does not see this claim, so both could activate the
    /// grain at once; one that reads the value otherwise sends the grain's
    /// messages to a wrong address. Claims go with their silo's lease, so
    /// this matters only while both versions run.
    #[rstest]
    #[tokio::test]
    async fn claims_keep_their_key_and_value(#[future(awt)] etcd: Option<Etcd>) {
        let Some(server) = etcd else { return };
        let directory = joined(1, None, &server).await;
        let claim = Claim::new(Fingerprint::from(0xab), b"\x01/".to_vec(), ClaimNumber(7));
        assert_eq!(directory.claim(claim).await, Ok(Ok(())));

        insta::assert_snapshot!(records(&server, &directory, "claims/").await);
    }

    /// Advertisements say which silos host an interface. A silo of a version
    /// that lays them out otherwise does not find these hosts, or reads a
    /// wrong version or address for them, until the advertising silo is
    /// replaced too.
    #[rstest]
    #[tokio::test]
    async fn advertisements_keep_their_keys_and_values(#[future(awt)] etcd: Option<Etcd>) {
        let Some(server) = etcd else { return };
        let directory = joined(1, None, &server).await;
        for eligible in [Eligible::AnyKey, Eligible::Key(b"\xff\x00".to_vec())] {
            let advert = Advertise {
                interface: Fingerprint::from(0xab),
                version: 0x0102,
                eligible,
                lease: Duration::from_secs(30),
            };
            assert_eq!(directory.advertise(advert).await, Ok(()));
        }

        insta::assert_snapshot!(records(&server, &directory, "advertise/").await);
    }

    /// The presence key is how silos learn who joined and left, and how a
    /// restarted silo with a name finds its earlier run; one without a name
    /// is known by its address and revokes nothing. A version with another
    /// key neither hears of these silos nor revokes a named run's lease, so
    /// that run's claims stand until the lease ends; one with another value
    /// reads a wrong lease or address.
    #[rstest]
    #[case::unnamed("silo_presence_unnamed", None)]
    #[case::named("silo_presence_named", Some("north"))]
    #[tokio::test]
    async fn silos_keep_their_presence_key_and_value(
        #[case] case: &str,
        #[case] name: Option<&str>,
        #[future(awt)] etcd: Option<Etcd>,
    ) {
        let Some(server) = etcd else { return };
        let directory = joined(1, name, &server).await;
        let written = records(&server, &directory, "silos/").await;

        insta::assert_snapshot!(case, without_number(&written));
    }

    /// Whoever holds this key publishes who joins and leaves. Silos of a
    /// version with another key would elect a publisher of their own beside
    /// this one, and every silo would hear each event twice.
    #[rstest]
    #[tokio::test]
    async fn the_presence_leader_keeps_its_key_and_value(#[future(awt)] etcd: Option<Etcd>) {
        let Some(server) = etcd else { return };
        let directory = joined(1, None, &server).await;
        let leading = directory.publisher();
        assert!(matches!(leading.bid().await, Ok(Bid::Leading { .. })));

        insta::assert_snapshot!(records(&server, &directory, "presence/leader").await);
    }

    /// The cursor outlives every silo, and tells the next publisher where to
    /// resume. A version that finds none under its key only announces the
    /// silos registered then, so one that left while nobody led is never
    /// told as left.
    #[rstest]
    #[tokio::test]
    async fn the_presence_cursor_keeps_its_key_and_value(#[future(awt)] etcd: Option<Etcd>) {
        let Some(server) = etcd else { return };
        let directory = joined(1, None, &server).await;
        let mut leading = directory.publisher();
        assert!(matches!(leading.bid().await, Ok(Bid::Leading { .. })));
        leading.published(0x0102_0304_0506_0708).await;

        insta::assert_snapshot!(records(&server, &directory, "presence/cursor").await);
    }
}

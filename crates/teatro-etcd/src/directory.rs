use alloc::collections::VecDeque;
use alloc::format;
use alloc::string::String;
use alloc::vec;
use alloc::vec::Vec;
use core::fmt;
use core::future::Future;
use core::marker::PhantomData;
use core::time::Duration;

use etcd_client::{
    Client, Compare, CompareOp, ConnectOptions, EventType, GetOptions, KeyValue, LeaseGrantOptions,
    PutOptions, Txn, TxnOp, TxnOpResponse, WatchOptions, WatchStream,
};
use teatro::runtime::{Access, Decode, Dispatch, Encode, Fingerprint, LocalDispatch, Respond};
use teatro::system::{
    Advertise, Claim, Claimed, DirectoryApi, DirectoryRequest, Eligible, Locate, Presence, Release,
};
use teatro::{Grain, NoReply, Pinned};
use teatro_silo::ClusterSettings;

use crate::EtcdSettings;

/// Why the directory could not reach etcd or set up its lease there.
#[derive(Debug)]
pub enum Error {
    /// etcd refused the request or could not be reached.
    Etcd(etcd_client::Error),
    /// etcd did not answer within the request timeout.
    Timeout,
    /// The codec could not encode this silo's address.
    Encode,
}

impl fmt::Display for Error {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Etcd(error) => write!(f, "etcd: {error}"),
            Self::Timeout => f.write_str("etcd did not answer in time"),
            Self::Encode => f.write_str("the silo address could not be encoded"),
        }
    }
}

impl core::error::Error for Error {}

impl From<etcd_client::Error> for Error {
    fn from(error: etcd_client::Error) -> Self {
        Self::Etcd(error)
    }
}

async fn within<T>(
    timeout: Duration,
    request: impl Future<Output = Result<T, etcd_client::Error>>,
) -> Result<T, Error> {
    tokio::time::timeout(timeout, request)
        .await
        .map_err(|_elapsed| Error::Timeout)?
        .map_err(Error::Etcd)
}

fn hex(bytes: &[u8]) -> String {
    const DIGITS: &[u8; 16] = b"0123456789abcdef";
    bytes
        .iter()
        .flat_map(|byte| {
            [
                char::from(DIGITS[usize::from(byte >> 4)]),
                char::from(DIGITS[usize::from(byte & 0xf)]),
            ]
        })
        .collect()
}

fn unhex(text: &str) -> Option<Vec<u8>> {
    let digit = |c: u8| {
        char::from(c)
            .to_digit(16)
            .and_then(|d| u8::try_from(d).ok())
    };
    text.as_bytes()
        .chunks(2)
        .map(|pair| match *pair {
            [high, low] => Some(digit(high)? << 4 | digit(low)?),
            _ => None,
        })
        .collect()
}

fn eligibility(eligible: &Eligible<impl AsRef<[u8]>>) -> String {
    match eligible {
        Eligible::AnyKey => String::from("any"),
        Eligible::Key(key) => format!("key-{}", hex(key.as_ref())),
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

    fn adverts(&self, interface: Fingerprint) -> String {
        format!("{}/advertise/{:016x}/", self.base, interface.get())
    }

    fn claim(&self, interface: Fingerprint, key: &[u8]) -> String {
        format!("{}/claims/{:016x}/{}", self.base, interface.get(), hex(key))
    }
}

fn ttl_seconds(ttl: Duration) -> i64 {
    let whole = ttl.as_secs() + u64::from(ttl.subsec_nanos() > 0);
    i64::try_from(whole.max(1)).unwrap_or(i64::MAX)
}

/// The silo's etcd lease, which its claims, advertisements and presence
/// key hang from.
#[derive(Clone)]
struct Lease {
    client: Client,
    id: i64,
    ttl: i64,
    timeout: Duration,
    presence: String,
    me: Vec<u8>,
}

impl Lease {
    async fn grant(&self, client: &mut Client) -> Result<(), Error> {
        let options = LeaseGrantOptions::new().with_id(self.id);
        within(self.timeout, client.lease_grant(self.ttl, Some(options))).await?;
        let put = PutOptions::new().with_lease(self.id);
        within(
            self.timeout,
            client.put(self.presence.clone(), self.me.clone(), Some(put)),
        )
        .await?;
        Ok(())
    }

    async fn refresh(&self, client: &mut Client) -> Result<bool, Error> {
        let (mut keeper, mut stream) =
            within(self.timeout, client.lease_keep_alive(self.id)).await?;
        within(self.timeout, keeper.keep_alive()).await?;
        let alive = within(self.timeout, stream.message())
            .await?
            .is_some_and(|response| response.ttl() > 0);
        if !alive {
            self.grant(client).await?;
        }
        Ok(alive)
    }
}

/// A silo's view of a cluster directory kept in etcd: the pinned grain
/// behind [`DirectoryApi`].
///
/// The silo holds one etcd lease, granted on [`connect`](Self::connect)
/// and kept alive by [`keepalive`](Self::keepalive) and by every
/// advertisement. Claims, advertisements and the silo's presence key hang
/// from it, so etcd drops them once the silo is gone. Advertisements are
/// confirmed only after the lease was kept alive, and the lease outlives
/// the silo's own by a margin, so a silo cut off from etcd fences its
/// activations before another silo may claim them.
///
/// Peers of type `P` are written with the codec `C`; keys of type `B`
/// are the cluster's encoded grain keys.
pub struct EtcdDirectory<B, P, C> {
    lease: Lease,
    keys: Keys,
    codec: C,
    silo: String,
    keepalive_every: Duration,
    entropy: fn() -> u64,
    types: PhantomData<fn() -> (B, P)>,
}

impl<B, P, C> fmt::Debug for EtcdDirectory<B, P, C> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("EtcdDirectory")
            .field("lease", &self.lease.id)
            .field("ttl", &self.lease.ttl)
            .field("base", &self.keys.base)
            .field("silo", &self.silo)
            .field("keepalive_every", &self.keepalive_every)
            .finish_non_exhaustive()
    }
}

impl<B: 'static, P: 'static, C> EtcdDirectory<B, P, C> {
    /// Connect to etcd as silo `me`, grant the silo's lease and announce
    /// its presence. `entropy` picks the lease id and spreads lookups
    /// among the silos advertising a grain.
    ///
    /// # Errors
    ///
    /// Fails if `me` cannot be encoded within the cluster's frame limit, or
    /// etcd cannot be reached or refuses the lease.
    pub async fn connect(
        me: &P,
        codec: C,
        entropy: fn() -> u64,
        cluster: &impl ClusterSettings,
        config: &impl EtcdSettings,
    ) -> Result<Self, Error>
    where
        C: Encode<P>,
    {
        let mut me_bytes = vec![0; cluster.frame_limit()];
        let written = codec
            .encode(me, &mut me_bytes)
            .map_err(|_unencodable| Error::Encode)?;
        me_bytes.truncate(written);
        let options = ConnectOptions::new()
            .with_connect_timeout(config.connect_timeout())
            .with_timeout(config.request_timeout());
        let timeout = config.connect_timeout() + config.request_timeout();
        let mut client =
            within(timeout, Client::connect(config.endpoints(), Some(options))).await?;
        let keys = Keys::new(config.prefix(), config.cluster());
        let silo = hex(&me_bytes);
        let lease = Lease {
            client: client.clone(),
            id: i64::try_from(entropy() >> 1).map_or(1, |id| id.max(1)),
            ttl: ttl_seconds(cluster.lease() + cluster.renew_every() + config.ttl_margin()),
            timeout: config.request_timeout(),
            presence: format!("{}{silo}", keys.silos()),
            me: me_bytes,
        };
        lease.grant(&mut client).await?;
        Ok(Self {
            lease,
            keys,
            codec,
            silo,
            keepalive_every: config.keepalive_every(),
            entropy,
            types: PhantomData,
        })
    }

    /// Keep the silo's lease alive until dropped, granting it again if it
    /// lapsed. Spawn it next to the silo.
    pub fn keepalive(&self) -> impl Future<Output = ()> + Send + 'static {
        let lease = self.lease.clone();
        let every = self.keepalive_every;
        async move {
            let mut client = lease.client.clone();
            loop {
                tokio::time::sleep(every).await;
                let _alive_or_lost = lease.refresh(&mut client).await;
            }
        }
    }

    /// Revoke the silo's lease, dropping its claims, advertisements and
    /// presence at once, as a silo that finished draining does.
    ///
    /// # Errors
    ///
    /// Fails if etcd cannot be reached.
    pub async fn revoke(&self) -> Result<(), Error> {
        let mut client = self.lease.client.clone();
        within(self.lease.timeout, client.lease_revoke(self.lease.id)).await?;
        Ok(())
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
        let mut client = self.lease.client.clone();
        let prefix = self.keys.silos();
        let options = WatchOptions::new().with_prefix();
        let stream = within(
            self.lease.timeout,
            client.watch(prefix.clone(), Some(options)),
        )
        .await?;
        Ok(Presences {
            stream,
            prefix,
            codec: self.codec.clone(),
            pending: VecDeque::new(),
            peer: PhantomData,
        })
    }

    fn decode(&self, bytes: &[u8]) -> Result<P, NoReply>
    where
        C: Decode<P>,
    {
        self.codec.decode(bytes).map_err(|_undecodable| NoReply)
    }

    async fn advertise(&self, advert: Advertise<B>) -> Result<(), Error>
    where
        B: AsRef<[u8]>,
    {
        let mut client = self.lease.client.clone();
        let key = format!(
            "{}{}/{}",
            self.keys.adverts(advert.interface),
            self.silo,
            eligibility(&advert.eligible)
        );
        if advert.lease.is_zero() {
            within(self.lease.timeout, client.delete(key, None)).await?;
            return Ok(());
        }
        let alive = self.lease.refresh(&mut client).await?;
        let mut value = advert.version.to_be_bytes().to_vec();
        value.extend_from_slice(&self.lease.me);
        let put = PutOptions::new().with_lease(self.lease.id);
        within(self.lease.timeout, client.put(key, value, Some(put))).await?;
        if alive { Ok(()) } else { Err(Error::Timeout) }
    }

    async fn claim(&self, claim: Claim<B, P>) -> Result<Result<(), Claimed<P>>, NoReply>
    where
        B: AsRef<[u8]>,
        C: Decode<P>,
    {
        let mut client = self.lease.client.clone();
        let key = self.keys.claim(claim.interface, claim.key.as_ref());
        let put = PutOptions::new().with_lease(self.lease.id);
        let txn = Txn::new()
            .when([Compare::create_revision(key.clone(), CompareOp::Equal, 0)])
            .and_then([TxnOp::put(key.clone(), self.lease.me.clone(), Some(put))])
            .or_else([TxnOp::get(key, None)]);
        let response = within(self.lease.timeout, client.txn(txn))
            .await
            .map_err(|_unreachable| NoReply)?;
        if response.succeeded() {
            return Ok(Ok(()));
        }
        let holder = first_value(response.op_responses().first()).ok_or(NoReply)?;
        if holder == self.lease.me {
            return Ok(Ok(()));
        }
        self.decode(&holder).map(|holder| Err(Claimed(holder)))
    }

    async fn release(&self, release: Release<B>) -> Result<(), NoReply>
    where
        B: AsRef<[u8]>,
    {
        let mut client = self.lease.client.clone();
        let key = self.keys.claim(release.interface, release.key.as_ref());
        let txn = Txn::new()
            .when([Compare::value(
                key.clone(),
                CompareOp::Equal,
                self.lease.me.clone(),
            )])
            .and_then([TxnOp::delete(key, None)]);
        within(self.lease.timeout, client.txn(txn))
            .await
            .map(drop)
            .map_err(|_unreachable| NoReply)
    }

    async fn locate(&self, locate: Locate<B, P>) -> Result<Option<P>, NoReply>
    where
        B: AsRef<[u8]>,
        C: Decode<P>,
    {
        let mut client = self.lease.client.clone();
        let key = locate.key.as_ref();
        let adverts = self.keys.adverts(locate.interface);
        let txn = Txn::new().and_then([
            TxnOp::get(self.keys.claim(locate.interface, key), None),
            TxnOp::get(adverts.clone(), Some(GetOptions::new().with_prefix())),
        ]);
        let response = within(self.lease.timeout, client.txn(txn))
            .await
            .map_err(|_unreachable| NoReply)?;
        let responses = response.op_responses();
        if let Some(holder) = first_value(responses.first()) {
            return self.decode(&holder).map(Some);
        }
        let only = format!("key-{}", hex(key));
        let eligible: Vec<(u16, &[u8])> = match responses.get(1) {
            Some(TxnOpResponse::Get(found)) => found
                .kvs()
                .iter()
                .filter_map(|kv| advertiser(kv, &adverts, &only))
                .collect(),
            _ => Vec::new(),
        };
        let current: Vec<&[u8]> = eligible
            .iter()
            .filter(|&&(version, _)| version >= locate.version)
            .map(|&(_, peer)| peer)
            .collect();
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

    async fn serve<R>(
        &self,
        request: DirectoryRequest<B, P>,
        responder: &mut R,
    ) -> Result<(), NoReply>
    where
        B: AsRef<[u8]>,
        C: Decode<P>,
        R: Respond<Advertise<B>>
            + Respond<Claim<B, P>>
            + Respond<Release<B>>
            + Respond<Locate<B, P>>,
    {
        match request {
            DirectoryRequest::Advertise(advert) => {
                self.advertise(advert)
                    .await
                    .map_err(|_unconfirmed| NoReply)?;
                Respond::<Advertise<B>>::respond(responder, ());
            }
            DirectoryRequest::Claim(claim) => {
                let outcome = self.claim(claim).await?;
                Respond::<Claim<B, P>>::respond(responder, outcome);
            }
            DirectoryRequest::Release(release) => {
                self.release(release).await?;
                Respond::<Release<B>>::respond(responder, ());
            }
            DirectoryRequest::Locate(locate) => {
                let found = self.locate(locate).await?;
                Respond::<Locate<B, P>>::respond(responder, found);
            }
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

macro_rules! dispatch {
    ($dispatch:ident, [$($send:tt)*]) => {
        impl<B, P, C, X, R> $dispatch<X, R> for EtcdDirectory<B, P, C>
        where
            B: AsRef<[u8]> + Send + Sync + 'static,
            P: Send + Sync + 'static,
            C: Decode<P> + Send + Sync + 'static,
            R: Respond<Advertise<B>>
                + Respond<Claim<B, P>>
                + Respond<Release<B>>
                + Respond<Locate<B, P>>
                $($send)*,
        {
            fn access(_: &DirectoryRequest<B, P>) -> Access {
                Access::Read
            }

            fn dispatch(
                &mut self,
                request: DirectoryRequest<B, P>,
                _: &mut X,
                responder: &mut R,
            ) -> impl Future<Output = Result<(), NoReply>> $($send)* {
                self.serve(request, responder)
            }

            fn query(
                &self,
                request: DirectoryRequest<B, P>,
                _: &mut X,
                responder: &mut R,
            ) -> impl Future<Output = Result<Result<(), NoReply>, DirectoryRequest<B, P>>> $($send)* {
                async move { Ok(self.serve(request, responder).await) }
            }
        }
    };
}

dispatch!(LocalDispatch, []);
dispatch!(Dispatch, [+ Send]);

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

impl<P, C: Decode<P>> Presences<P, C> {
    /// The next silo to join or leave; `None` once etcd ends the watch.
    pub async fn next(&mut self) -> Option<Presence<P>> {
        loop {
            if let Some(presence) = self.pending.pop_front() {
                return Some(presence);
            }
            let response = self.stream.message().await.ok()??;
            for event in response.events() {
                let Some(kv) = event.kv() else { continue };
                let Some(peer) = kv
                    .key_str()
                    .ok()
                    .and_then(|key| key.strip_prefix(&self.prefix))
                    .and_then(unhex)
                    .and_then(|bytes| self.codec.decode(&bytes).ok())
                else {
                    continue;
                };
                match event.event_type() {
                    EventType::Put if kv.version() == 1 => {
                        self.pending.push_back(Presence::Joined(peer));
                    }
                    EventType::Put => {}
                    EventType::Delete => self.pending.push_back(Presence::Left(peer)),
                }
            }
        }
    }
}

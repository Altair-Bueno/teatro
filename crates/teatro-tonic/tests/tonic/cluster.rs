//! Two silos on a multi-thread runtime, reaching each other's grains over
//! gRPC on localhost.

#![expect(clippy::unwrap_used, reason = "test fixtures fail loudly")]

use core::convert::Infallible;
use core::future::Future;
use core::future::ready;
use core::net::SocketAddr;
use core::time::Duration;
use std::time::Instant;

use bytes::Bytes;
use serde::Deserialize;
use serde::Serialize;
use serde::de::DeserializeOwned;
use teatro::Accepts;
use teatro::Activated;
use teatro::Activation as _;
use teatro::Anywhere;
use teatro::CallError;
use teatro::CallInto;
use teatro::Grain;
use teatro::GrainId;
use teatro::GrainInterface;
use teatro::Handle;
use teatro::Interfaces;
use teatro::LifecycleApi;
use teatro::Message;
use teatro::NoReply;
use teatro::OnSilo;
use teatro::Outcome;
use teatro::Pinned;
use teatro::Query;
use teatro::Refusal;
use teatro::SiloOnly;
use teatro::Virtual;
use teatro::runtime::Also;
use teatro::runtime::Decodes;
use teatro::runtime::Encode;
use teatro::runtime::Fingerprint;
use teatro::system::Advertise;
use teatro::system::Claim;
use teatro::system::ClaimNumber;
use teatro::system::Claimed;
use teatro::system::Delivery;
use teatro::system::DirectoryApi;
use teatro::system::Eligible;
use teatro::system::Frame;
use teatro::system::Header;
use teatro::system::Hosting;
use teatro::system::Kind;
use teatro::system::Leave;
use teatro::system::LinkApi;
use teatro::system::Locate;
use teatro::system::Located;
use teatro::system::Loss;
use teatro::system::Publish;
use teatro::system::Release;
use teatro::system::Renew;
use teatro::system::Sharing;
use teatro::system::SpawnApi;
use teatro::system::StoreApi;
use teatro::system::StreamApi;
use teatro::system::SubscribersApi;
use teatro::system::Subscriptions;
use teatro::system::Superseded;
use teatro::system::Term;
use teatro::system::Topic;
use teatro::system::TopicApi;
use teatro::system::Transmit;
use teatro::system::Undeliverable;
use teatro_fixtures::eventually;
use teatro_postcard::Postcard;
use teatro_silo::Binding as _;
use teatro_silo::Boot;
use teatro_silo::Client;
use teatro_silo::Cluster;
use teatro_silo::ClusterConfig;
use teatro_silo::Cx;
use teatro_silo::DrainConfig;
use teatro_silo::Fanout;
use teatro_silo::FanoutApi;
use teatro_silo::Host;
use teatro_silo::HostConfig;
use teatro_silo::Joining;
use teatro_silo::Network;
use teatro_silo::Publisher;
use teatro_silo::Route;
use teatro_silo::Running;
use teatro_silo::SendTask;
use teatro_silo::Shared;
use teatro_silo::Silo;
use teatro_silo::SiloConfig;
use teatro_silo::SiloHandle;
use teatro_silo::Stream;
use teatro_silo::Subscribers;
use teatro_silo::pick_advertiser;
use teatro_silo::shared;
use teatro_tokio::MemoryStore;
use teatro_tokio::Tokio;
use teatro_tonic::Listener;
use teatro_tonic::Peer;
use teatro_tonic::TonicConfig;
use teatro_tonic::TonicLink;
use tokio::sync::mpsc::UnboundedSender;
use tokio::sync::mpsc::unbounded_channel;
use tokio::sync::oneshot;
use tonic::Streaming;
use tonic::transport::Endpoint;
use tonic_health::pb::HealthCheckRequest;
use tonic_health::pb::HealthCheckResponse;
use tonic_health::pb::health_check_response::ServingStatus;
use tonic_health::pb::health_client::HealthClient;

#[cfg(feature = "tls")]
mod outside;

/// Numbers said on channels keyed by number.
enum Chatter {}

impl Topic for Chatter {
    const NAMESPACE: &'static str = "grpc.chatter";
    type Key = u32;
    type Item = u32;
}

/// A counter that also counts its activations.
#[teatro::interface(
    name = "grpc.tally",
    version = 1,
    key = u32,
    placement = Anywhere,
    derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize),
    mailbox(derive(Debug)),
)]
pub(super) trait TallyApi {
    fn bump(by: u32) -> u32;
    #[query]
    fn read() -> (u32, u32);
    fn survey(other: u32);
    /// [`Survey`] `other` so many times in one turn.
    fn canvass(other: u32, times: u32);
    #[accepts]
    #[outcome(Read)]
    fn reported(_: Reported);
    #[query]
    fn last_report() -> Option<Result<(u32, u32), ()>>;
    /// How many [`Reported`] arrived.
    #[query]
    fn reports() -> u32;
    /// Count one more, then fail the turn.
    fn trip() -> (u32, u32);
    fn probe(other: u32);
    #[accepts]
    #[outcome(Trip)]
    fn tripped(_: Tripped);
    fn listen(stream: u32) -> bool;
    #[callback]
    fn heard(tally: u32, item: u32);
    /// [`Read`] `other` once the silo's gate, if it has one, lets it,
    /// and keep what it said.
    fn relay(other: u32);
    /// Count one, after this many milliseconds.
    fn nap(millis: u64);
    /// Nothing, unless it arrives soon.
    #[message(ttl = Duration::from_millis(500))]
    fn glance();
}

/// The outcome of the [`Read`] a [`Survey`] made of another tally.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Message)]
#[message(name = "grpc.tally.reported", reply = ())]
pub(super) struct Reported {
    tally: Result<(u32, u32), CallError>,
}

impl Outcome<Read> for Reported {
    type Context = u32;
}

impl From<(u32, Result<(u32, u32), CallError>)> for Reported {
    fn from((_, tally): (u32, Result<(u32, u32), CallError>)) -> Self {
        Self { tally }
    }
}

/// The outcome of the [`Trip`] a [`Probe`] made of another tally.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Message)]
#[message(name = "grpc.tally.tripped", reply = ())]
pub(super) struct Tripped {
    tally: Result<(u32, u32), CallError>,
}

impl Outcome<Trip> for Tripped {
    type Context = u32;
}

impl From<(u32, Result<(u32, u32), CallError>)> for Tripped {
    fn from((_, tally): (u32, Result<(u32, u32), CallError>)) -> Self {
        Self { tally }
    }
}

impl Delivery<Chatter> for Heard {
    type Context = u32;
}

impl From<(u32, u32)> for Heard {
    fn from((tally, item): (u32, u32)) -> Self {
        Self { tally, item }
    }
}

#[derive(Debug, Default, Clone, teatro::Dispatch, Interfaces)]
#[interfaces(LifecycleApi)]
pub(super) struct Tally {
    count: u32,
    activations: u32,
    report: Option<Result<(u32, u32), ()>>,
    reports: u32,
}

impl Grain for Tally {
    type Interface = TallyApi;
    type Error = NoReply;
}

impl Virtual for Tally {}

impl<C> Handle<Bump, C> for Tally {
    fn handle(
        &mut self,
        Bump { by }: Bump,
        _: &mut C,
    ) -> impl Future<Output = Result<u32, NoReply>> {
        self.count += by;
        ready(Ok(self.count))
    }
}

impl<C> Handle<Activated, C> for Tally {
    fn handle(&mut self, _: Activated, _: &mut C) -> impl Future<Output = Result<(), NoReply>> {
        self.activations += 1;
        ready(Ok(()))
    }
}

impl<C> Query<Read, C> for Tally {
    fn query(&self, _: Read, _: &mut C) -> impl Future<Output = Result<(u32, u32), NoReply>> {
        ready(Ok((self.count, self.activations)))
    }
}

type TallyCx = Cx<Node, TallyApi>;

impl Handle<Survey, TallyCx> for Tally {
    async fn handle(&mut self, Survey { other }: Survey, cx: &mut TallyCx) -> Result<(), NoReply> {
        let me = cx.id().clone();
        let to = GrainId::<TallyApi>::new(other);
        CallInto::<TallyApi, Read, TallyApi, Reported>::call_into(cx, &to, Read, &me, other)
            .await
            .map_err(|_| NoReply)
    }
}

impl Handle<Canvass, TallyCx> for Tally {
    async fn handle(
        &mut self,
        Canvass { other, times }: Canvass,
        cx: &mut TallyCx,
    ) -> Result<(), NoReply> {
        for _time in 0..times {
            Handle::handle(self, Survey { other }, cx).await?;
        }
        Ok(())
    }
}

impl<C> Handle<Reported, C> for Tally {
    fn handle(
        &mut self,
        Reported { tally }: Reported,
        _: &mut C,
    ) -> impl Future<Output = Result<(), NoReply>> {
        self.report = Some(tally.map_err(drop));
        self.reports += 1;
        ready(Ok(()))
    }
}

impl<C> Query<LastReport, C> for Tally {
    fn query(
        &self,
        _: LastReport,
        _: &mut C,
    ) -> impl Future<Output = Result<Option<Result<(u32, u32), ()>>, NoReply>> {
        ready(Ok(self.report))
    }
}

impl<C> Query<Reports, C> for Tally {
    fn query(&self, _: Reports, _: &mut C) -> impl Future<Output = Result<u32, NoReply>> {
        ready(Ok(self.reports))
    }
}

impl<C> Handle<Glance, C> for Tally {
    fn handle(&mut self, _: Glance, _: &mut C) -> impl Future<Output = Result<(), NoReply>> {
        ready(Ok(()))
    }
}

impl<C> Handle<Trip, C> for Tally {
    fn handle(&mut self, _: Trip, _: &mut C) -> impl Future<Output = Result<(u32, u32), NoReply>> {
        self.count += 1;
        ready(Err(NoReply))
    }
}

impl Handle<Probe, TallyCx> for Tally {
    async fn handle(&mut self, Probe { other }: Probe, cx: &mut TallyCx) -> Result<(), NoReply> {
        let me = cx.id().clone();
        let to = GrainId::<TallyApi>::new(other);
        CallInto::<TallyApi, Trip, TallyApi, Tripped>::call_into(cx, &to, Trip, &me, other)
            .await
            .map_err(|_| NoReply)
    }
}

impl<C> Handle<Tripped, C> for Tally {
    fn handle(
        &mut self,
        Tripped { tally }: Tripped,
        _: &mut C,
    ) -> impl Future<Output = Result<(), NoReply>> {
        self.report = Some(tally.map_err(drop));
        ready(Ok(()))
    }
}

impl Handle<Listen, TallyCx> for Tally {
    async fn handle(
        &mut self,
        Listen { stream }: Listen,
        cx: &mut TallyCx,
    ) -> Result<bool, NoReply> {
        let me = cx.id().clone();
        let key = *me.key();
        let subscribed =
            Subscriptions::<Chatter, TallyApi, Heard>::subscribe(cx, &stream, &me, key).await;
        Ok(subscribed.is_ok())
    }
}

impl<C> Handle<Heard, C> for Tally {
    fn handle(
        &mut self,
        Heard { item, .. }: Heard,
        _: &mut C,
    ) -> impl Future<Output = Result<(), NoReply>> {
        self.count += item;
        ready(Ok(()))
    }
}

impl Handle<Relay, TallyCx> for Tally {
    async fn handle(&mut self, Relay { other }: Relay, cx: &mut TallyCx) -> Result<(), NoReply> {
        if let Some(gate) = &cx.silo().gate {
            let (open, opened) = oneshot::channel();
            let _test_gone = gate.send(open);
            let _test_gone = opened.await;
        }
        let mut tally = cx.grain::<TallyApi>(other);
        let pending = tally.request(Read).await.map_err(|_| NoReply)?;
        self.report = Some(pending.await.map_err(|_| ()));
        Ok(())
    }
}

impl<C> Handle<Nap, C> for Tally {
    async fn handle(&mut self, Nap { millis }: Nap, _: &mut C) -> Result<(), NoReply> {
        tokio::time::sleep(Duration::from_millis(millis)).await;
        self.count += 1;
        Ok(())
    }
}

/// The directory both silos share, keyed by the silo asking.
#[teatro::interface(name = "grpc.registry", version = 1, key = Peer, placement = SiloOnly)]
pub(super) trait RegistryApi {
    #[accepts]
    #[silo_only]
    fn renew(_: Renew);
    #[accepts]
    #[silo_only]
    fn leave(_: Leave);
    #[accepts]
    #[silo_only]
    fn advertise(_: Advertise<Bytes>);
    #[accepts]
    #[silo_only]
    fn claim(_: Claim<Bytes, Peer>);
    #[accepts]
    #[silo_only]
    fn release(_: Release<Bytes>);
    #[accepts]
    #[silo_only]
    fn locate(_: Locate<Bytes, Peer>);
}

/// The grains each silo advertises and the activations each holds, with the
/// number of the claim. Every silo has an address of its own, for one run.
#[derive(Debug, Default, teatro::Dispatch)]
pub(super) struct Registry {
    advertised: Vec<(Peer, Advertise<Bytes>)>,
    claims: Vec<(Fingerprint, Bytes, Peer, ClaimNumber)>,
}

impl Grain for Registry {
    type Interface = RegistryApi;
    type Error = NoReply;
}

impl Pinned for Registry {}

impl Registry {
    fn holder(&self, interface: Fingerprint, key: &[u8]) -> Option<Peer> {
        self.claims
            .iter()
            .find(|(at, held, ..)| *at == interface && held == key)
            .map(|(_, _, holder, _)| holder.clone())
    }

    fn locate(&self, interface: Fingerprint, version: u16, key: &[u8]) -> Located<Peer> {
        if let Some(holder) = self.holder(interface, key) {
            return Located::At(holder);
        }
        let covering = self.advertised.iter().filter(|(_, advert)| {
            advert.interface == interface
                && match &advert.eligible {
                    Eligible::AnyKey => true,
                    Eligible::Key(only) => only == key,
                }
        });
        let advertisers = covering
            .map(|(peer, advert)| (advert.version, advert.hosting, advert.sharing, peer.clone()));
        pick_advertiser(advertisers, version, 0)
    }
}

impl<C> Handle<Renew, C> for Registry
where
    C: teatro::Activation<Interface = RegistryApi>,
{
    fn handle(
        &mut self,
        _: Renew,
        _: &mut C,
    ) -> impl Future<Output = Result<Result<Term, Superseded>, NoReply>> {
        ready(Ok(Ok(Term::OPENING)))
    }
}

impl<C> Handle<Leave, C> for Registry
where
    C: teatro::Activation<Interface = RegistryApi>,
{
    fn handle(&mut self, _: Leave, cx: &mut C) -> impl Future<Output = Result<(), NoReply>> {
        let asking = cx.id().key().clone();
        self.claims.retain(|(_, _, holder, _)| *holder != asking);
        self.advertised.retain(|(peer, _)| *peer != asking);
        ready(Ok(()))
    }
}

impl<C> Handle<Advertise<Bytes>, C> for Registry
where
    C: teatro::Activation<Interface = RegistryApi>,
{
    fn handle(
        &mut self,
        advert: Advertise<Bytes>,
        cx: &mut C,
    ) -> impl Future<Output = Result<(), NoReply>> {
        let asking = cx.id().key().clone();
        self.advertised.retain(|(peer, before)| {
            !(before.interface == advert.interface
                && before.eligible == advert.eligible
                && *peer == asking)
        });
        if advert.hosting != Hosting::Withdrawn {
            self.advertised.push((asking, advert));
        }
        ready(Ok(()))
    }
}

impl<C> Handle<Claim<Bytes, Peer>, C> for Registry
where
    C: teatro::Activation<Interface = RegistryApi>,
{
    fn handle(
        &mut self,
        claim: Claim<Bytes, Peer>,
        cx: &mut C,
    ) -> impl Future<Output = Result<Result<(), Claimed<Peer>>, NoReply>> {
        let asking = cx.id().key().clone();
        let held = self
            .claims
            .iter_mut()
            .find(|(at, key, ..)| *at == claim.interface && *key == claim.key);
        let outcome = match held {
            Some((_, _, holder, _)) if *holder != asking => Err(Claimed(holder.clone())),
            Some((.., number)) => {
                *number = claim.number.max(*number);
                Ok(())
            }
            None => {
                self.claims
                    .push((claim.interface, claim.key, asking, claim.number));
                Ok(())
            }
        };
        ready(Ok(outcome))
    }
}

impl<C> Handle<Release<Bytes>, C> for Registry
where
    C: teatro::Activation<Interface = RegistryApi>,
{
    fn handle(
        &mut self,
        release: Release<Bytes>,
        cx: &mut C,
    ) -> impl Future<Output = Result<(), NoReply>> {
        let asking = cx.id().key().clone();
        self.claims.retain(|(at, key, holder, number)| {
            !(*at == release.interface
                && *key == release.key
                && *holder == asking
                && *number <= release.number)
        });
        ready(Ok(()))
    }
}

impl<C> Handle<Locate<Bytes, Peer>, C> for Registry
where
    C: teatro::Activation<Interface = RegistryApi>,
{
    fn handle(
        &mut self,
        locate: Locate<Bytes, Peer>,
        _: &mut C,
    ) -> impl Future<Output = Result<Located<Peer>, NoReply>> {
        ready(Ok(self.locate(
            locate.interface,
            locate.version,
            &locate.key,
        )))
    }
}

/// A silo's view of the shared registry: it asks as the silo `me`.
#[derive(Debug, teatro::Dispatch)]
#[dispatch(writes)]
pub(super) struct View {
    pub(super) me: Peer,
}

impl Grain for View {
    type Interface = DirectoryApi<Bytes, Peer>;
    type Error = NoReply;
}

impl Pinned for View {}

impl<C> Handle<Renew, C> for View
where
    C: OnSilo<RegistryApi, Renew>,
{
    fn handle(
        &mut self,
        msg: Renew,
        cx: &mut C,
    ) -> impl Future<Output = Result<<Renew as Message>::Reply, NoReply>> {
        let me = self.me.clone();
        async move { Ok(OnSilo::<RegistryApi, _>::call_on_silo(cx, &me, msg).await?) }
    }
}

impl<C> Handle<Leave, C> for View
where
    C: OnSilo<RegistryApi, Leave>,
{
    fn handle(&mut self, msg: Leave, cx: &mut C) -> impl Future<Output = Result<(), NoReply>> {
        let me = self.me.clone();
        async move { Ok(OnSilo::<RegistryApi, _>::call_on_silo(cx, &me, msg).await?) }
    }
}

impl<C> Handle<Advertise<Bytes>, C> for View
where
    C: OnSilo<RegistryApi, Advertise<Bytes>>,
{
    fn handle(
        &mut self,
        msg: Advertise<Bytes>,
        cx: &mut C,
    ) -> impl Future<Output = Result<<Advertise<Bytes> as Message>::Reply, NoReply>> {
        let me = self.me.clone();
        async move { Ok(OnSilo::<RegistryApi, _>::call_on_silo(cx, &me, msg).await?) }
    }
}

impl<C> Handle<Claim<Bytes, Peer>, C> for View
where
    C: OnSilo<RegistryApi, Claim<Bytes, Peer>>,
{
    fn handle(
        &mut self,
        msg: Claim<Bytes, Peer>,
        cx: &mut C,
    ) -> impl Future<Output = Result<<Claim<Bytes, Peer> as Message>::Reply, NoReply>> {
        let me = self.me.clone();
        async move { Ok(OnSilo::<RegistryApi, _>::call_on_silo(cx, &me, msg).await?) }
    }
}

impl<C> Handle<Release<Bytes>, C> for View
where
    C: OnSilo<RegistryApi, Release<Bytes>>,
{
    fn handle(
        &mut self,
        msg: Release<Bytes>,
        cx: &mut C,
    ) -> impl Future<Output = Result<<Release<Bytes> as Message>::Reply, NoReply>> {
        let me = self.me.clone();
        async move { Ok(OnSilo::<RegistryApi, _>::call_on_silo(cx, &me, msg).await?) }
    }
}

impl<C> Handle<Locate<Bytes, Peer>, C> for View
where
    C: OnSilo<RegistryApi, Locate<Bytes, Peer>>,
{
    fn handle(
        &mut self,
        msg: Locate<Bytes, Peer>,
        cx: &mut C,
    ) -> impl Future<Output = Result<<Locate<Bytes, Peer> as Message>::Reply, NoReply>> {
        let me = self.me.clone();
        async move { Ok(OnSilo::<RegistryApi, _>::call_on_silo(cx, &me, msg).await?) }
    }
}

/// What the silos carry across their gRPC links.
pub(super) enum Grpc {}

impl Cluster for Grpc {
    type Codec = Postcard;
    type Buffer = Bytes;
    type Peer = Peer;
}

/// A silo reached over gRPC.
pub(super) struct Node {
    binding: Tokio,
    gate: Option<UnboundedSender<oneshot::Sender<()>>>,
    config: SiloConfig,
    spawner: Host<SpawnApi<SendTask>, Self>,
    tallies: Host<TallyApi, Self, <Tally as Interfaces>::Mailbox>,
    store: Host<StoreApi<Tally>, Self>,
    chatter: Host<TopicApi<Chatter>, Self>,
    chatter_streams: Host<StreamApi<Chatter>, Self>,
    chatter_store: Host<StoreApi<Stream<Chatter>>, Self>,
    chatter_fanout: Host<FanoutApi<Chatter>, Self>,
    chatter_subscribers: Host<SubscribersApi<Chatter, TallyApi, Heard>, Self>,
    chatter_subscriber_store: Host<StoreApi<Subscribers<Chatter, TallyApi, Heard>>, Self>,
    registry: Host<RegistryApi, Self>,
    links: Option<Host<LinkApi<Bytes, Peer>, Self>>,
    lost: Option<UnboundedSender<Undeliverable<Peer>>>,
    network: Option<Network<Self>>,
}

impl Route<LinkApi<Bytes, Peer>> for Node {
    type Mail = <LinkApi<Bytes, Peer> as GrainInterface>::Request;
    type Implements = Also<LinkApi<Bytes, Peer>, Infallible>;

    fn mail(request: Also<Self::Mail, Infallible>) -> Self::Mail {
        match request {
            Also::Here(request) => request,
            Also::There(never) => match never {},
        }
    }

    fn unmail(mail: Self::Mail) -> Also<Self::Mail, Infallible> {
        Also::Here(mail)
    }

    fn host(&self) -> &Host<LinkApi<Bytes, Peer>, Self> {
        self.links.as_ref().unwrap()
    }
}

impl Silo for Node {
    type Binding = Tokio;
    type Flavor = Shared;
    type Cluster = Grpc;

    fn binding(&self) -> &Tokio {
        &self.binding
    }

    fn config(&self) -> &SiloConfig {
        &self.config
    }

    fn network(&self) -> Option<&Network<Self>> {
        self.network.as_ref()
    }

    /// Tell the test of a frame the silo reports undelivered.
    fn undelivered(silo: &SiloHandle<Self>, undeliverable: &Undeliverable<Peer>) {
        if let Some(lost) = &silo.lost {
            let _test_gone = lost.send(undeliverable.clone());
        }
    }
}

teatro_silo::routes!(Node {
    SpawnApi<SendTask> => spawner,
    TallyApi => tallies as Tally,
    StoreApi<Tally> => store,
    TopicApi<Chatter> => chatter,
    StreamApi<Chatter> => chatter_streams,
    StoreApi<Stream<Chatter>> => chatter_store,
    FanoutApi<Chatter> => chatter_fanout,
    SubscribersApi<Chatter, TallyApi, Heard> => chatter_subscribers,
    StoreApi<Subscribers<Chatter, TallyApi, Heard>> => chatter_subscriber_store,
    RegistryApi => registry,
});
teatro_silo::tasks!(Node {
    pinned Registry,
    pinned TonicLink,
    pinned View,
    virtual Tally,
});

const RESPONSE_TIMEOUT: Duration = Duration::from_secs(5);

/// The response timeout of a silo whose test waits for it to pass.
const HASTY: Duration = Duration::from_secs(1);

/// What a silo of [`build_as`] may do its own way.
pub(super) struct Setup {
    pub(super) tally_host: HostConfig,
    pub(super) cluster: ClusterConfig,
    pub(super) response_timeout: Duration,
    /// Where each [`Relay`] asks the test to let it go on.
    pub(super) gate: Option<UnboundedSender<oneshot::Sender<()>>>,
}

impl Default for Setup {
    fn default() -> Self {
        Self {
            tally_host: HostConfig::default(),
            cluster: ClusterConfig::default(),
            response_timeout: RESPONSE_TIMEOUT,
            gate: None,
        }
    }
}

pub(super) fn localhost() -> TonicConfig {
    TonicConfig::builder()
        .bind(SocketAddr::from(([127, 0, 0, 1], 0)))
        .build()
}

pub(super) fn listener() -> Listener {
    Listener::bind(&localhost(), teatro_tokio::seed().unwrap()).unwrap()
}

/// A silo known to its cluster as `me`, not yet started, sharing the store
/// and registry of `shared` when given.
fn node(me: Peer, hosts: bool, shared: Option<&Node>) -> (Node, Boot<Node>) {
    node_with(me, hosts, shared, &localhost())
}

/// [`node`], linked to its peers as `settings` say.
fn node_with(
    me: Peer,
    hosts: bool,
    shared: Option<&Node>,
    settings: &TonicConfig,
) -> (Node, Boot<Node>) {
    build(me, hosts, shared, settings, None)
}

/// [`node`], telling `lost` of every frame it reports undelivered.
fn reporting(me: Peer, lost: UnboundedSender<Undeliverable<Peer>>) -> (Node, Boot<Node>) {
    build(me, false, None, &localhost(), Some(lost))
}

/// A [`node`] that hosts nothing and gives up after [`HASTY`], with a pause
/// before a retry that fits several times in that.
fn hasty(me: Peer) -> (Node, Boot<Node>) {
    let setup = Setup {
        cluster: ClusterConfig::builder().fenced_retry(HASTY / 5).build(),
        response_timeout: HASTY,
        ..Setup::default()
    };
    build_as(me, false, None, &localhost(), None, setup)
}

fn build(
    me: Peer,
    hosts: bool,
    shared: Option<&Node>,
    settings: &TonicConfig,
    lost: Option<UnboundedSender<Undeliverable<Peer>>>,
) -> (Node, Boot<Node>) {
    build_with(
        me,
        hosts,
        shared,
        settings,
        lost,
        HostConfig::default(),
        ClusterConfig::default(),
    )
}

/// [`build`], hosting tallies as `tally_host` says and joining the cluster
/// as `cluster` says.
fn build_with(
    me: Peer,
    hosts: bool,
    shared: Option<&Node>,
    settings: &TonicConfig,
    lost: Option<UnboundedSender<Undeliverable<Peer>>>,
    tally_host: HostConfig,
    cluster: ClusterConfig,
) -> (Node, Boot<Node>) {
    let setup = Setup {
        tally_host,
        cluster,
        ..Setup::default()
    };
    build_as(me, hosts, shared, settings, lost, setup)
}

/// [`build_with`], as `setup` says.
pub(super) fn build_as(
    me: Peer,
    hosts: bool,
    shared: Option<&Node>,
    settings: &TonicConfig,
    lost: Option<UnboundedSender<Undeliverable<Peer>>>,
    setup: Setup,
) -> (Node, Boot<Node>) {
    let Setup {
        tally_host,
        cluster,
        response_timeout,
        gate,
    } = setup;
    let mut boot = Boot::new();
    let config = HostConfig::default;
    let store = shared
        .and_then(|other| other.store.share())
        .unwrap_or_else(|| shared::pin_all(&mut boot, config(), MemoryStore::<Tally>::default()));
    let registry = shared
        .and_then(|other| other.registry.share())
        .unwrap_or_else(|| shared::pin_all(&mut boot, config(), Registry::default()));
    let chatter_store = shared
        .and_then(|other| other.chatter_store.share())
        .unwrap_or_else(|| {
            shared::pin_all(
                &mut boot,
                config(),
                MemoryStore::<Stream<Chatter>>::default(),
            )
        });
    let chatter_subscriber_store = shared
        .and_then(|other| other.chatter_subscriber_store.share())
        .unwrap_or_else(|| {
            shared::pin_all(
                &mut boot,
                config(),
                MemoryStore::<Subscribers<Chatter, TallyApi, Heard>>::default(),
            )
        });
    let links = shared::pin_all(&mut boot, config(), TonicLink::new(me.clone(), settings));
    let link_host = links.share();
    let directory = shared::pin_all(&mut boot, config(), View { me: me.clone() });
    let (tallies, chatter_subscribers, chatter_fanout) = if hosts {
        (
            shared::host_virtual::<Tally, _>(&mut boot, tally_host),
            shared::host_virtual::<Subscribers<Chatter, TallyApi, Heard>, _>(&mut boot, config()),
            Fanout::<Chatter, Node, Shared>::default().knowing::<TallyApi, Heard>(),
        )
    } else {
        (
            shared::host_remote::<TallyApi, _>(&mut boot, tally_host),
            shared::host_remote(&mut boot, config()),
            Fanout::<Chatter, Node, Shared>::default(),
        )
    };
    let joining = Joining {
        me,
        codec: Postcard,
        seed: teatro_tokio::seed().unwrap(),
        config: cluster,
        links,
        directory,
    };
    let network = shared::network(&mut boot, joining);
    let silo = Node {
        binding: Tokio::new(tokio::runtime::Handle::current()),
        gate,
        config: SiloConfig::builder()
            .response_timeout(response_timeout)
            .build(),
        spawner: shared::spawner(&mut boot, config()),
        tallies,
        store,
        chatter: shared::pin_all(&mut boot, config(), Publisher::<Chatter>::default()),
        chatter_streams: shared::host_virtual::<Stream<Chatter>, _>(&mut boot, config()),
        chatter_store,
        chatter_fanout: shared::pin_all(&mut boot, config(), chatter_fanout),
        chatter_subscribers,
        chatter_subscriber_store,
        registry,
        links: link_host,
        lost,
        network: Some(network),
    };
    (silo, boot)
}

/// Start `silo` and serve its frames over gRPC.
pub(super) fn serve(silo: Node, boot: Boot<Node>, listener: Listener) -> Running<Node> {
    let running = boot.start(silo).unwrap();
    tokio::spawn(listener.serve(running.handle(), core::future::pending()));
    running
}

/// Two silos serving each other; `left_hosts` and `right_hosts` say which
/// host tallies.
fn pair(left_hosts: bool, right_hosts: bool) -> (Client<Node>, Client<Node>) {
    let (left_ear, right_ear) = (listener(), listener());
    let (left, left_boot) = node(left_ear.me().clone(), left_hosts, None);
    let (right, right_boot) = node(right_ear.me().clone(), right_hosts, Some(&left));
    let left_running = serve(left, left_boot, left_ear);
    let right_running = serve(right, right_boot, right_ear);
    (left_running.client(), right_running.client())
}

pub(super) async fn ask<M>(client: &Client<Node>, key: u32, msg: M) -> Result<M::Reply, CallError>
where
    M: Message<Reply: Send + Serialize + DeserializeOwned> + Serialize + Send,
    TallyApi: Accepts<M> + Decodes<M>,
{
    let awaiting = client
        .request(&GrainId::<TallyApi>::new(key), msg)
        .await
        .map_err(|_| CallError::Refused(Refusal::Other))?;
    awaiting.reply().await
}

/// Whether the registry learnt of a silo hosting tallies in time.
async fn advertised(client: &Client<Node>, asking: &Peer) -> bool {
    let mut buf = [0; 8];
    let written = Encode::<u32>::encode(&Postcard, &0, &mut buf).unwrap();
    let key = Bytes::copy_from_slice(&buf[..written]);
    for _ in 0..200 {
        let locate = Locate::new(Fingerprint::interface::<TallyApi>(), 1, key.clone());
        let found = match client
            .request(&GrainId::<RegistryApi>::new(asking.clone()), locate)
            .await
        {
            Ok(awaiting) => awaiting.reply().await,
            Err(_) => Err(CallError::Refused(Refusal::Other)),
        };
        if matches!(found, Ok(Located::At(_))) {
            return true;
        }
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
    false
}

pub(super) fn anyone() -> Peer {
    Peer {
        endpoint: "test".to_owned(),
        incarnation: 0,
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn calls_reach_grains_on_other_silos() {
    let (left, right) = pair(false, true);
    assert!(
        advertised(&left, &anyone()).await,
        "no silo advertised tallies"
    );
    assert_eq!(ask(&left, 7, Bump { by: 2 }).await, Ok(2));
    assert_eq!(ask(&left, 7, Bump { by: 3 }).await, Ok(5));
    assert_eq!(ask(&right, 7, Read).await, Ok((5, 1)));
    assert_eq!(ask(&left, 7, Read).await, Ok((5, 1)));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn one_way_messages_reach_other_silos() {
    let (left, right) = pair(false, true);
    assert!(
        advertised(&left, &anyone()).await,
        "no silo advertised tallies"
    );
    let sent = left
        .post(&GrainId::<TallyApi>::new(8), Bump { by: 3 })
        .await;
    assert!(sent.is_ok(), "the message was not delivered");
    assert!(eventually(|| async { ask(&right, 8, Read).await == Ok((3, 1)) }).await);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn grains_have_one_activation_across_silos() {
    let (left, right) = pair(true, true);
    assert!(
        advertised(&left, &anyone()).await,
        "no silo advertised tallies"
    );
    for key in 0..16 {
        let (from_left, from_right) = tokio::join!(
            ask(&left, key, Bump { by: 1 }),
            ask(&right, key, Bump { by: 1 })
        );
        assert!(
            from_left.is_ok() && from_right.is_ok(),
            "{from_left:?} {from_right:?}"
        );
        assert_eq!(ask(&left, key, Read).await, Ok((2, 1)));
        assert_eq!(ask(&right, key, Read).await, Ok((2, 1)));
    }
}

/// Replies sent to an earlier incarnation of a silo, under every
/// correlation id its present incarnation may be awaiting, are refused by
/// its listener: the call it awaits gets its own reply, once its grain
/// answers, and no stale one before.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn replies_for_an_earlier_incarnation_never_answer_a_call() {
    let (left_ear, right_ear) = (listener(), listener());
    let mut earlier = left_ear.me().clone();
    earlier.incarnation = earlier.incarnation.wrapping_add(1);
    let (left, left_boot) = node(left_ear.me().clone(), false, None);
    let (right, right_boot) = node(right_ear.me().clone(), true, Some(&left));
    let left_running = serve(left, left_boot, left_ear);
    let right_running = serve(right, right_boot, right_ear);
    let (left, right) = (&left_running.client(), &right_running.client());
    assert!(
        advertised(left, &anyone()).await,
        "no silo advertised tallies"
    );
    let stale = async {
        tokio::time::sleep(Duration::from_millis(100)).await;
        let link = GrainId::<LinkApi<Bytes, Peer>>::new(earlier);
        for id in 0..64 {
            let frame = Frame {
                header: Header {
                    interface: Fingerprint::interface::<TallyApi>(),
                    version: TallyApi::VERSION,
                    message: Fingerprint::message::<Nap>(),
                    kind: Kind::Reply(id),
                    ttl: None,
                    waits: None,
                    leave: None,
                    hops: 0,
                    trace: None,
                },
                key: Bytes::new(),
                payload: Bytes::new(),
                continuation: None,
                peer: None,
                id: None,
            };
            let taken = right
                .request(&link, Transmit(frame))
                .await
                .unwrap()
                .reply()
                .await;
            assert_eq!(taken, Ok(Ok(())), "the link refused stale reply {id}");
        }
    };
    let asked = Instant::now();
    let (napped, ()) = tokio::join!(ask(left, 3, Nap { millis: 500 }), stale);
    assert_eq!(napped, Ok(()));
    assert!(
        asked.elapsed() >= Duration::from_millis(400),
        "a stale reply answered the call after {:?}",
        asked.elapsed()
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn frames_for_an_earlier_incarnation_are_refused() {
    let (left_ear, right_ear) = (listener(), listener());
    let mut earlier = right_ear.me().clone();
    earlier.incarnation = earlier.incarnation.wrapping_add(1);
    let (left, left_boot) = hasty(left_ear.me().clone());
    let (right, right_boot) = node(earlier, true, Some(&left));
    let left_running = serve(left, left_boot, left_ear);
    let right_running = serve(right, right_boot, right_ear);
    let (left, right) = (&left_running.client(), &right_running.client());
    assert!(
        advertised(right, &anyone()).await,
        "no silo advertised tallies"
    );
    let failed = ask(left, 3, Bump { by: 1 }).await;
    assert!(
        matches!(failed, Err(CallError::Refused(_) | CallError::NoReply)),
        "{failed:?}"
    );
    assert_eq!(ask(right, 3, Read).await, Ok((0, 1)));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn outcomes_cross_silos() {
    let (left, right) = pair(true, true);
    assert_eq!(ask(&left, 21, Bump { by: 1 }).await, Ok(1));
    assert_eq!(ask(&right, 22, Bump { by: 5 }).await, Ok(5));
    assert_eq!(ask(&left, 21, Survey { other: 22 }).await, Ok(()));
    assert!(
        eventually(|| async { ask(&left, 21, LastReport).await == Ok(Some(Ok((5, 1)))) }).await,
        "{:?}",
        ask(&left, 21, LastReport).await
    );
    assert_eq!(ask(&left, 21, Read).await, Ok((1, 1)));
    assert_eq!(ask(&right, 22, Read).await, Ok((5, 1)));
}

/// The silo the registry says holds tally `key`.
async fn holder(client: &Client<Node>, key: u32) -> Option<Peer> {
    let mut buf = [0; 8];
    let written = Encode::<u32>::encode(&Postcard, &key, &mut buf).unwrap();
    let key = Bytes::copy_from_slice(&buf[..written]);
    let locate = Locate::new(Fingerprint::interface::<TallyApi>(), TallyApi::VERSION, key);
    let found = client
        .request(&GrainId::<RegistryApi>::new(anyone()), locate)
        .await
        .ok()?;
    match found.reply().await {
        Ok(Located::At(holder)) => Some(holder),
        Ok(Located::Among(_) | Located::Draining | Located::Nowhere) | Err(_) => None,
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn failed_outcomes_cross_silos() {
    let (left_ear, right_ear) = (listener(), listener());
    let (here, there) = (left_ear.me().clone(), right_ear.me().clone());
    let (left, left_boot) = node(here.clone(), true, None);
    let (right, right_boot) = node(there.clone(), true, Some(&left));
    let left_running = serve(left, left_boot, left_ear);
    let right_running = serve(right, right_boot, right_ear);
    let (left, right) = (&left_running.client(), &right_running.client());
    assert_eq!(ask(left, 23, Bump { by: 1 }).await, Ok(1));
    assert_eq!(ask(right, 24, Bump { by: 5 }).await, Ok(5));
    assert_eq!(holder(left, 23).await, Some(here));
    assert_eq!(holder(left, 24).await, Some(there));
    let asked = Instant::now();
    assert_eq!(ask(left, 23, Probe { other: 24 }).await, Ok(()));
    assert!(
        eventually(|| async { ask(left, 23, LastReport).await == Ok(Some(Err(()))) }).await,
        "{:?}",
        ask(left, 23, LastReport).await
    );
    assert!(
        asked.elapsed() < RESPONSE_TIMEOUT / 2,
        "{:?}",
        asked.elapsed()
    );
    assert_eq!(ask(right, 24, Read).await, Ok((6, 1)));
    assert_eq!(ask(left, 23, Read).await, Ok((1, 1)));
}

async fn say(client: &Client<Node>, stream: u32, item: u32) {
    let said = client
        .request(&GrainId::<TopicApi<Chatter>>::new(stream), Publish(item))
        .await
        .unwrap();
    assert_eq!(said.reply().await, Ok(()));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn subscribers_hear_items_from_other_silos() {
    let (left, right) = pair(true, true);
    assert_eq!(ask(&left, 47, Listen { stream: 11 }).await, Ok(true));
    assert_eq!(ask(&right, 48, Listen { stream: 11 }).await, Ok(true));
    say(&right, 11, 4).await;
    say(&left, 11, 1).await;
    let counts = || async { (ask(&left, 47, Read).await, ask(&right, 48, Read).await) };
    assert!(
        eventually(|| async { counts().await == (Ok((5, 1)), Ok((5, 1))) }).await,
        "{:?}",
        counts().await
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn items_reach_subscribers_their_stream_does_not_know() {
    let (left, right) = pair(false, true);
    assert!(
        advertised(&left, &anyone()).await,
        "no silo advertised tallies"
    );
    say(&left, 12, 1).await;
    assert_eq!(ask(&right, 49, Listen { stream: 12 }).await, Ok(true));
    say(&left, 12, 2).await;
    say(&right, 12, 4).await;
    assert!(
        eventually(|| async { ask(&right, 49, Read).await == Ok((6, 1)) }).await,
        "{:?}",
        ask(&right, 49, Read).await
    );
}

/// Make the registry forget that `silo` advertises or holds tally `key`.
async fn forget(client: &Client<Node>, silo: &Peer, key: u32) {
    let mut buf = [0; 8];
    let written = Encode::<u32>::encode(&Postcard, &key, &mut buf).unwrap();
    let interface = Fingerprint::interface::<TallyApi>();
    let registry = GrainId::<RegistryApi>::new(silo.clone());
    let release = Release {
        interface,
        key: Bytes::copy_from_slice(&buf[..written]),
        number: ClaimNumber(u64::MAX),
    };
    let released = client.request(&registry, release).await.unwrap();
    assert!(released.reply().await.is_ok());
    let withdraw = Advertise {
        interface,
        version: TallyApi::VERSION,
        eligible: Eligible::AnyKey,
        hosting: Hosting::Withdrawn,
        sharing: Sharing::One,
    };
    let withdrawn = client.request(&registry, withdraw).await.unwrap();
    assert!(withdrawn.reply().await.is_ok());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn one_way_messages_follow_grains_whose_silo_went_away() {
    let (left_ear, right_ear) = (listener(), listener());
    let gone = right_ear.me().clone();
    let (left, left_boot) = node(left_ear.me().clone(), true, None);
    let (right, right_boot) = node(gone.clone(), true, Some(&left));
    let left_running = serve(left, left_boot, left_ear);
    let right_running = right_boot.start(right).unwrap();
    let (stop, stopped) = oneshot::channel::<()>();
    let server = tokio::spawn(right_ear.serve(right_running.handle(), async {
        let _stopped = stopped.await;
    }));
    let (left, right) = (&left_running.client(), &right_running.client());
    assert!(
        advertised(left, &anyone()).await,
        "no silo advertised tallies"
    );
    assert_eq!(ask(right, 4, Bump { by: 1 }).await, Ok(1));
    assert_eq!(ask(left, 4, Read).await, Ok((1, 1)));
    stop.send(()).unwrap();
    server.await.unwrap().unwrap();
    forget(left, &gone, 4).await;
    let sent = left
        .post(&GrainId::<TallyApi>::new(4), Bump { by: 3 })
        .await;
    assert!(sent.is_ok(), "the message was refused");
    assert!(
        eventually(|| async { ask(left, 4, Read).await == Ok((4, 2)) }).await,
        "{:?}",
        ask(left, 4, Read).await
    );
}

async fn health(address: &str, service: &str) -> Option<ServingStatus> {
    let channel = Endpoint::from_shared(address.to_owned())
        .unwrap()
        .connect()
        .await
        .ok()?;
    let checked = HealthClient::new(channel)
        .check(HealthCheckRequest {
            service: service.to_owned(),
        })
        .await
        .ok()?;
    Some(checked.into_inner().status())
}

/// A silo whose server runs beside it, and a watch on the health of `service`,
/// which is served.
async fn watched(service: &str) -> (Running<Node>, Streaming<HealthCheckResponse>) {
    let ear = listener();
    ear.health()
        .set_service_status("mine", tonic_health::ServingStatus::Serving)
        .await;
    let address = format!("http://{}", ear.local_addr().unwrap());
    let (silo, mut boot) = node(ear.me().clone(), true, None);
    shared::accompany(&mut boot, ear);
    let running = boot.start(silo).unwrap();
    let channel = Endpoint::from_shared(address).unwrap();
    let asked = HealthCheckRequest {
        service: service.to_owned(),
    };
    let watching = HealthClient::new(channel.connect().await.unwrap())
        .watch(asked)
        .await;
    let mut watch = watching.unwrap().into_inner();
    let told = watch.message().await.unwrap().unwrap();
    assert_eq!(told.status(), ServingStatus::Serving);
    (running, watch)
}

/// A stop drops a listener that its cut-short drain never asked to end.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn watches_end_when_a_listener_is_dropped_unasked() {
    let (running, mut watch) = watched("").await;
    running.handle().binding().end().await;
    let ended = async {
        while watch.message().await?.is_some() {}
        Ok::<_, tonic::Status>(())
    };
    let ended = tokio::time::timeout(RESPONSE_TIMEOUT, ended).await;
    assert!(matches!(ended, Ok(Ok(()))), "{ended:?}");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn clients_that_watch_the_health_of_a_silo_hear_of_its_drain_and_do_not_hold_it_up() {
    for service in ["", "teatro.link.v1.Link"] {
        let (running, mut watch) = watched(service).await;
        assert!(running.drain(DrainConfig::default()).await.is_clean());
        let told = watch.message().await.unwrap().unwrap();
        assert_eq!(told.status(), ServingStatus::NotServing);
        assert!(
            watch.message().await.unwrap().is_none(),
            "the watch goes on"
        );
    }
}

/// Only the user knows what a service of theirs has left to tell.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn clients_that_watch_a_service_of_the_users_hold_a_drain_up_until_its_window_ends() {
    let (running, watch) = watched("mine").await;
    let window = DrainConfig::builder()
        .window(Some(Duration::from_millis(500)))
        .build();
    assert!(running.drain(window).await.cut_short);
    drop(watch);
    assert!(running.drain(DrainConfig::default()).await.is_clean());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn drained_silos_report_not_serving() {
    let ear = listener();
    let address = format!("http://{}", ear.local_addr().unwrap());
    let (silo, mut boot) = node(ear.me().clone(), true, None);
    ear.report_drains(&mut boot);
    let running = serve(silo, boot, ear);
    let link = "teatro.link.v1.Link";
    assert!(
        eventually(|| async { health(&address, link).await == Some(ServingStatus::Serving) }).await
    );
    assert_eq!(health(&address, "").await, Some(ServingStatus::Serving));
    assert!(running.drain(DrainConfig::default()).await.is_clean());
    assert_eq!(health(&address, "").await, Some(ServingStatus::NotServing));
    assert_eq!(
        health(&address, link).await,
        Some(ServingStatus::NotServing)
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn calls_to_unreachable_silos_wait_until_their_time_ran_out() {
    let (left_ear, right_ear) = (listener(), listener());
    let (left, left_boot) = hasty(left_ear.me().clone());
    let (right, right_boot) = node(right_ear.me().clone(), true, Some(&left));
    drop(right_ear);
    let left_running = serve(left, left_boot, left_ear);
    let right_running = right_boot.start(right).unwrap();
    let (left, right) = (&left_running.client(), &right_running.client());
    assert!(
        advertised(right, &anyone()).await,
        "no silo advertised tallies"
    );
    let asked = Instant::now();
    let failed = ask(left, 3, Bump { by: 1 }).await;
    assert!(
        matches!(failed, Err(CallError::Refused(_) | CallError::NoReply)),
        "{failed:?}"
    );
    assert!(asked.elapsed() >= HASTY / 2, "{:?}", asked.elapsed());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn frames_links_could_not_carry_are_reported() {
    let (ear, gone) = (listener(), listener());
    let (tx, mut rx) = unbounded_channel();
    let (silo, boot) = reporting(ear.me().clone(), tx);
    let dead = gone.me().clone();
    drop(gone);
    let running = serve(silo, boot, ear);
    let header = Header {
        interface: Fingerprint::interface::<TallyApi>(),
        version: TallyApi::VERSION,
        message: Fingerprint::message::<Bump>(),
        kind: Kind::Reply(7),
        ttl: None,
        waits: None,
        leave: None,
        hops: 0,
        trace: None,
    };
    let frame = Frame {
        header,
        key: Bytes::new(),
        payload: Bytes::new(),
        continuation: None,
        peer: None,
        id: None,
    };
    let link = GrainId::<LinkApi<Bytes, Peer>>::new(dead);
    let taken = running
        .client()
        .request(&link, Transmit(frame))
        .await
        .unwrap()
        .reply()
        .await;
    assert_eq!(taken, Ok(Ok(())));
    let lost = tokio::time::timeout(RESPONSE_TIMEOUT, rx.recv())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(lost.header, header);
    assert_eq!(lost.loss, Loss::Lost);
    assert_eq!(
        lost.origin.as_ref(),
        Some(running.handle().network.as_ref().unwrap().me())
    );
}

/// One-way messages posted at once in [`burst`], more than the link, the
/// ingress and the tally's mailbox hold together.
const POSTS: u32 = 24;

/// How long the tally takes over each message of a [`burst`].
const NAP: u64 = 25;

/// How a burst of one-way messages to a slow tally fared.
#[derive(Debug)]
struct Burst {
    delivered: u32,
    handed_back: u32,
    lost: Vec<Loss>,
    longest_post: Duration,
}

/// Post [`POSTS`] naps at once from `sender` to tally `key`, which
/// `receiver` hosts, and wait until each arrived, came back or was reported
/// on `lost`.
async fn burst(
    sender: &Client<Node>,
    receiver: &Client<Node>,
    key: u32,
    lost: &mut tokio::sync::mpsc::UnboundedReceiver<Undeliverable<Peer>>,
) -> Burst {
    let to = GrainId::<TallyApi>::new(key);
    let posts = futures_util::future::join_all((0..POSTS).map(|_| {
        let to = to.clone();
        async move {
            let posted = Instant::now();
            let sent = sender.post(&to, Nap { millis: NAP }).await;
            (sent.is_ok(), posted.elapsed())
        }
    }))
    .await;
    let handed_back = u32::try_from(posts.iter().filter(|(sent, _)| !sent).count()).unwrap();
    let longest_post = posts.iter().map(|&(_, waited)| waited).max().unwrap();
    let mut losses = Vec::new();
    let settled = Instant::now();
    let mut delivered = 0;
    while settled.elapsed() < Duration::from_secs(15) {
        while let Ok(undeliverable) = lost.try_recv() {
            losses.push(undeliverable.loss);
        }
        delivered = ask(receiver, key, Read).await.map_or(0, |(count, _)| count);
        let accounted = delivered + handed_back + u32::try_from(losses.len()).unwrap();
        if accounted >= POSTS {
            break;
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    tokio::time::sleep(Duration::from_millis(200)).await;
    while let Ok(undeliverable) = lost.try_recv() {
        losses.push(undeliverable.loss);
    }
    Burst {
        delivered,
        handed_back,
        lost: losses,
        longest_post,
    }
}

/// A cluster whose silos send two requests to a peer at once.
fn narrow() -> ClusterConfig {
    ClusterConfig::builder()
        .in_flight(teatro_silo::Capacity::from_const(2))
        .build()
}

/// Tallies that hold two requests at most.
fn tight() -> HostConfig {
    HostConfig::builder()
        .mailbox(teatro_silo::Capacity::from_const(2))
        .build()
}

/// A sender on the tally's own silo waits for room, and every message
/// arrives: the reference the remote case must match.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn senders_on_the_silo_wait_for_slow_grains() {
    let (tx, mut rx) = unbounded_channel();
    let ear = listener();
    let (silo, boot) = build_with(
        ear.me().clone(),
        true,
        None,
        &localhost(),
        Some(tx),
        tight(),
        narrow(),
    );
    let running = serve(silo, boot, ear);
    let only = &running.client();
    let burst = burst(only, only, 1, &mut rx).await;
    eprintln!("on the silo: {burst:?}");
    assert_eq!(burst.delivered, POSTS, "{burst:?}");
    assert_eq!(burst.handed_back, 0, "{burst:?}");
    assert!(burst.lost.is_empty(), "{burst:?}");
    assert!(
        burst.longest_post >= Duration::from_millis(NAP),
        "{burst:?}"
    );
}

/// A sender on another silo than the tally's waits for room as one on it
/// does, and every message arrives.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn remote_senders_wait_for_slow_grains() {
    let (tx, mut rx) = unbounded_channel();
    let (left_ear, right_ear) = (listener(), listener());
    let (left, left_boot) = build_with(
        left_ear.me().clone(),
        false,
        None,
        &localhost(),
        Some(tx.clone()),
        HostConfig::default(),
        narrow(),
    );
    let (right, right_boot) = build_with(
        right_ear.me().clone(),
        true,
        Some(&left),
        &localhost(),
        Some(tx),
        tight(),
        narrow(),
    );
    let left_running = serve(left, left_boot, left_ear);
    let right_running = serve(right, right_boot, right_ear);
    let (left, right) = (&left_running.client(), &right_running.client());
    assert!(
        advertised(left, &anyone()).await,
        "no silo advertised tallies"
    );
    let burst = burst(left, right, 1, &mut rx).await;
    eprintln!("remote: {burst:?}");
    assert_eq!(burst.delivered, POSTS, "{burst:?}");
    assert_eq!(burst.handed_back, 0, "{burst:?}");
    assert!(burst.lost.is_empty(), "{burst:?}");
    assert!(
        burst.longest_post >= Duration::from_millis(NAP),
        "{burst:?}"
    );
}

/// A call to a tally on another silo that has no room for it until the
/// response timeout passed is refused then, and never handled; one whose turn
/// outlasts that timeout got no reply.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn calls_a_full_grain_refused_are_told_apart_from_no_reply() {
    let (left_ear, right_ear) = (listener(), listener());
    let (left, left_boot) = hasty(left_ear.me().clone());
    let (right, right_boot) = build_with(
        right_ear.me().clone(),
        true,
        Some(&left),
        &localhost(),
        None,
        tight(),
        ClusterConfig::default(),
    );
    let left_running = serve(left, left_boot, left_ear);
    let right_running = serve(right, right_boot, right_ear);
    let (left, right) = (&left_running.client(), &right_running.client());
    assert!(
        advertised(right, &anyone()).await,
        "no silo advertised tallies"
    );
    let nap = u64::try_from(HASTY.as_millis()).unwrap() + 2_000;
    let napper = left.clone();
    let napping = tokio::spawn(async move { ask(&napper, 1, Nap { millis: nap }).await });
    tokio::time::sleep(Duration::from_millis(500)).await;
    let to = GrainId::<TallyApi>::new(1);
    for _ in 0..2 {
        assert!(right.post(&to, Bump { by: 1 }).await.is_ok());
    }
    let asked = Instant::now();
    let full = CallError::Refused(Refusal::Full);
    assert_eq!(ask(left, 1, Bump { by: 10 }).await, Err(full));
    assert!(asked.elapsed() > HASTY / 2, "{:?}", asked.elapsed());
    assert_eq!(napping.await.unwrap(), Err(CallError::NoReply));
    let handled = || async { ask(right, 1, Read).await.map(|(count, _)| count) };
    assert!(eventually(|| async { handled().await == Ok(3) }).await);
    tokio::time::sleep(Duration::from_millis(200)).await;
    assert_eq!(handled().await, Ok(3), "the refused call was handled");
}

/// A cluster whose silos await one call to other silos at a time.
fn single() -> ClusterConfig {
    ClusterConfig::builder()
        .pending_calls(teatro_silo::Capacity::from_const(1))
        .build()
}

/// A call beyond those a silo may await from other silos comes back to its
/// caller and never reaches the grain; once an earlier call is answered,
/// the next one leaves.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn calls_beyond_those_a_silo_may_await_are_handed_back() {
    let (left_ear, right_ear) = (listener(), listener());
    let (left, left_boot) = build_with(
        left_ear.me().clone(),
        false,
        None,
        &localhost(),
        None,
        HostConfig::default(),
        single(),
    );
    let (right, right_boot) = node(right_ear.me().clone(), true, Some(&left));
    let left_running = serve(left, left_boot, left_ear);
    let right_running = serve(right, right_boot, right_ear);
    let (left, right) = (&left_running.client(), &right_running.client());
    assert!(
        advertised(left, &anyone()).await,
        "no silo advertised tallies"
    );
    let Ok(napping) = left
        .request(&GrainId::<TallyApi>::new(1), Nap { millis: 500 })
        .await
    else {
        panic!("the first call did not leave");
    };
    let second = left
        .request(&GrainId::<TallyApi>::new(2), Bump { by: 1 })
        .await;
    assert!(second.is_err(), "the call beyond the limit left");
    assert_eq!(napping.reply().await, Ok(()));
    assert_eq!(ask(right, 2, Read).await.map(|(count, _)| count), Ok(0));
    assert_eq!(ask(left, 2, Bump { by: 1 }).await, Ok(1));
}

#[cfg(feature = "tls")]
mod tls {
    use std::time::Instant;

    use rcgen::BasicConstraints;
    use rcgen::CertificateParams;
    use rcgen::CertifiedIssuer;
    use rcgen::IsCa;
    use rcgen::KeyPair;
    use teatro_silo::SiloHandle;
    use teatro_tonic::Senders;
    use teatro_tonic::Tls;
    use tokio::sync::mpsc::UnboundedReceiver;
    use tonic::transport::Certificate;
    use tonic::transport::ClientTlsConfig;
    use tonic::transport::Identity;
    use tonic::transport::ServerTlsConfig;

    use super::Boot;
    use super::Bump;
    use super::Bytes;
    use super::CallError;
    use super::Client;
    use super::Encode;
    use super::Fingerprint;
    use super::Frame;
    use super::GrainId;
    use super::GrainInterface as _;
    use super::Header;
    use super::Kind;
    use super::LinkApi;
    use super::Listener;
    use super::Loss;
    use super::Node;
    use super::Peer;
    use super::Postcard;
    use super::RESPONSE_TIMEOUT;
    use super::Read;
    use super::SocketAddr;
    use super::TallyApi;
    use super::TonicConfig;
    use super::Transmit;
    use super::UnboundedSender;
    use super::Undeliverable;
    use super::advertised;
    use super::anyone;
    use super::ask;
    use super::build;
    use super::eventually;
    use super::node_with;
    use super::serve;
    use super::unbounded_channel;

    pub(super) type Authority = CertifiedIssuer<'static, KeyPair>;

    pub(super) fn authority() -> Authority {
        let mut params = CertificateParams::new(Vec::<String>::new()).unwrap();
        params.is_ca = IsCa::Ca(BasicConstraints::Unconstrained);
        CertifiedIssuer::self_signed(params, KeyPair::generate().unwrap()).unwrap()
    }

    /// The names of the silos of these tests: they listen on, and are
    /// reached at, 127.0.0.1, and their servers are asked for as
    /// `localhost`.
    const SILOS: [&str; 2] = ["localhost", "127.0.0.1"];

    /// A certificate for `names`, signed `by`.
    fn identity_for(by: &Authority, names: &[&str]) -> Identity {
        let key = KeyPair::generate().unwrap();
        let names = names
            .iter()
            .map(|name| (*name).to_owned())
            .collect::<Vec<_>>();
        let params = CertificateParams::new(names).unwrap();
        let certificate = params.signed_by(&key, by).unwrap();
        Identity::from_pem(certificate.pem(), key.serialize_pem())
    }

    fn identity(by: &Authority) -> Identity {
        identity_for(by, &SILOS)
    }

    /// Settings of a silo trusting `trusted`, its certificates signed `by`.
    pub(super) fn settings(trusted: &Authority, by: &Authority) -> TonicConfig {
        settings_for(trusted, by, Some(&SILOS))
    }

    /// Settings of a silo trusting `trusted`, whose server presents a
    /// certificate for [`SILOS`] and whose links one for `names`, or none,
    /// all signed `by`.
    pub(super) fn settings_for(
        trusted: &Authority,
        by: &Authority,
        names: Option<&[&str]>,
    ) -> TonicConfig {
        let root = Certificate::from_pem(trusted.pem());
        let mut client = ClientTlsConfig::new()
            .ca_certificate(root.clone())
            .domain_name("localhost");
        if let Some(names) = names {
            client = client.identity(identity_for(by, names));
        }
        let tls = Tls {
            server: ServerTlsConfig::new()
                .identity(identity(by))
                .client_ca_root(root)
                .client_auth_optional(true),
            client,
        };
        TonicConfig::builder()
            .bind(SocketAddr::from(([127, 0, 0, 1], 0)))
            .tls(tls)
            .build()
    }

    /// The name a hostile peer's certificate carries.
    const MALLORY: &str = "mallory.test";

    /// A hostile silo, its certificate naming [`MALLORY`] and signed by
    /// `trusted`, whose links name `me` as the sender of every frame, and
    /// which tells `lost` of every frame its peers did not take.
    fn hostile(
        trusted: &Authority,
        me: Peer,
        hosts: bool,
        lost: UnboundedSender<Undeliverable<Peer>>,
    ) -> (Node, Boot<Node>, TonicConfig) {
        let settings = settings_for(trusted, trusted, Some(&[MALLORY]));
        let (silo, boot) = build(me, hosts, None, &settings, Some(lost));
        (silo, boot, settings)
    }

    /// The frame of a one-way [`Bump`] of tally `key` by one.
    pub(super) fn bump_frame(key: u32) -> Frame<Bytes, Peer> {
        let mut buf = [0; 16];
        let written = Encode::<u32>::encode(&Postcard, &key, &mut buf).unwrap();
        let key = Bytes::copy_from_slice(&buf[..written]);
        let written = Encode::<Bump>::encode(&Postcard, &Bump { by: 1 }, &mut buf).unwrap();
        Frame {
            header: Header {
                interface: Fingerprint::interface::<TallyApi>(),
                version: TallyApi::VERSION,
                message: Fingerprint::message::<Bump>(),
                kind: Kind::Send,
                ttl: None,
                waits: None,
                leave: None,
                hops: 0,
                trace: None,
            },
            key,
            payload: Bytes::copy_from_slice(&buf[..written]),
            continuation: None,
            peer: None,
            id: None,
        }
    }

    /// Hand `frame` to the links of `silo` for `to`.
    pub(super) async fn transmit(silo: &SiloHandle<Node>, to: &Peer, frame: Frame<Bytes, Peer>) {
        let taken = Client::new(silo)
            .request(
                &GrainId::<LinkApi<Bytes, Peer>>::new(to.clone()),
                Transmit(frame),
            )
            .await
            .unwrap()
            .reply()
            .await;
        assert_eq!(taken, Ok(Ok(())));
    }

    /// Whether `lost` hears within the response timeout that a frame of
    /// `kind` was not taken.
    async fn refused(lost: &mut UnboundedReceiver<Undeliverable<Peer>>, kind: Kind) -> bool {
        tokio::time::timeout(RESPONSE_TIMEOUT, lost.recv())
            .await
            .ok()
            .flatten()
            .is_some_and(|undeliverable| {
                undeliverable.header.kind == kind && undeliverable.loss == Loss::Lost
            })
    }

    /// A silo holding a certificate for one name cannot send frames as a
    /// silo reached at another: its server's peer refuses them, while it
    /// takes those the same certificate sends under its own name.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn frames_naming_a_sender_the_certificate_does_not_name_are_refused() {
        let trusted = authority();
        let (left_settings, right_settings) =
            (settings(&trusted, &trusted), settings(&trusted, &trusted));
        let left_ear = Listener::bind(&left_settings, teatro_tokio::seed().unwrap()).unwrap();
        let right_ear = Listener::bind(&right_settings, teatro_tokio::seed().unwrap()).unwrap();
        let victim = left_ear.me().clone();
        let to = right_ear.me().clone();
        let (left, left_boot) = node_with(victim.clone(), false, None, &left_settings);
        let (right, right_boot) = node_with(to.clone(), true, Some(&left), &right_settings);
        let _left_running = serve(left, left_boot, left_ear);
        let right_running = serve(right, right_boot, right_ear);
        let (lost, mut heard) = unbounded_channel();
        let (forger, forger_boot, _) = hostile(&trusted, victim, false, lost.clone());
        let forger_running = forger_boot.start(forger).unwrap();
        let honest = Peer {
            endpoint: format!("https://{MALLORY}:1"),
            incarnation: 1,
        };
        let (mallory, mallory_boot, _) = hostile(&trusted, honest, false, lost);
        let mallory_running = mallory_boot.start(mallory).unwrap();
        transmit(&forger_running.handle(), &to, bump_frame(9)).await;
        assert!(
            refused(&mut heard, Kind::Send).await,
            "a frame naming LEFT as its sender was taken from MALLORY"
        );
        transmit(&mallory_running.handle(), &to, bump_frame(9)).await;
        let right = &right_running.client();
        assert!(
            eventually(|| async { ask(right, 9, Read).await.is_ok_and(|(count, _)| count > 0) })
                .await,
            "MALLORY's own frame was not taken"
        );
        assert_eq!(ask(right, 9, Read).await, Ok((1, 1)));
    }

    /// A frame over a connection whose client presented no certificate is
    /// refused, even where the server lets such clients connect.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn frames_over_connections_without_a_certificate_are_refused() {
        let trusted = authority();
        let (left_settings, right_settings) = (
            settings_for(&trusted, &trusted, None),
            settings(&trusted, &trusted),
        );
        let left_ear = Listener::bind(&left_settings, teatro_tokio::seed().unwrap()).unwrap();
        let right_ear = Listener::bind(&right_settings, teatro_tokio::seed().unwrap()).unwrap();
        let to = right_ear.me().clone();
        let (lost, mut heard) = unbounded_channel();
        let (left, left_boot) = build(
            left_ear.me().clone(),
            false,
            None,
            &left_settings,
            Some(lost),
        );
        let (right, right_boot) = node_with(to.clone(), true, None, &right_settings);
        let left_running = serve(left, left_boot, left_ear);
        let right_running = serve(right, right_boot, right_ear);
        transmit(&left_running.handle(), &to, bump_frame(4)).await;
        assert!(
            refused(&mut heard, Kind::Send).await,
            "a frame from a client without a certificate was taken"
        );
        assert_eq!(ask(&right_running.client(), 4, Read).await, Ok((0, 1)));
    }

    /// A server told to believe the senders frames name takes frames from
    /// clients presenting no certificate.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn servers_believing_named_senders_take_frames_without_a_certificate() {
        let trusted = authority();
        let left_settings = settings_for(&trusted, &trusted, None);
        let right_settings = TonicConfig {
            senders: Senders::Named,
            ..settings(&trusted, &trusted)
        };
        let left_ear = Listener::bind(&left_settings, teatro_tokio::seed().unwrap()).unwrap();
        let right_ear = Listener::bind(&right_settings, teatro_tokio::seed().unwrap()).unwrap();
        let to = right_ear.me().clone();
        let (left, left_boot) = node_with(left_ear.me().clone(), false, None, &left_settings);
        let (right, right_boot) = node_with(to.clone(), true, None, &right_settings);
        let left_running = serve(left, left_boot, left_ear);
        let right_running = serve(right, right_boot, right_ear);
        transmit(&left_running.handle(), &to, bump_frame(4)).await;
        let right = &right_running.client();
        assert!(
            eventually(|| async { ask(right, 4, Read).await == Ok((1, 1)) }).await,
            "the frame was not taken"
        );
    }

    /// A notice that a grain moved, sent as the silo holding it by a silo
    /// whose certificate names another, changes nothing: calls still go to
    /// the holder.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn moved_notices_spoofed_as_the_holder_are_ignored() {
        let trusted = authority();
        let (left_settings, right_settings) =
            (settings(&trusted, &trusted), settings(&trusted, &trusted));
        let left_ear = Listener::bind(&left_settings, teatro_tokio::seed().unwrap()).unwrap();
        let right_ear = Listener::bind(&right_settings, teatro_tokio::seed().unwrap()).unwrap();
        let (to, holder) = (left_ear.me().clone(), right_ear.me().clone());
        let (left, left_boot) = node_with(to.clone(), false, None, &left_settings);
        let (right, right_boot) = node_with(holder.clone(), true, Some(&left), &right_settings);
        let left_running = serve(left, left_boot, left_ear);
        let _right_running = serve(right, right_boot, right_ear);
        let left = &left_running.client();
        assert!(
            advertised(left, &anyone()).await,
            "no silo advertised tallies"
        );
        assert_eq!(ask(left, 5, Bump { by: 1 }).await, Ok(1));
        let (lost, mut heard) = unbounded_channel();
        let (forger, forger_boot, forger_settings) = hostile(&trusted, holder, true, lost);
        let forger_ear = Listener::bind(&forger_settings, teatro_tokio::seed().unwrap()).unwrap();
        let elsewhere = forger_ear.me().clone();
        let forger_running = serve(forger, forger_boot, forger_ear);
        let header = bump_frame(5).header;
        let key = bump_frame(5).key;
        let notice = Frame::moved(header, key, Bytes::new(), elsewhere);
        transmit(&forger_running.handle(), &to, notice).await;
        let notice_refused = refused(&mut heard, Kind::Moved).await;
        assert_eq!(
            ask(left, 5, Bump { by: 1 }).await,
            Ok(2),
            "the call followed the forged notice"
        );
        assert!(notice_refused, "the forged notice was taken");
    }

    /// A silo calling one that hosts tallies over mutual TLS, the caller's
    /// certificates signed by `caller`.
    fn pair(trusted: &Authority, caller: &Authority) -> (Client<Node>, Client<Node>) {
        let left_settings = settings(trusted, caller);
        let right_settings = settings(trusted, trusted);
        let left_ear = Listener::bind(&left_settings, teatro_tokio::seed().unwrap()).unwrap();
        let right_ear = Listener::bind(&right_settings, teatro_tokio::seed().unwrap()).unwrap();
        assert!(right_ear.me().endpoint.starts_with("https://"));
        let (left, left_boot) = node_with(left_ear.me().clone(), false, None, &left_settings);
        let (right, right_boot) =
            node_with(right_ear.me().clone(), true, Some(&left), &right_settings);
        let left_running = serve(left, left_boot, left_ear);
        let right_running = serve(right, right_boot, right_ear);
        (left_running.client(), right_running.client())
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn calls_cross_mutual_tls() {
        let trusted = authority();
        let (left, right) = pair(&trusted, &trusted);
        assert!(
            advertised(&left, &anyone()).await,
            "no silo advertised tallies"
        );
        assert_eq!(ask(&left, 7, Bump { by: 2 }).await, Ok(2));
        assert_eq!(ask(&right, 7, Bump { by: 3 }).await, Ok(5));
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn silos_without_a_trusted_certificate_are_refused() {
        let (trusted, rogue) = (authority(), authority());
        let (left, right) = pair(&trusted, &rogue);
        assert!(
            advertised(&left, &anyone()).await,
            "no silo advertised tallies"
        );
        let asked = Instant::now();
        assert_eq!(ask(&left, 7, Bump { by: 2 }).await, Err(CallError::NoReply));
        assert!(
            asked.elapsed() < RESPONSE_TIMEOUT / 2,
            "{:?}",
            asked.elapsed()
        );
        assert_eq!(ask(&right, 7, Bump { by: 3 }).await, Ok(3));
    }
}

/// A fenced silo's refusal crosses gRPC with how long until its claims
/// lapse: a call sent to it meanwhile waits, asking again, and reaches the
/// grain's next activation once the silo renewed its lease and claimed the
/// grain again, rather than getting no reply.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn calls_to_a_fenced_silo_wait_for_the_next_activation() {
    let cluster = || {
        ClusterConfig::builder()
            .renew_every(Duration::from_millis(500))
            .fence_margin(Duration::ZERO)
            .fenced_retry(Duration::from_millis(20))
            .build()
    };
    let (left_ear, right_ear) = (listener(), listener());
    let (left, left_boot) = build_with(
        left_ear.me().clone(),
        false,
        None,
        &localhost(),
        None,
        HostConfig::default(),
        cluster(),
    );
    let (right, right_boot) = build_with(
        right_ear.me().clone(),
        true,
        Some(&left),
        &localhost(),
        None,
        HostConfig::default(),
        cluster(),
    );
    let left_running = serve(left, left_boot, left_ear);
    let right = serve(right, right_boot, right_ear);
    let left = &left_running.client();
    assert!(
        advertised(left, &anyone()).await,
        "no silo advertised tallies"
    );
    assert_eq!(ask(left, 3, Bump { by: 1 }).await, Ok(1));
    right.fencer().fence();
    let asked = Instant::now();
    assert_eq!(ask(left, 3, Bump { by: 1 }).await, Ok(2));
    assert!(
        asked.elapsed() >= Duration::from_millis(20),
        "the call was not refused: {:?}",
        asked.elapsed()
    );
    assert_eq!(ask(left, 3, Read).await, Ok((2, 2)));
}

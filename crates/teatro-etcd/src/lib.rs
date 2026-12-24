//! The directory of a teatro cluster, kept in etcd.
//!
//! The directory of a cluster says which silo holds each grain, which silos
//! can take one, and which silos are there. Pick this crate when your silos
//! can all reach an etcd: hand an [`EtcdDirectory`] to
//! [`Joining::directory`](teatro_silo::Joining) of each.
//!
//! # A silo
//!
//! This silo joins the cluster over gRPC, hosts the grains of `CounterApi`
//! and leaves when it is interrupted. Each silo keeps the counts in its own
//! memory, so a counter that is next activated on another silo starts at zero
//! there. A store that the silos share keeps it.
//!
//! ```no_run
//! use bytes::Bytes;
//! use teatro::Dispatch;
//! use teatro::grain::Grain;
//! use teatro::grain::Handle;
//! use teatro::grain::Virtual;
//! use teatro::messaging::NoReply;
//! use teatro::placement::Anywhere;
//! use teatro::system::directory::DirectoryApi;
//! use teatro::system::spawn::SpawnApi;
//! use teatro_etcd::EtcdConfig;
//! use teatro_etcd::EtcdDirectory;
//! use teatro_postcard::Postcard;
//! use teatro_silo::Boot;
//! use teatro_silo::Cluster;
//! use teatro_silo::ClusterConfig;
//! use teatro_silo::DrainConfig;
//! use teatro_silo::Host;
//! use teatro_silo::HostConfig;
//! use teatro_silo::Joining;
//! use teatro_silo::MemoryStores;
//! use teatro_silo::Network;
//! use teatro_silo::SendTask;
//! use teatro_silo::Silo;
//! use teatro_silo::SiloConfig;
//! use teatro_silo::Stored;
//! use teatro_silo::StoredConfig;
//! use teatro_silo::shared;
//! use teatro_tokio::Tokio;
//! use teatro_tonic::Listener;
//! use teatro_tonic::Peer;
//! use teatro_tonic::TonicConfig;
//! use teatro_tonic::TonicLink;
//!
//! #[teatro::interface(
//!     name = "doc.counter",
//!     version = 1,
//!     key = u32,
//!     placement = Anywhere,
//!     derive(serde::Serialize, serde::Deserialize),
//! )]
//! trait CounterApi {
//!     fn add(n: u32) -> u32;
//! }
//!
//! #[derive(Clone, Default, Dispatch)]
//! struct Counter(u32);
//!
//! impl Grain for Counter {
//!     type Interface = CounterApi;
//!     type Error = NoReply;
//! }
//!
//! impl Virtual for Counter {}
//!
//! impl<C: Send> Handle<Add, C> for Counter {
//!     async fn handle(&mut self, add: Add, _: &mut C) -> Result<u32, NoReply> {
//!         self.0 += add.n;
//!         Ok(self.0)
//!     }
//! }
//!
//! // How the silos of this cluster talk to each other.
//! enum Lan {}
//!
//! impl Cluster for Lan {
//!     type Codec = Postcard;
//!     type Buffer = Bytes;
//!     type Peer = Peer;
//! }
//!
//! type Directory = DirectoryApi<Bytes, Peer>;
//!
//! struct Node {
//!     binding: Tokio,
//!     config: SiloConfig,
//!     spawner: Host<SpawnApi<SendTask>, Self>,
//!     counters: Stored<Counter, Self>,
//!     directory: Host<Directory, Self>,
//!     network: Network<Self>,
//! }
//!
//! impl Silo for Node {
//!     type Binding = Tokio;
//!     type Cluster = Lan;
//!
//!     fn binding(&self) -> &Tokio {
//!         &self.binding
//!     }
//!
//!     fn config(&self) -> &SiloConfig {
//!         &self.config
//!     }
//!
//!     fn network(&self) -> Option<&Network<Self>> {
//!         Some(&self.network)
//!     }
//! }
//!
//! teatro_silo::routes!(Node {
//!     SpawnApi<SendTask> => spawner,
//!     stored CounterApi = Counter => counters,
//!     Directory => directory,
//! });
//!
//! #[tokio::main]
//! async fn main() -> Result<(), Box<dyn std::error::Error>> {
//!     // Drawn once for this start of this silo.
//!     let seed = teatro_tokio::seed()?;
//!     let tonic = TonicConfig::builder().bind("10.0.0.7:7000".parse()?).build();
//!     let listener = Listener::bind(&tonic, seed)?;
//!     let me = listener.me().clone();
//!     let binding = Tokio::new(tokio::runtime::Handle::current());
//!     let cluster = ClusterConfig::default();
//!     let etcd = EtcdConfig::builder()
//!         .endpoints(vec!["http://etcd:2379".to_owned()])
//!         .build();
//!     let mut directory = EtcdDirectory::<Bytes, Peer, _>::connect(
//!         &me, &binding, Postcard, seed, &cluster, &etcd,
//!     )
//!     .await?;
//!     let lease_watch = directory.lease_watch();
//!
//!     let mut boot = Boot::new();
//!     let host = HostConfig::default;
//!     let links = shared::pin_all(&mut boot, host(), TonicLink::new(me.clone(), &tonic));
//!     let directory = shared::pin_all(&mut boot, host(), directory);
//!     let joining = Joining {
//!         me,
//!         codec: Postcard,
//!         seed,
//!         config: cluster,
//!         links,
//!         directory: directory.share().ok_or("the directory is not shared")?,
//!     };
//!     let network = shared::network(&mut boot, joining);
//!     let silo: &'static Node = Box::leak(Box::new(Node {
//!         binding,
//!         config: SiloConfig::default(),
//!         spawner: shared::spawner(&mut boot, host()),
//!         counters: shared::host_stored(&mut boot, StoredConfig::default(), MemoryStores),
//!         directory,
//!         network,
//!     }));
//!     let running = boot.start(silo)?;
//!     let serving = tokio::spawn(listener.serve(silo, std::future::pending()));
//!     // Stop the grains if etcd ends the lease of this silo.
//!     let fencer = running.fencer();
//!     tokio::spawn(lease_watch.run(move || fencer.fence()));
//!
//!     tokio::signal::ctrl_c().await?;
//!     let drained = running.drain(DrainConfig::default()).await;
//!     if !drained.is_clean() {
//!         eprintln!("the drain was not clean: {drained:?}");
//!     }
//!     serving.abort();
//!     Ok(())
//! }
//! ```
//!
//! # The pieces
//!
//! [`EtcdDirectory::connect`] takes the lease of the silo and announces it,
//! before the silo starts. Three handles may be taken from the directory
//! before it moves into the silo:
//!
//! - [`lease_watch`](EtcdDirectory::lease_watch): run it on every silo. It
//!   tells the silo at once that etcd ended its lease, so the silo stops its
//!   grains. Without it the silo finds out at its next renewal.
//! - [`publisher`](EtcdDirectory::publisher): tells the grains of the cluster
//!   which silos join and leave, over the topic
//!   [`Silos`](teatro::system::directory::Silos). Run it on every silo; one of
//!   them publishes at a time.
//! - [`revoker`](EtcdDirectory::revoker): revokes the lease of this silo, which
//!   drops its claims at once. While the silo still runs turns, another may
//!   then run its grains beside it: see [`Revoker::revoke`].
//!
//! [`presence`](EtcdDirectory::presence) watches silos join and leave from the
//! call on, without a topic. It does not tell of those already there.
//!
//! [`EtcdConfig::connect_options`] gives the settings for an etcd client of
//! your own, such as that of a store in the same etcd.
//!
//! # Who joined and left
//!
//! A publisher sends each silo that joins or leaves to the topic. The one that
//! publishes keeps in etcd how far it got, so the next one goes on from
//! there. The first one of a cluster announces every silo already there.
//!
//! An event counts as published once the topic replied. Until then it is sent
//! again, and later events wait. An event may arrive more than once; every
//! copy has the same
//! [`revision`](teatro::system::directory::Presence::revision), so drop the
//! repeats. When etcd compacted its history past the last published event, the
//! publisher announces all silos again: one that left in the gap is never
//! announced as gone.
//!
//! # What etcd holds
//!
//! Every silo holds one etcd lease. Its claims on grains, its advertisements
//! and its presence key hang from that lease, so a silo that stops renewing
//! it leaves the cluster with its grains. All keys are under
//! `/{prefix}/{cluster}`, with interfaces, grain keys and silo addresses in
//! hex:
//!
//! | Key | Says |
//! |-----|------|
//! | `advertise/{interface}/{silo}/{eligible}` | this silo can take grains of this interface |
//! | `claims/{interface}/{key}` | which silo holds this grain |
//! | `silos/{silo}` | this silo is in the cluster |
//! | `presence/leader` | which silo publishes presence |
//! | `presence/cursor` | how far the publisher got |
//!
//! A silo is known by the `name` of its
//! [`ClusterConfig`](teatro_silo::ClusterConfig), or by its address. A silo
//! that connects under the name of an earlier one with another address, as a
//! restarted `teatro-tonic` silo has, revokes that one's lease. A second silo
//! with the same name and the same address, incarnation included, as one
//! started from the same seed has, gets [`Error::Held`] until the first lease
//! ends.
//!
//! etcd restored from a backup is not noticed: the claims made since the
//! backup are gone.
//!
//! # When etcd cannot be reached
//!
//! The etcd lease lasts longer than the silo's own lease
//! ([`ClusterConfig::lease`](teatro_silo::ClusterConfig::lease)), by
//! [`renew_every`](teatro_silo::ClusterConfig::renew_every) plus
//! [`ttl_margin`](EtcdConfig::ttl_margin). A silo cut off from etcd
//! therefore stops its grains before etcd gives its claims to another silo.
//!
//! - A request that takes longer than
//!   [`request_timeout`](EtcdConfig::request_timeout) fails, and the message
//!   that needed it gets no reply. etcd may still have carried it out.
//! - While etcd is unreachable the silo cannot claim grains. Grains it already
//!   runs go on until its lease ends.
//! - If etcd ends the lease, the silo takes a new one at its next renewal and
//!   *fences*: it stops its activations, and claims a grain again only after a
//!   renewal is confirmed. Until that renewal its claims fail, and its
//!   advertisements get no reply.
//! - A silo that another silo of the same name replaced is told so at its next
//!   renewal, and stays fenced while the other one keeps its lease.
//!
//! ## With several endpoints
//!
//! Name several in [`endpoints`](EtcdConfig::endpoints). One timeout then
//! covers all tries of a request.
//!
//! - A request that was never sent, because connecting failed, is tried on
//!   another endpoint, a limited number of times.
//! - A request that was sent but not answered is tried again only if doing it
//!   twice, or late, does no harm: lookups, renewals of the lease and of
//!   advertisements etcd still holds, opening watches, taking and giving up the
//!   lease as the silo joins and leaves, and revoking the lease of an earlier
//!   silo of the same name. A late copy of that last one ends the lease of a
//!   silo that still runs once more.
//! - Such a request also goes to the next endpoint when no answer came for the
//!   request timeout divided by the number of endpoints plus one (1.25 s with
//!   three). So that time must be enough to connect and get an answer.
//! - Claims, releases, and new or withdrawn advertisements are never sent
//!   twice. One that meets a member that hangs fails.
//!
//! Watches require a member that has a leader. A member cut off from most of
//! its cluster refuses to open them and ends those it has.
//!
//! # Time settings
//!
//! | Setting of [`EtcdConfig`] | Default | A longer value costs |
//! |---------|---------|----------------------|
//! | `connect_timeout` | 2 s | a dead endpoint is given up later |
//! | `request_timeout` | 5 s | callers wait longer when etcd is slow |
//! | `keep_alive_interval` | 5 s | a dead connection is noticed later |
//! | `keep_alive_timeout` | 2 s | the same |
//! | `ttl_margin` | 10 s | grains of a dead silo stay claimed longer |
//! | `retry_every` to `retry_max` | 1 s to 30 s | watches and the publisher recover later |
//!
//! The time until the grains of a dead silo run elsewhere is its etcd lease:
//! `lease + renew_every + ttl_margin`, in whole seconds rounded up.
//!
//! The lease of the silo has a lower limit too. A silo whose connection hangs
//! must still renew in time, so `lease` must be longer than
//! `2 * renew_every + keep_alive_interval + keep_alive_timeout` (27 s by
//! default), with room to connect. Count `renew_every` three times if a
//! renewal may end before the PING is due. A shorter lease needs a shorter
//! `keep_alive_interval`, and an etcd whose `--grpc-keepalive-min-time`
//! allows it.
//!
//! # Features
//!
//! - `tls`: `https://` endpoints, with `EtcdTls` and `ClientIdentity`.
//! - `tracing`: logs through the `tracing` crate.

#![expect(
    clippy::redundant_pub_crate,
    reason = "rustc's unreachable_pub asks for pub(crate) on crate-internal items"
)]

extern crate alloc;

mod config;
mod directory;
mod members;
mod timer;

#[cfg(feature = "tls")]
pub use config::ClientIdentity;
pub use config::Credentials;
pub use config::EtcdConfig;
#[cfg(feature = "tls")]
pub use config::EtcdTls;
pub use directory::Error;
pub use directory::EtcdDirectory;
pub use directory::LeaseWatch;
pub use directory::Presences;
pub use directory::Publisher;
pub use directory::Revoker;

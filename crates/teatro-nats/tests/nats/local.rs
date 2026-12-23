//! Silos keeping their grains on one thread.

use core::future::Future;
use core::future::ready;
use core::time::Duration;

use bytes::Bytes;
use rstest::rstest;
use serde::Serialize;
use serde::de::DeserializeOwned;
use teatro::Accepts;
use teatro::CallError;
use teatro::Grain;
use teatro::GrainId;
use teatro::LocalHandle;
use teatro::Message;
use teatro::NoReply;
use teatro::Pinned;
use teatro::runtime::Decodes;
use teatro::runtime::Postcard;
use teatro::system::Advertise;
use teatro::system::Claim;
use teatro::system::Claimed;
use teatro::system::DirectoryApi;
use teatro::system::Leave;
use teatro::system::Locate;
use teatro::system::Located;
use teatro::system::Release;
use teatro::system::ReminderApi;
use teatro::system::Renew;
use teatro::system::Schedule;
use teatro::system::Silos;
use teatro::system::SpawnApi;
use teatro::system::StoreApi;
use teatro::system::Superseded;
use teatro::system::Term;
use teatro::system::TopicApi;
use teatro_nats::Known;
use teatro_nats::LinkConfig;
use teatro_nats::LocalDelivery;
use teatro_nats::NatsDirectory;
use teatro_nats::NatsLink;
use teatro_nats::NatsListener;
use teatro_nats::NatsStore;
use teatro_nats::Peer;
use teatro_nats::ReminderConfig;
use teatro_nats::StoreConfig;
use teatro_silo::Boot;
use teatro_silo::Client;
use teatro_silo::ClusterConfig;
use teatro_silo::DrainConfig;
use teatro_silo::Host;
use teatro_silo::HostConfig;
use teatro_silo::Joining;
use teatro_silo::LocalTask;
use teatro_silo::Network;
use teatro_silo::Running;
use teatro_silo::Silo;
use teatro_silo::SiloConfig;
use teatro_silo::local;
use teatro_tokio::TokioLocal;
use tokio::sync::oneshot;
use tokio::task::JoinHandle;

use crate::presence::Feed;
use crate::presence::Watcher;
use crate::reminders::stored;
use crate::server::Server;
use crate::server::nats;
use crate::silo::LEASE;
use crate::silo::OverNats;
use crate::silo::Plan;
use crate::silo::RESPONSE_TIMEOUT;
use crate::silo::eventually;
use crate::silo::nats_directory;
use crate::silo::start;
#[cfg(feature = "tracing")]
use crate::silo::warn_on_stderr;
use crate::tally::Arm;
use crate::tally::ArmChime;
use crate::tally::ArmNap;
use crate::tally::Bump;
use crate::tally::Chime;
use crate::tally::Disarm;
use crate::tally::Lapse;
use crate::tally::Nap;
use crate::tally::Read;
use crate::tally::Tally;
use crate::tally::TallyApi;
use crate::tally::TallyMail;

/// A directory that finds every grain on one silo, and grants every claim.
#[derive(Debug, teatro::LocalDispatch)]
#[dispatch(writes)]
struct Everywhere {
    holder: Peer,
}

impl Grain for Everywhere {
    type Interface = DirectoryApi<Bytes, Peer>;
    type Error = NoReply;
}

impl Pinned for Everywhere {}

impl<C> LocalHandle<Renew, C> for Everywhere {
    fn handle(
        &mut self,
        _: Renew,
        _: &mut C,
    ) -> impl Future<Output = Result<Result<Term, Superseded>, NoReply>> {
        ready(Ok(Ok(Term::OPENING)))
    }
}

impl<C> LocalHandle<Leave, C> for Everywhere {
    fn handle(&mut self, _: Leave, _: &mut C) -> impl Future<Output = Result<(), NoReply>> {
        ready(Ok(()))
    }
}

impl<C> LocalHandle<Advertise<Bytes>, C> for Everywhere {
    fn handle(
        &mut self,
        _: Advertise<Bytes>,
        _: &mut C,
    ) -> impl Future<Output = Result<(), NoReply>> {
        ready(Ok(()))
    }
}

impl<C> LocalHandle<Claim<Bytes, Peer>, C> for Everywhere {
    fn handle(
        &mut self,
        _: Claim<Bytes, Peer>,
        _: &mut C,
    ) -> impl Future<Output = Result<Result<(), Claimed<Peer>>, NoReply>> {
        ready(Ok(Ok(())))
    }
}

impl<C> LocalHandle<Release<Bytes>, C> for Everywhere {
    fn handle(
        &mut self,
        _: Release<Bytes>,
        _: &mut C,
    ) -> impl Future<Output = Result<(), NoReply>> {
        ready(Ok(()))
    }
}

impl<C> LocalHandle<Locate<Bytes, Peer>, C> for Everywhere {
    fn handle(
        &mut self,
        _: Locate<Bytes, Peer>,
        _: &mut C,
    ) -> impl Future<Output = Result<Located<Peer>, NoReply>> {
        ready(Ok(Located::At(self.holder.clone())))
    }
}

/// A silo on one thread, reached and reminded over NATS.
struct Edge {
    binding: TokioLocal,
    config: SiloConfig,
    spawner: Host<SpawnApi<LocalTask>, Self>,
    tallies: Host<TallyApi, Self, TallyMail>,
    store: Host<StoreApi<Tally>, Self>,
    reminders: Host<ReminderApi<TallyApi, Bytes>, Self>,
    directory: Host<DirectoryApi<Bytes, Peer>, Self>,
    feed: Host<TopicApi<Silos<Peer>>, Self>,
    network: Option<Network<Self>>,
}

impl Silo for Edge {
    type Binding = TokioLocal;
    type Cluster = OverNats;

    fn binding(&self) -> &TokioLocal {
        &self.binding
    }

    fn config(&self) -> &SiloConfig {
        &self.config
    }

    fn network(&self) -> Option<&Network<Self>> {
        self.network.as_ref()
    }
}

teatro_silo::routes!(Edge {
    SpawnApi<LocalTask> => spawner,
    TallyApi => tallies as Tally,
    StoreApi<Tally> => store,
    ReminderApi<TallyApi, Bytes> => reminders,
    DirectoryApi<Bytes, Peer> => directory,
    TopicApi<Silos<Peer>> => feed,
});

struct Started {
    client: Client<Edge>,
    running: Running<Edge>,
    me: Peer,
    feed: Feed,
    hang_up: oneshot::Sender<()>,
    serving: JoinHandle<()>,
}

async fn open_directory(
    jetstream: async_nats::jetstream::Context,
    me: Peer,
    cluster: &ClusterConfig,
) -> NatsDirectory<Peer, Postcard> {
    NatsDirectory::open(
        jetstream,
        &me,
        &teatro_tokio::Tokio::current().unwrap(),
        Postcard,
        teatro_tokio::seed().unwrap(),
        cluster,
        &nats_directory(1),
    )
    .await
    .unwrap()
}

/// The messages tallies remind themselves of.
fn known() -> Known<TallyApi, Edge, LocalDelivery> {
    Known::<_, _, LocalDelivery>::default()
        .knowing::<Bump, _>()
        .knowing::<Nap, _>()
        .knowing::<Chime, _>()
        .knowing::<Lapse, _>()
}

/// Start an [`edge_with`] the suite's response timeout, whose reminders
/// notice failures soon. It holds firings for long, as one whose hold lapses
/// while a loaded machine stalls is delivered twice.
async fn edge(server: &Server, binding: &TokioLocal, holder: Option<Peer>) -> Started {
    #[cfg(feature = "tracing")]
    warn_on_stderr();
    let config = SiloConfig::builder()
        .response_timeout(RESPONSE_TIMEOUT)
        .build();
    let settings = ReminderConfig::builder()
        .retry_every(Duration::from_millis(100))
        .build();
    Box::pin(edge_with(server, binding, holder, config, &settings)).await
}

/// Start a silo on `binding`, delivering reminders as `settings` say, which
/// hosts tallies or finds them all on `holder`. A silo hosting them keeps
/// its directory in NATS, and publishes presence.
async fn edge_with(
    server: &Server,
    binding: &TokioLocal,
    holder: Option<Peer>,
    silo_config: SiloConfig,
    settings: &ReminderConfig,
) -> Started {
    let nats = server.connect().await;
    let link = LinkConfig::default();
    let listener = NatsListener::bind(nats.clone(), Postcard, &link, teatro_tokio::seed().unwrap())
        .await
        .unwrap();
    let me = listener.me().clone();
    let (reminders, firings) = teatro_nats::reminders(
        async_nats::jetstream::new(nats.clone()),
        Postcard,
        known(),
        settings,
    )
    .await
    .unwrap();
    let jetstream = async_nats::jetstream::new(nats.clone());
    let store = NatsStore::open(
        &jetstream,
        &teatro_tokio::Tokio::current().unwrap(),
        Postcard,
        &StoreConfig::default(),
    )
    .await
    .unwrap();
    let mut boot = Boot::new();
    let config = HostConfig::default;
    let tallies = if holder.is_none() {
        local::host_virtual::<Tally, _>(&mut boot, config())
    } else {
        local::host_remote::<TallyApi, _>(&mut boot, config())
    };
    let cluster = ClusterConfig::builder()
        .lease(LEASE)
        .renew_every(LEASE / 4)
        .build();
    let (directory, chores) = if let Some(holder) = holder.clone() {
        let directory = Everywhere { holder };
        (local::pin_all(&mut boot, config(), directory), None)
    } else {
        let directory = open_directory(jetstream, me.clone(), &cluster).await;
        let chores = (directory.upkeep(), directory.publisher());
        (local::pin_all(&mut boot, config(), directory), Some(chores))
    };
    let directory_host = directory.share().unwrap();
    let joining = Joining {
        me: me.clone(),
        codec: Postcard,
        seed: teatro_tokio::seed().unwrap(),
        config: cluster,
        links: local::pin_all(
            &mut boot,
            config(),
            NatsLink::new(nats, me.clone(), Postcard, &link),
        ),
        directory,
    };
    let (seen, feed) = Feed::new();
    let watcher = Watcher::telling(seen);
    let network = local::network(&mut boot, joining);
    let silo: &'static Edge = Box::leak(Box::new(Edge {
        binding: binding.clone(),
        config: silo_config,
        spawner: local::spawner(&mut boot, config()),
        tallies,
        store: local::pin_all(&mut boot, config(), store.grain::<Tally>()),
        reminders: local::pin_all(&mut boot, config(), reminders),
        directory: directory_host,
        feed: local::pin_all(&mut boot, config(), watcher),
        network: Some(network),
    }));
    let running = boot.start(silo).unwrap();
    if let Some((upkeep, publisher)) = chores {
        binding.spawn_local(upkeep.run(silo));
        binding.spawn_local(publisher.publish_local(Client::new(silo)));
    }
    let (hang_up, gone) = oneshot::channel();
    let serving = binding.spawn_local(listener.serve_local(silo, async {
        if gone.await.is_err() {
            core::future::pending::<()>().await;
        }
    }));
    binding.spawn_local(firings.run(silo, core::future::pending()));
    let client = Client::new(silo);
    if holder.is_none() {
        assert!(eventually(|| async { ask(client, 0, Read {}).await.is_ok() }).await);
    }
    Started {
        client,
        running,
        me,
        feed,
        hang_up,
        serving,
    }
}

async fn ask<M>(client: Client<Edge>, key: u32, msg: M) -> Result<M::Reply, CallError>
where
    M: Message<Reply: Send + Serialize + DeserializeOwned> + Serialize,
    TallyApi: Accepts<M> + Decodes<M>,
{
    let awaiting = client
        .request_local(&GrainId::<TallyApi>::new(key), msg)
        .await
        .map_err(|undelivered| {
            let error = undelivered.error();
            eprintln!("the request was not taken: {error:?}");
            error
        })?;
    awaiting.reply().await
}

const fn bump(by: u32) -> Bump {
    Bump { by, failures: 0 }
}

#[rstest]
#[tokio::test]
async fn silos_on_one_thread_reach_each_other(#[future(awt)] nats: Option<Server>) {
    let Some(server) = nats else { return };
    let binding = TokioLocal::current().unwrap();
    binding
        .run_until(async {
            let host = Box::pin(edge(&server, &binding, None)).await;
            let caller = Box::pin(edge(&server, &binding, Some(host.me))).await;
            assert_eq!(ask(caller.client, 7, bump(2)).await, Ok(2));
            let to = GrainId::<TallyApi>::new(7);
            assert!(caller.client.post_local(&to, bump(3)).await.is_ok());
            assert!(
                eventually(|| async { ask(host.client, 7, Read {}).await == Ok((5, 0)) }).await
            );
        })
        .await;
}

#[rstest]
#[tokio::test]
async fn silos_on_one_thread_announce_who_joins_and_leaves(#[future(awt)] nats: Option<Server>) {
    let Some(server) = nats else { return };
    let binding = TokioLocal::current().unwrap();
    binding
        .run_until(async {
            let mut first = Box::pin(edge(&server, &binding, None)).await;
            let second = Box::pin(edge(&server, &binding, None)).await;
            let joined = first.feed.joined(&second.me).await;
            assert!(
                second
                    .running
                    .drain(DrainConfig::default())
                    .await
                    .is_clean()
            );
            assert!(first.feed.left(&second.me).await > joined);
        })
        .await;
}

#[rstest]
#[tokio::test]
async fn silos_on_one_thread_reach_those_on_many(#[future(awt)] nats: Option<Server>) {
    let Some(server) = nats else { return };
    let many = start(
        &server,
        Plan {
            hosts: true,
            ..Plan::default()
        },
    )
    .await;
    let binding = TokioLocal::current().unwrap();
    binding
        .run_until(async {
            let one = Box::pin(edge(&server, &binding, Some(many.me))).await;
            assert_eq!(ask(one.client, 7, bump(2)).await, Ok(2));
            assert_eq!(crate::silo::ask(many.client, 7, Read {}).await, Ok((2, 0)));
        })
        .await;
}

#[rstest]
#[tokio::test]
async fn silos_on_one_thread_notice_peers_that_went_away(#[future(awt)] nats: Option<Server>) {
    let Some(server) = nats else { return };
    let binding = TokioLocal::current().unwrap();
    binding
        .run_until(async {
            let host = Box::pin(edge(&server, &binding, None)).await;
            let caller = Box::pin(edge(&server, &binding, Some(host.me))).await;
            assert_eq!(ask(caller.client, 7, bump(1)).await, Ok(1));
            host.hang_up.send(()).unwrap();
            host.serving.await.unwrap();
            let failed = ask(caller.client, 7, bump(1)).await;
            assert!(
                matches!(failed, Err(CallError::Refused | CallError::NoReply)),
                "{failed:?}"
            );
        })
        .await;
}

#[rstest]
#[tokio::test]
async fn silos_on_one_thread_are_reminded_until_they_forget(#[future(awt)] nats: Option<Server>) {
    let Some(server) = nats else { return };
    let binding = TokioLocal::current().unwrap();
    binding
        .run_until(async {
            let silo = Box::pin(edge(&server, &binding, None)).await.client;
            let arm = Arm {
                schedule: Schedule::Every(Duration::from_secs(1)),
                bump: Bump { by: 1, failures: 1 },
            };
            assert_eq!(ask(silo, 1, arm).await, Ok(true));
            assert!(eventually(|| async { ask(silo, 1, Read {}).await == Ok((2, 1)) }).await);
            assert_eq!(ask(silo, 1, Disarm {}).await, Ok(true));
            tokio::time::sleep(Duration::from_millis(1_500)).await;
            assert_eq!(ask(silo, 1, Read {}).await, Ok((2, 1)));
        })
        .await;
}

#[rstest]
#[tokio::test]
async fn silos_on_one_thread_deliver_messages_only_their_grain_takes(
    #[future(awt)] nats: Option<Server>,
) {
    let Some(server) = nats else { return };
    let binding = TokioLocal::current().unwrap();
    binding
        .run_until(async {
            let silo = Box::pin(edge(&server, &binding, None)).await.client;
            let arm = ArmChime {
                schedule: Schedule::Once(Duration::ZERO),
                by: 2,
                failures: 1,
            };
            assert_eq!(ask(silo, 1, arm).await, Ok(true));
            assert!(eventually(|| async { ask(silo, 1, Read {}).await == Ok((2, 1)) }).await);
        })
        .await;
}

/// The turn takes longer than a silo may hold a firing without a word. The
/// silo may stall for half that hold, and still ask for more time. A turn
/// longer than the response timeout would count as failed.
#[rstest]
#[tokio::test]
async fn slow_turns_on_one_thread_are_not_delivered_again(#[future(awt)] nats: Option<Server>) {
    let Some(server) = nats else { return };
    let binding = TokioLocal::current().unwrap();
    let turns = Box::pin(async {
        let config = SiloConfig::builder()
            .response_timeout(Duration::from_secs(20))
            .build();
        let settings = ReminderConfig::builder()
            .ack_wait(Duration::from_secs(6))
            .retry_every(Duration::from_millis(100))
            .build();
        let edge = Box::pin(edge_with(&server, &binding, None, config, &settings)).await;
        let silo = edge.client;
        let nap = Nap { millis: 7_000 };
        assert_eq!(ask(silo, 1, ArmNap { nap }).await, Ok(true));
        assert!(eventually(|| async { ask(silo, 1, Read {}).await == Ok((1, 0)) }).await);
        assert!(eventually(|| async { stored(&server).await == 0 }).await);
        assert_eq!(ask(silo, 1, Read {}).await, Ok((1, 0)));
    });
    binding.run_until(turns).await;
}

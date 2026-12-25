//! Silos keeping their grains on one thread, reaching each other over gRPC
//! on localhost.

#![expect(clippy::unwrap_used, reason = "test fixtures fail loudly")]

use core::convert::Infallible;
use core::future::Future;
use core::future::ready;
use core::net::SocketAddr;
use core::time::Duration;
use std::time::Instant;

use bytes::Bytes;
use duplicate::duplicate;
use serde::Deserialize;
use serde::Serialize;
use teatro::CallError;
use teatro::Dispatch;
use teatro::Grain;
use teatro::GrainId;
use teatro::Handle;
use teatro::LocalDispatch;
use teatro::LocalHandle;
use teatro::LocalQuery;
use teatro::Message;
use teatro::Pinned;
use teatro::Refusal;
use teatro::Stateless;
use teatro::Worker;
use teatro::runtime::Fingerprint;
use teatro::system::Advertise;
use teatro::system::Claim;
use teatro::system::Claimed;
use teatro::system::DirectoryApi;
use teatro::system::Leave;
use teatro::system::Locate;
use teatro::system::Located;
use teatro::system::Release;
use teatro::system::Renew;
use teatro::system::SpawnApi;
use teatro::system::Superseded;
use teatro::system::Term;
use teatro::system::Undeliverable;
use teatro_postcard::Postcard;
use teatro_silo::Boot;
use teatro_silo::Client;
use teatro_silo::Cluster;
use teatro_silo::ClusterConfig;
use teatro_silo::Host;
use teatro_silo::HostConfig;
use teatro_silo::Joining;
use teatro_silo::LocalTask;
use teatro_silo::Network;
use teatro_silo::Silo;
use teatro_silo::SiloConfig;
use teatro_silo::local;
use teatro_tokio::TokioLocal;
use teatro_tonic::Listener;
use teatro_tonic::Peer;
use teatro_tonic::TonicConfig;
use teatro_tonic::TonicLink;
use tokio::sync::mpsc::UnboundedReceiver;
use tokio::sync::mpsc::UnboundedSender;
use tokio::sync::mpsc::unbounded_channel;
use tokio::time::timeout;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, Message)]
#[message(name = "grpc.local.doubler.double", reply = u32)]
struct Double(u32);

#[teatro::interface(name = "grpc.local.doubler", version = 1, key = u32, placement = Worker)]
trait DoublerApi {
    #[accepts]
    #[query]
    fn double(_: Double);
}

#[derive(Debug, Default, LocalDispatch)]
struct Doubler;

impl Grain for Doubler {
    type Interface = DoublerApi;
    type Error = Infallible;
}

impl Stateless for Doubler {}

impl<C> LocalQuery<Double, C> for Doubler {
    fn query(
        &self,
        Double(value): Double,
        _: &mut C,
    ) -> impl Future<Output = Result<u32, Infallible>> {
        ready(Ok(value * 2))
    }
}

/// A directory that names the same silo for every grain.
#[derive(Debug, Dispatch, LocalDispatch)]
#[dispatch(writes)]
pub(super) struct Always(pub(super) Option<Peer>);

impl Grain for Always {
    type Interface = DirectoryApi<Bytes, Peer>;
    type Error = Infallible;
}

impl Pinned for Always {}

duplicate! {
    [
        handle_trait maybe_send;
        [LocalHandle] [];
        [Handle] [+ Send];
    ]
    impl<C> handle_trait<Renew, C> for Always {
        fn handle(
            &mut self,
            _: Renew,
            _: &mut C,
        ) -> impl Future<Output = Result<Result<Term, Superseded>, Infallible>> maybe_send {
            ready(Ok(Ok(Term::OPENING)))
        }
    }

    impl<C> handle_trait<Leave, C> for Always {
        fn handle(&mut self, _: Leave, _: &mut C) -> impl Future<Output = Result<(), Infallible>> maybe_send {
            ready(Ok(()))
        }
    }

    impl<C> handle_trait<Advertise<Bytes>, C> for Always {
        fn handle(
            &mut self,
            _: Advertise<Bytes>,
            _: &mut C,
        ) -> impl Future<Output = Result<(), Infallible>> maybe_send {
            ready(Ok(()))
        }
    }

    impl<C> handle_trait<Claim<Bytes, Peer>, C> for Always {
        fn handle(
            &mut self,
            _: Claim<Bytes, Peer>,
            _: &mut C,
        ) -> impl Future<Output = Result<Result<(), Claimed<Peer>>, Infallible>> maybe_send {
            ready(Ok(Ok(())))
        }
    }

    impl<C> handle_trait<Release<Bytes>, C> for Always {
        fn handle(
            &mut self,
            _: Release<Bytes>,
            _: &mut C,
        ) -> impl Future<Output = Result<(), Infallible>> maybe_send {
            ready(Ok(()))
        }
    }

    impl<C> handle_trait<Locate<Bytes, Peer>, C> for Always {
        fn handle(
            &mut self,
            _: Locate<Bytes, Peer>,
            _: &mut C,
        ) -> impl Future<Output = Result<Located<Peer>, Infallible>> maybe_send {
            let holder = self.0.clone();
            ready(Ok(holder.map_or(Located::Nowhere, Located::At)))
        }
    }
}

enum Grpc {}

impl Cluster for Grpc {
    type Codec = Postcard;
    type Buffer = Bytes;
    type Peer = Peer;
}

struct Node {
    binding: TokioLocal,
    config: SiloConfig,
    spawner: Host<SpawnApi<LocalTask>, Self>,
    doublers: Host<DoublerApi, Self>,
    lost: UnboundedSender<Undeliverable<Peer>>,
    network: Network<Self>,
}

impl Silo for Node {
    type Binding = TokioLocal;
    type Flavor = teatro_silo::binding::Local;
    type Cluster = Grpc;

    fn binding(&self) -> &TokioLocal {
        &self.binding
    }

    fn config(&self) -> &SiloConfig {
        &self.config
    }

    fn network(&self) -> Option<&Network<Self>> {
        Some(&self.network)
    }

    fn undelivered(&'static self, undeliverable: &Undeliverable<Peer>) {
        let _test_gone = self.lost.send(undeliverable.clone());
    }
}

teatro_silo::routes!(Node {
    SpawnApi<LocalTask> => spawner,
    DoublerApi => doublers,
});

const RESPONSE_TIMEOUT: Duration = Duration::from_secs(5);

/// The response timeout of a silo whose test waits for it to pass.
const HASTY: Duration = Duration::from_secs(1);

/// Start a silo on `binding` that serves its frames and looks every grain up
/// at `elsewhere`, or hosts doublers itself without one.
fn start(
    binding: &TokioLocal,
    elsewhere: Option<Peer>,
) -> (Peer, Client<Node>, UnboundedReceiver<Undeliverable<Peer>>) {
    start_with(binding, elsewhere, RESPONSE_TIMEOUT)
}

/// [`start`] a silo that gives up after `response_timeout`, and pauses a fifth
/// of that before a retry.
fn start_with(
    binding: &TokioLocal,
    elsewhere: Option<Peer>,
    response_timeout: Duration,
) -> (Peer, Client<Node>, UnboundedReceiver<Undeliverable<Peer>>) {
    let settings = TonicConfig::builder()
        .bind(SocketAddr::from(([127, 0, 0, 1], 0)))
        .build();
    let listener = Listener::bind(&settings, teatro_tokio::seed().unwrap()).unwrap();
    let me = listener.me().clone();
    let config = HostConfig::default;
    let mut boot = Boot::new();
    let doublers = if elsewhere.is_some() {
        local::host_remote(&mut boot, config())
    } else {
        local::host_stateless::<Doubler, _>(&mut boot, config())
    };
    let joining = Joining {
        me: me.clone(),
        codec: Postcard,
        seed: teatro_tokio::seed().unwrap(),
        config: ClusterConfig::builder()
            .fenced_retry(response_timeout / 5)
            .build(),
        links: local::pin_all(&mut boot, config(), TonicLink::new(me.clone(), &settings)),
        directory: local::pin_all(&mut boot, config(), Always(elsewhere)),
    };
    let (lost, losses) = unbounded_channel();
    let silo: &'static Node = Box::leak(Box::new(Node {
        binding: binding.clone(),
        config: SiloConfig::builder()
            .response_timeout(response_timeout)
            .build(),
        network: local::network(&mut boot, joining),
        spawner: local::spawner(&mut boot, config()),
        doublers,
        lost,
    }));
    let _running = boot.start(silo).unwrap();
    binding.spawn_local(async move {
        let _served = listener.serve_local(silo, core::future::pending()).await;
    });
    (me, Client::new(silo), losses)
}

async fn double(client: Client<Node>, value: u32) -> Result<u32, CallError> {
    client
        .request_local(&GrainId::<DoublerApi>::new(1), Double(value))
        .await
        .map_err(|_undelivered| CallError::Refused(Refusal::Other))?
        .reply()
        .await
}

/// A silo at an address nothing listens on.
fn nobody() -> Peer {
    let socket = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    Peer {
        endpoint: format!("http://{}", socket.local_addr().unwrap()),
        incarnation: 1,
    }
}

#[tokio::test]
async fn calls_reach_grains_on_other_silos() {
    let binding = TokioLocal::current().unwrap();
    binding
        .run_until(async {
            let (host, _, _losses) = start(&binding, None);
            let (_, client, _losses) = start(&binding, Some(host));
            assert_eq!(double(client, 21).await, Ok(42));
        })
        .await;
}

#[tokio::test]
async fn calls_to_an_earlier_incarnation_wait_until_their_time_ran_out() {
    let binding = TokioLocal::current().unwrap();
    binding
        .run_until(async {
            let (host, _, _losses) = start(&binding, None);
            let earlier = Peer {
                incarnation: host.incarnation.wrapping_add(1),
                ..host
            };
            let (_, client, _losses) = start_with(&binding, Some(earlier), HASTY);
            let asked = Instant::now();
            let failed = double(client, 21).await;
            assert!(
                matches!(failed, Err(CallError::Refused(_) | CallError::NoReply)),
                "{failed:?}"
            );
            assert!(asked.elapsed() >= HASTY / 2, "{:?}", asked.elapsed());
        })
        .await;
}

#[tokio::test]
async fn calls_to_unreachable_silos_wait_until_their_time_ran_out() {
    let binding = TokioLocal::current().unwrap();
    binding
        .run_until(async {
            let (_, client, _losses) = start_with(&binding, Some(nobody()), HASTY);
            let asked = Instant::now();
            let failed = double(client, 21).await;
            assert!(
                matches!(failed, Err(CallError::Refused(_) | CallError::NoReply)),
                "{failed:?}"
            );
            assert!(asked.elapsed() >= HASTY / 2, "{:?}", asked.elapsed());
        })
        .await;
}

#[tokio::test]
async fn one_way_messages_links_could_not_carry_are_reported() {
    let binding = TokioLocal::current().unwrap();
    binding
        .run_until(async {
            let (me, client, mut losses) = start_with(&binding, Some(nobody()), HASTY);
            let doubler = GrainId::<DoublerApi>::new(1);
            client.post_local(&doubler, Double(21)).await.unwrap();
            let lost = timeout(RESPONSE_TIMEOUT * 2, losses.recv())
                .await
                .unwrap()
                .unwrap();
            assert_eq!(lost.origin, Some(me));
            assert_eq!(lost.header.message, Fingerprint::message::<Double>());
        })
        .await;
}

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
use serde::Deserialize;
use serde::Serialize;
use serde::de::DeserializeOwned;
use teatro::Accepts;
use teatro::Grain;
use teatro::GrainId;
use teatro::GrainInterface;
use teatro::Message;
use teatro::NoReply;
use teatro::Pinned;
use teatro::Stateless;
use teatro::Worker;
use teatro::runtime::Access;
use teatro::runtime::Codec;
use teatro::runtime::Decode;
use teatro::runtime::DecodeError;
use teatro::runtime::DecodeRequest;
use teatro::runtime::Encode;
use teatro::runtime::Fingerprint;
use teatro::runtime::LocalDispatch;
use teatro::runtime::Respond;
use teatro::system::Advertise;
use teatro::system::Claim;
use teatro::system::DirectoryApi;
use teatro::system::DirectoryRequest;
use teatro::system::Locate;
use teatro::system::Release;
use teatro::system::Renew;
use teatro::system::SpawnApi;
use teatro::system::Undeliverable;
use teatro_silo::Boot;
use teatro_silo::Client;
use teatro_silo::Cluster;
use teatro_silo::ClusterConfig;
use teatro_silo::Exposed;
use teatro_silo::Host;
use teatro_silo::HostConfig;
use teatro_silo::Joining;
use teatro_silo::LocalTask;
use teatro_silo::Network;
use teatro_silo::Route;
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

#[derive(Debug, Clone, Copy, Default)]
struct Postcard;

impl Codec for Postcard {
    type Error = postcard::Error;
}

impl<T: Serialize + ?Sized> Encode<T> for Postcard {
    fn encode(&self, value: &T, buf: &mut [u8]) -> Result<usize, postcard::Error> {
        postcard::to_slice(value, buf).map(|written| written.len())
    }
}

impl<T: DeserializeOwned> Decode<T> for Postcard {
    fn decode(&self, bytes: &[u8]) -> Result<T, postcard::Error> {
        postcard::from_bytes(bytes)
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
struct Double(u32);

impl Message for Double {
    const NAME: &'static str = "grpc.local.doubler.double";
    type Reply = u32;
}

enum DoublerApi {}

impl GrainInterface for DoublerApi {
    const NAME: &'static str = "grpc.local.doubler";
    const VERSION: u16 = 1;
    type Key = u32;
    type Request = Double;
    type Placement = Worker;
}

impl Accepts<Double> for DoublerApi {}

impl DecodeRequest<Postcard> for DoublerApi {
    fn decode_request(
        codec: &Postcard,
        message: Fingerprint,
        payload: &[u8],
    ) -> Result<Double, DecodeError<postcard::Error>> {
        if message == Fingerprint::message::<Double>() {
            codec.decode(payload).map_err(DecodeError::Codec)
        } else {
            Err(DecodeError::UnknownMessage)
        }
    }
}

#[derive(Debug, Default)]
struct Doubler;

impl Grain for Doubler {
    type Interface = DoublerApi;
    type Error = Infallible;
}

impl Stateless for Doubler {}

impl<C, R: Respond<Double>> LocalDispatch<C, R> for Doubler {
    fn access(_: &Double) -> Access {
        Access::Read
    }

    fn dispatch(
        &mut self,
        Double(value): Double,
        _: &mut C,
        responder: &mut R,
    ) -> impl Future<Output = Result<(), Infallible>> {
        responder.respond(value * 2);
        ready(Ok(()))
    }

    fn query(
        &self,
        Double(value): Double,
        _: &mut C,
        responder: &mut R,
    ) -> impl Future<Output = Result<Result<(), Infallible>, Double>> {
        responder.respond(value * 2);
        ready(Ok(Ok(())))
    }
}

/// A directory that names the same silo for every grain.
#[derive(Debug)]
struct Always(Option<Peer>);

impl Grain for Always {
    type Interface = DirectoryApi<Bytes, Peer>;
    type Error = Infallible;
}

impl Pinned for Always {}

impl<C, R> LocalDispatch<C, R> for Always
where
    R: Respond<Renew>
        + Respond<Advertise<Bytes>>
        + Respond<Claim<Bytes, Peer>>
        + Respond<Release<Bytes>>
        + Respond<Locate<Bytes, Peer>>,
{
    fn access(_: &DirectoryRequest<Bytes, Peer>) -> Access {
        Access::Write
    }

    fn dispatch(
        &mut self,
        request: DirectoryRequest<Bytes, Peer>,
        _: &mut C,
        responder: &mut R,
    ) -> impl Future<Output = Result<(), Infallible>> {
        match request {
            DirectoryRequest::Renew(_) => {
                Respond::<Renew>::respond(responder, Ok(()));
            }
            DirectoryRequest::Advertise(_) => {
                Respond::<Advertise<Bytes>>::respond(responder, Ok(()));
            }
            DirectoryRequest::Claim(_) => {
                Respond::<Claim<Bytes, Peer>>::respond(responder, Ok(()));
            }
            DirectoryRequest::Release(_) => Respond::<Release<Bytes>>::respond(responder, ()),
            DirectoryRequest::Locate(_) => {
                Respond::<Locate<Bytes, Peer>>::respond(responder, self.0.clone());
            }
        }
        ready(Ok(()))
    }

    fn query(
        &self,
        request: DirectoryRequest<Bytes, Peer>,
        _: &mut C,
        _: &mut R,
    ) -> impl Future<Output = Result<Result<(), Infallible>, DirectoryRequest<Bytes, Peer>>> {
        ready(Err(request))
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
}

impl Route<SpawnApi<LocalTask>> for Node {
    fn host(&self) -> &Host<SpawnApi<LocalTask>, Self> {
        &self.spawner
    }
}

impl Route<DoublerApi> for Node {
    fn host(&self) -> &Host<DoublerApi, Self> {
        &self.doublers
    }
}

fn report(silo: &'static Node, undeliverable: &Undeliverable<Peer>) {
    let _test_gone = silo.lost.send(undeliverable.clone());
}

const RESPONSE_TIMEOUT: Duration = Duration::from_secs(5);

/// Start a silo on `binding` that serves its frames and looks every grain up
/// at `elsewhere`, or hosts doublers itself without one.
fn start(
    binding: &TokioLocal,
    elsewhere: Option<Peer>,
) -> (Peer, Client<Node>, UnboundedReceiver<Undeliverable<Peer>>) {
    let settings = TonicConfig::builder()
        .bind(SocketAddr::from(([127, 0, 0, 1], 0)))
        .build();
    let listener = Listener::bind(&settings, teatro_tokio::entropy).unwrap();
    let me = listener.me().clone();
    let config = HostConfig::default;
    let mut boot = Boot::new();
    boot.on_undelivered(report);
    let mut exposed = Exposed::new();
    let doublers = if elsewhere.is_some() {
        local::host_remote(&mut boot, config())
    } else {
        local::expose::<DoublerApi, Node>(&mut exposed);
        local::host_stateless::<Doubler, _>(&mut boot, config())
    };
    let joining = Joining {
        me: me.clone(),
        codec: Postcard,
        entropy: teatro_tokio::entropy,
        config: ClusterConfig::default(),
        links: local::pin_all(&mut boot, config(), TonicLink::new(me.clone(), &settings)),
        directory: local::pin_all(&mut boot, config(), Always(elsewhere)),
    };
    let (lost, losses) = unbounded_channel();
    let silo: &'static Node = Box::leak(Box::new(Node {
        binding: binding.clone(),
        config: SiloConfig::builder()
            .response_timeout(RESPONSE_TIMEOUT)
            .build(),
        network: local::network(&mut boot, joining, exposed),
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

async fn double(client: Client<Node>, value: u32) -> Result<u32, NoReply> {
    client
        .request_local(&GrainId::<DoublerApi>::new(1), Double(value))
        .await
        .map_err(|_undelivered| NoReply)?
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
async fn calls_to_an_earlier_incarnation_answer_no_reply_early() {
    let binding = TokioLocal::current().unwrap();
    binding
        .run_until(async {
            let (host, _, _losses) = start(&binding, None);
            let earlier = Peer {
                incarnation: host.incarnation.wrapping_add(1),
                ..host
            };
            let (_, client, _losses) = start(&binding, Some(earlier));
            let asked = Instant::now();
            assert_eq!(double(client, 21).await, Err(NoReply));
            assert!(asked.elapsed() < RESPONSE_TIMEOUT);
        })
        .await;
}

#[tokio::test]
async fn calls_to_unreachable_silos_answer_no_reply_early() {
    let binding = TokioLocal::current().unwrap();
    binding
        .run_until(async {
            let (_, client, _losses) = start(&binding, Some(nobody()));
            let asked = Instant::now();
            assert_eq!(double(client, 21).await, Err(NoReply));
            assert!(asked.elapsed() < RESPONSE_TIMEOUT);
        })
        .await;
}

#[tokio::test]
async fn one_way_messages_links_could_not_carry_are_reported() {
    let binding = TokioLocal::current().unwrap();
    binding
        .run_until(async {
            let (me, client, mut losses) = start(&binding, Some(nobody()));
            let doubler = GrainId::<DoublerApi>::new(1);
            client.post_local(&doubler, Double(21)).await.unwrap();
            let lost = timeout(RESPONSE_TIMEOUT, losses.recv())
                .await
                .unwrap()
                .unwrap();
            assert_eq!(lost.origin, me);
            assert_eq!(lost.header.message, Fingerprint::message::<Double>());
        })
        .await;
}

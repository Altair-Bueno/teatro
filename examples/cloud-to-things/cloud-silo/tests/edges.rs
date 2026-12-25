//! A cloud that requires a login of its etcd, and edges that hold none: each
//! is a domain of its own, known to the cloud by its certificate alone.

#![expect(clippy::unwrap_used, reason = "tests fail loudly")]

use core::future::Future;
use core::net::Ipv4Addr;
use core::net::SocketAddr;
use core::time::Duration;

use cloud_to_things_api::ClimateApi;
use cloud_to_things_api::DeviceApi;
use cloud_to_things_api::DeviceId;
use cloud_to_things_api::GatewayApi;
use cloud_to_things_api::GetClimate;
use cloud_to_things_api::GetDevicePower;
use cloud_to_things_api::GetLostCommands;
use cloud_to_things_api::GetPower;
use cloud_to_things_api::InstallationApi;
use cloud_to_things_api::InstallationId;
use cloud_to_things_api::PostPower;
use cloud_to_things_api::Power;
use cloud_to_things_api::Reading;
use cloud_to_things_api::RefreshPower;
use cloud_to_things_api::SetPower;
use cloud_to_things_api::SupportApi;
use cloud_to_things_api::Telemetry;
use cloud_to_things_cloud_silo::CloudSilo;
use cloud_to_things_cloud_silo::Publishers;
use cloud_to_things_edge::device::DeviceConfig;
use cloud_to_things_edge_silo::EdgeSilo;
use cloud_to_things_edge_silo::unit::SimulatedUnit;
use cloud_to_things_runtime::Deployment;
use cloud_to_things_runtime::EdgeDeployment;
use cloud_to_things_runtime::Exit;
use cloud_to_things_runtime::access::Access;
use cloud_to_things_runtime::ask;
use cloud_to_things_runtime::certificates::Authority;
use cloud_to_things_runtime::certificates::CLOUD_IDENTITY;
use cloud_to_things_runtime::certificates::Certified;
use cloud_to_things_runtime::certificates::Validity;
use cloud_to_things_runtime::certificates::edge_identity;
use cloud_to_things_runtime::edges::EdgeSpec;
use cloud_to_things_runtime::edges::Edges as _;
use cloud_to_things_runtime::silo;
use etcd_client::Client;
use etcd_client::ConnectOptions;
use rstest::rstest;
use teatro::CallError;
use teatro::GrainId;
use teatro::Refusal;
use teatro::runtime::Fingerprint;
use teatro::system::Loss;
use teatro::system::Publish;
use teatro::system::SpawnApi;
use teatro::system::StreamApi;
use teatro::system::TopicApi;
use teatro_etcd::Credentials;
use teatro_etcd::EtcdConfig;
use teatro_fixtures::Etcd;
use teatro_fixtures::Patience;
use teatro_fixtures::etcd;
use teatro_postcard::Postcard;
use teatro_router::authenticate::Identity;
use teatro_router::authorize::AttributesApi;
use teatro_router::authorize::FindAttributes;
use teatro_router::beyond::Alone;
use teatro_router::beyond::Beyond;
use teatro_router::beyond::RouteTable;
use teatro_router::beyond::Routes;
use teatro_router::beyond::RoutesApi;
use teatro_silo::Boot;
use teatro_silo::ClusterConfig;
use teatro_silo::Drained;
use teatro_silo::HostConfig;
use teatro_silo::Joining;
use teatro_silo::SendTask;
use teatro_silo::SiloConfig;
use teatro_silo::Undeliverable;
use teatro_silo::shared;
use teatro_tokio::Tokio;
use teatro_tokio::TokioLocal;
use teatro_tonic::Listener;
use teatro_tonic::Peer;
use teatro_tonic::TonicConfig;
use teatro_tonic::TonicLink;
use tokio::runtime::Handle;
use tokio::sync::mpsc::UnboundedReceiver;
use tokio::sync::mpsc::unbounded_channel;
use tokio::time::timeout;

const BASE: &str = "/teatro/hvac";

/// How long anything that has to happen may take before the test fails.
const DEADLINE: Duration = Duration::from_secs(10);

/// Whether `check` holds before the deadline.
async fn eventually<F: Future<Output = bool>>(check: impl FnMut() -> F) -> bool {
    let patience = Patience::builder()
        .within(DEADLINE)
        .every(Duration::from_millis(100))
        .build();
    patience.eventually(check).await
}

fn login(user: &str) -> Credentials {
    Credentials::builder()
        .user(user)
        .password(format!("{user}-placeholder-password"))
        .build()
}

/// Require logins of `endpoint`, with a user for the cloud and none for the
/// edges, and tell that the cloud's works and nothing else does.
async fn provisioned(endpoint: &str) {
    let access = Access::builder()
        .etcd(
            EtcdConfig::builder()
                .endpoints(vec![endpoint.to_owned()])
                .cluster("hvac")
                .build(),
        )
        .root(login("root"))
        .cloud(login("test-cloud"))
        .build();
    let mut admin = Client::connect([endpoint], None).await.unwrap();
    access.provision(&mut admin).await.unwrap();

    let user = login("test-cloud");
    let options = ConnectOptions::new().with_user(user.user(), user.password());
    let mut cloud = Client::connect([endpoint], Some(options)).await.unwrap();
    let installation = Fingerprint::interface::<InstallationApi>().get();
    let row = format!("{BASE}/grains/{installation:016x}/99");
    assert!(cloud.put(row.clone(), "stored", None).await.is_ok());
    assert!(cloud.get(row.clone(), None).await.is_ok());

    let mut nobody = Client::connect([endpoint], None).await.unwrap();
    assert!(nobody.get(row, None).await.is_err());
    assert!(
        nobody
            .put(format!("{BASE}/silos/656467652d31"), "edge-1", None)
            .await
            .is_err()
    );
}

fn replies_within(timeout: Duration) -> SiloConfig {
    SiloConfig::builder().response_timeout(timeout).build()
}

fn deployment(endpoint: &str) -> Deployment {
    Deployment::builder()
        .etcd(
            EtcdConfig::builder()
                .endpoints(vec![endpoint.to_owned()])
                .cluster("hvac")
                .credentials(login("test-cloud"))
                .ttl_margin(Duration::from_secs(1))
                .build(),
        )
        .cluster(
            ClusterConfig::builder()
                .name("cloud-a")
                .lease(Duration::from_secs(2))
                .renew_every(Duration::from_millis(200))
                .build(),
        )
        .silo(replies_within(Duration::from_secs(2)))
        .grains(
            HostConfig::builder()
                .location_ttl(Some(Duration::from_millis(100)))
                .build(),
        )
        .build()
}

fn loopback(port: u16) -> TonicConfig {
    TonicConfig::builder()
        .bind(SocketAddr::from((Ipv4Addr::LOCALHOST, port)))
        .retry_after(Duration::from_millis(100))
        .build()
}

fn listen(certified: &Certified, port: u16) -> (Listener, TonicConfig) {
    let settings = certified.settings(loopback(port));
    let listener = Listener::bind(&settings, teatro_tokio::seed().unwrap()).unwrap();
    (listener, settings)
}

fn port(listener: &Listener) -> u16 {
    let endpoint = &listener.me().endpoint;
    endpoint.rsplit(':').next().unwrap().parse().unwrap()
}

fn certify(authority: &Authority, identity: &str) -> Certified {
    authority
        .certify(identity, "127.0.0.1", &Validity::default())
        .unwrap()
}

fn spec(number: u64, port: u16) -> EdgeSpec {
    EdgeSpec::new(
        &format!("edge-{number}"),
        &format!("https://127.0.0.1:{port}"),
        vec![(DeviceId(number), InstallationId(1))],
    )
    .unwrap()
}

/// An edge and the switches of its unit.
struct Edge {
    silo: EdgeSilo,
    port: u16,
    switched: UnboundedReceiver<Power>,
    losses: UnboundedReceiver<Undeliverable<Peer>>,
}

/// Start the edge of device `number`, listening at `socket`, which knows the
/// cloud at `cloud`.
async fn edge(
    binding: &TokioLocal,
    number: u64,
    (listener, settings): (Listener, TonicConfig),
    cloud: &str,
) -> Edge {
    let port = port(&listener);
    let (switch, switched) = unbounded_channel();
    let unit = SimulatedUnit::new(18, 24, switch);
    let devices = DeviceConfig::builder()
        .sample_every(Duration::from_millis(50))
        .build();
    let border = cloud_to_things_edge_silo::Border {
        listener,
        settings,
        clouds: vec![cloud.to_owned()],
    };
    let mut silo = EdgeSilo::start(
        binding,
        &EdgeDeployment::builder()
            .silo(replies_within(Duration::from_secs(2)))
            .build(),
        border,
        devices,
        ":memory:",
        vec![(DeviceId(number), unit)],
    )
    .await
    .unwrap();
    let losses = silo.undelivered.take().unwrap();
    Edge {
        silo,
        port,
        switched,
        losses,
    }
}

/// A cloud with the edges of devices 1 and 2.
struct World {
    cloud: CloudSilo,
    /// The address edges reach the cloud at.
    border: String,
    binding: TokioLocal,
    authority: Authority,
    one: Edge,
    two: Edge,
}

impl World {
    async fn edge(&self, number: u64, port: u16) -> Edge {
        let certified = certify(&self.authority, &edge_identity(&format!("edge-{number}")));
        let socket = listen(&certified, port);
        edge(&self.binding, number, socket, &self.border).await
    }

    /// Whether the cloud's border would authenticate the certificate of the
    /// edge `name`, whatever it may then do.
    async fn lets_in(&self, name: &str) -> bool {
        let identity = Identity(edge_identity(name).into_bytes());
        let find = FindAttributes { identity };
        let client = self.cloud.client();
        let found = ask::<AttributesApi<Publishers>, _, _>(client, (), find).await;
        found.unwrap().is_some()
    }

    /// The power of `device`, asked from the cloud.
    async fn power(&self, device: u64) -> Result<Option<Power>, CallError> {
        let asked = ask::<DeviceApi, _, _>(self.cloud.client(), DeviceId(device), GetPower);
        timeout(DEADLINE, asked).await.unwrap()
    }

    async fn reaches(&self, device: u64) -> bool {
        eventually(|| async { self.power(device).await.is_ok() }).await
    }

    async fn post(&self, device: u64, power: Power) -> Result<(), CallError> {
        let post = PostPower {
            device: DeviceId(device),
            power,
        };
        let posted = ask::<GatewayApi, _, _>(self.cloud.client(), InstallationId(1), post);
        timeout(DEADLINE, posted).await.unwrap()
    }

    async fn climate(&self) -> Vec<(DeviceId, Reading)> {
        ask::<ClimateApi, _, _>(self.cloud.client(), InstallationId(1), GetClimate)
            .await
            .unwrap_or_default()
    }

    /// Whether the climate hears `celsius` of `device`, published by `edge`.
    async fn heard_from(&self, edge: &Edge, device: u64, celsius: i8) -> bool {
        let mut revision = 1 << 40;
        eventually(|| {
            revision += 1;
            let next = reading(revision, celsius);
            async move {
                publish(edge, device, next).await;
                self.heard(device, celsius).await
            }
        })
        .await
    }

    /// Whether the climate heard `celsius` of `device`.
    async fn heard(&self, device: u64, celsius: i8) -> bool {
        let climate = self.climate().await;
        climate
            .iter()
            .any(|(id, reading)| id.0 == device && reading.celsius == celsius)
    }
}

/// Shut `silo` down, losing nothing.
async fn ends(silo: EdgeSilo) {
    assert_eq!(silo.end(Exit::ShutDown).await, Drained::default());
}

const fn reading(revision: u64, celsius: i8) -> Reading {
    Reading { revision, celsius }
}

async fn switched(edge: &mut Edge) -> Power {
    timeout(DEADLINE, edge.switched.recv())
        .await
        .unwrap()
        .unwrap()
}

/// The next message of the telemetry of `edge` that the cloud refused.
async fn refused(edge: &mut Edge) -> Undeliverable<Peer> {
    let streams = Fingerprint::interface::<StreamApi<Telemetry>>();
    loop {
        let lost = timeout(DEADLINE, edge.losses.recv())
            .await
            .unwrap()
            .unwrap();
        if lost.loss == Loss::Refused && lost.header.interface == streams {
            return lost;
        }
    }
}

/// Publish `reading` as a grain of `edge` would, on the stream of `device`.
async fn publish(edge: &Edge, device: u64, reading: Reading) {
    let stream = GrainId::<TopicApi<Telemetry>>::new(DeviceId(device));
    let client = edge.silo.client();
    assert!(client.post_local(&stream, Publish(reading)).await.is_ok());
}

/// Run `scenario` with a cloud and the edges of devices 1 and 2.
async fn together(server: &Etcd, scenario: impl AsyncFnOnce(World)) {
    let endpoint = server.endpoint();
    Box::pin(provisioned(endpoint)).await;
    let authority = Authority::new().unwrap();
    let edges: Vec<_> = [1, 2]
        .into_iter()
        .map(|number| {
            let certified = certify(&authority, &edge_identity(&format!("edge-{number}")));
            listen(&certified, 0)
        })
        .collect();
    let specs = vec![spec(1, port(&edges[0].0)), spec(2, port(&edges[1].0))];
    let (listener, settings) = listen(&certify(&authority, CLOUD_IDENTITY), 0);
    let border = cloud_to_things_cloud_silo::Border::builder()
        .listener(listener)
        .settings(settings)
        .edges(specs)
        .build();
    let cloud = CloudSilo::start(&deployment(endpoint), border)
        .await
        .unwrap();
    let address = cloud.border.endpoint.clone();
    let binding = TokioLocal::current().unwrap();
    binding
        .run_until(Box::pin(async {
            let mut edges = edges.into_iter();
            let one = edge(&binding, 1, edges.next().unwrap(), &address).await;
            let two = edge(&binding, 2, edges.next().unwrap(), &address).await;
            let world = World {
                cloud,
                border: address,
                binding: binding.clone(),
                authority,
                one,
                two,
            };
            scenario(world).await;
        }))
        .await;
}

#[rstest]
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn the_cloud_reaches_the_devices_of_its_edges_and_hears_them(
    #[future(awt)] etcd: Option<Etcd>,
) {
    let Some(server) = etcd else {
        return;
    };
    Box::pin(together(&server, async |mut world| {
        assert!(world.reaches(1).await);
        assert!(world.reaches(2).await);

        assert_eq!(world.post(1, Power::On).await, Ok(()));
        assert_eq!(switched(&mut world.one).await, Power::On);
        assert_eq!(world.power(1).await, Ok(Some(Power::On)));

        // Behind the installation's back, so that only an outcome tells it.
        let device = GrainId::<DeviceApi>::new(DeviceId(1));
        let off = SetPower { power: Power::Off };
        assert!(world.cloud.client().post_local(&device, off).await.is_ok());
        assert_eq!(switched(&mut world.one).await, Power::Off);
        let refresh = RefreshPower {
            device: DeviceId(1),
        };
        let client = world.cloud.client();
        let refreshed = ask::<InstallationApi, _, _>(client, InstallationId(1), refresh).await;
        assert_eq!(refreshed, Ok(()));
        let known = eventually(|| async {
            let get = GetDevicePower {
                device: DeviceId(1),
            };
            let client = world.cloud.client();
            let known = ask::<InstallationApi, _, _>(client, InstallationId(1), get).await;
            known == Ok(Some(Power::Off))
        });
        assert!(known.await);

        // A sensor publishes only a change, and the climate may follow its
        // device after the first one, so the unit is switched until it shows.
        let mut power = Power::Off;
        let heard = eventually(|| {
            power = match power {
                Power::Off => Power::On,
                Power::On => Power::Off,
            };
            let switch = power;
            let world = &world;
            async move {
                let _refused_is_retried = world.post(1, switch).await;
                let _refused_is_retried = world.post(2, switch).await;
                let climate = world.climate().await;
                [1, 2]
                    .iter()
                    .all(|&device| climate.iter().any(|(id, _)| id.0 == device))
            }
        });
        assert!(heard.await);
        ends(world.one.silo).await;
        ends(world.two.silo).await;
        assert!(world.cloud.shut_down().await.is_clean());
    }))
    .await;
}

silo! {
    /// A silo outside every domain, which names the cloud's border for the
    /// installations and an edge's for the devices.
    Intruder on Tokio {
        spawner: SpawnApi<SendTask>,
        installations: InstallationApi,
        devices: DeviceApi,
        telemetry_streams: StreamApi<Telemetry>,
        table: RoutesApi<Peer>,
    }
}

/// A silo presenting `certified`, which calls installations at `cloud`, and
/// the device of `edge` there.
fn intruder(
    certified: &Certified,
    cloud: &str,
    edge: (u64, u16),
) -> (&'static Intruder, teatro_silo::Running<Intruder>) {
    let at = |endpoint: String| Peer {
        endpoint,
        incarnation: 0,
    };
    let (device, port) = edge;
    let key = postcard::to_allocvec(&DeviceId(device)).unwrap();
    let routes = Routes::new()
        .every::<InstallationApi>(at(cloud.to_owned()), [])
        .every::<StreamApi<Telemetry>>(at(cloud.to_owned()), [])
        .key::<DeviceApi>(key, at(format!("https://127.0.0.1:{port}")), []);
    let settings = certified.settings(loopback(0));
    let mut boot = Boot::new();
    let config = HostConfig::default;
    let me = at("https://intruder.invalid:1".to_owned());
    let seed = teatro_tokio::seed().unwrap();
    let joining = Joining {
        me: me.clone(),
        codec: Postcard,
        seed,
        config: ClusterConfig::default(),
        links: shared::pin_all(&mut boot, config(), TonicLink::new(me, &settings)),
        directory: shared::pin_all(&mut boot, config(), Beyond::new(seed, Alone::new())),
    };
    let (undelivered, _reports) = unbounded_channel();
    let silo: &'static Intruder = Box::leak(Box::new(Intruder {
        binding: Tokio::new(Handle::current()),
        config: SiloConfig::default(),
        spawner: shared::spawner(&mut boot, config()),
        installations: shared::host_remote(&mut boot, config()),
        devices: shared::host_remote(&mut boot, config()),
        telemetry_streams: shared::host_remote(&mut boot, config()),
        table: shared::pin_all(&mut boot, config(), RouteTable::new(routes)),
        network: shared::network(&mut boot, joining),
        undelivered,
    }));
    let running = boot.start(silo).unwrap();
    (silo, running)
}

/// What a silo presenting `certified` gets of an installation in the cloud
/// and of the device of `edge`.
async fn intrude(
    certified: &Certified,
    cloud: &str,
    edge: (u64, u16),
) -> (
    Result<Option<Power>, CallError>,
    Result<Option<Power>, CallError>,
) {
    let (silo, _running) = intruder(certified, cloud, edge);
    let client = teatro_silo::Client::new(silo);
    let get = GetDevicePower {
        device: DeviceId(1),
    };
    let installation = ask::<InstallationApi, _, _>(client, InstallationId(1), get);
    let installation = timeout(DEADLINE, installation).await.unwrap();
    let device = ask::<DeviceApi, _, _>(client, DeviceId(edge.0), GetPower);
    let device = timeout(DEADLINE, device).await.unwrap();
    (installation, device)
}

#[rstest]
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_edge_does_nothing_but_what_its_certificate_is_granted(
    #[future(awt)] etcd: Option<Etcd>,
) {
    let Some(server) = etcd else {
        return;
    };
    Box::pin(together(&server, async |mut world| {
        let own = |revision| Reading {
            revision,
            celsius: 42,
        };
        let published = eventually(|| async {
            publish(&world.one, 1, own(1 << 40)).await;
            world.heard(1, 42).await
        });
        assert!(published.await);

        let forged = Reading {
            revision: u64::MAX,
            celsius: 99,
        };
        publish(&world.one, 2, forged).await;
        let _refused = refused(&mut world.one).await;
        assert!(!world.heard(2, 99).await);

        let cloud = certify(&world.authority, CLOUD_IDENTITY);
        let one = certify(&world.authority, &edge_identity("edge-1"));
        let other = Authority::new().unwrap();
        let foreign = |identity: &str| Certified {
            authority: cloud.authority.clone(),
            ..certify(&other, identity)
        };
        let two = (2, world.two.port);
        let nothing = (
            Err(CallError::Refused(Refusal::Other)),
            Err(CallError::Refused(Refusal::Other)),
        );

        // The control: the cloud's certificate reaches the device, though not
        // an installation, which the cloud's border exports to nobody.
        let (installation, device) = intrude(&cloud, &world.border, two).await;
        assert_eq!(installation, Err(CallError::Refused(Refusal::Other)));
        assert!(device.is_ok(), "{device:?}");

        assert_eq!(intrude(&one, &world.border, two).await, nothing);
        let past = Validity::builder().lifetime(Duration::ZERO).build();
        let expired = world
            .authority
            .certify(CLOUD_IDENTITY, "127.0.0.1", &past)
            .unwrap();
        let (installation, device) = intrude(&expired, &world.border, two).await;
        assert!(installation.is_err(), "{installation:?}");
        assert!(device.is_err(), "{device:?}");
        for identity in [CLOUD_IDENTITY.to_owned(), edge_identity("edge-1")] {
            // TLS turns it away, so whether its frame arrived stays unknown.
            let (installation, device) = intrude(&foreign(&identity), &world.border, two).await;
            assert!(installation.is_err(), "{installation:?}");
            assert!(device.is_err(), "{device:?}");
        }
    }))
    .await;
}

#[rstest]
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_edge_that_is_gone_loses_commands_loudly_and_works_again_once_back(
    #[future(awt)] etcd: Option<Etcd>,
) {
    let Some(server) = etcd else {
        return;
    };
    Box::pin(together(&server, async |mut world| {
        assert!(world.reaches(1).await);
        let port = world.one.port;
        let gone = world.edge(3, 0).await;
        let Edge { silo, .. } = core::mem::replace(&mut world.one, gone);
        ends(silo).await;

        assert!(world.power(1).await.is_err());
        let lost = eventually(|| async {
            let _the_installation_fails = world.post(1, Power::On).await;
            let client = world.cloud.client();
            let lost = ask::<SupportApi, _, _>(client, (), GetLostCommands).await;
            lost.is_ok_and(|lost| lost.iter().any(|letter| letter.device == DeviceId(1)))
        });
        assert!(lost.await);
        assert!(world.reaches(2).await);

        world.one = world.edge(1, port).await;
        assert!(world.reaches(1).await);
        assert_eq!(world.post(1, Power::On).await, Ok(()));
        assert_eq!(switched(&mut world.one).await, Power::On);
        // And it samples again: the unit is warm now.
        let warm = eventually(|| world.heard(1, 24)).await;
        assert!(warm);
    }))
    .await;
}

#[rstest]
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_edge_added_or_moved_while_the_cloud_runs_is_reached(#[future(awt)] etcd: Option<Etcd>) {
    let Some(server) = etcd else {
        return;
    };
    Box::pin(together(&server, async |mut world| {
        let mut three = world.edge(3, 0).await;
        assert_eq!(
            world.power(3).await,
            Err(CallError::Refused(Refusal::Other))
        );

        let taken = EdgeSpec::new(
            "edge-3",
            "https://127.0.0.1:1",
            vec![(DeviceId(1), InstallationId(1))],
        );
        assert!(world.cloud.set_edge(taken.unwrap()).await.is_err());

        assert!(world.cloud.set_edge(spec(3, three.port)).await.is_ok());
        assert!(world.reaches(3).await);
        assert_eq!(world.post(3, Power::On).await, Ok(()));
        assert_eq!(switched(&mut three).await, Power::On);
        // Its rights came with it: the climate hears it.
        assert!(world.heard_from(&three, 3, 41).await);

        // Removed, it is let in no more and nothing is routed to it.
        assert!(world.cloud.remove_edge("edge-4").await.is_err());
        while three.losses.try_recv().is_ok() {}
        assert!(world.lets_in("edge-3").await);
        assert!(world.cloud.remove_edge("edge-3").await.is_ok());
        // Revoked, not merely without rights, and saying so again is no error.
        assert!(!world.lets_in("edge-3").await);
        assert!(world.cloud.remove_edge("edge-3").await.is_ok());
        publish(&three, 3, reading(1 << 41, 40)).await;
        let _refused = refused(&mut three).await;
        // The silo forgets where it found the device after a while.
        let forgot = eventually(|| async { world.power(3).await.is_err() });
        assert!(forgot.await);

        // Back, and then with another device in place of the first.
        assert!(world.cloud.set_edge(spec(3, three.port)).await.is_ok());
        assert!(world.lets_in("edge-3").await);
        assert!(world.reaches(3).await);
        assert!(world.heard_from(&three, 3, 39).await);
        let other = EdgeSpec::new(
            "edge-3",
            &format!("https://127.0.0.1:{}", three.port),
            vec![(DeviceId(4), InstallationId(1))],
        );
        while three.losses.try_recv().is_ok() {}
        assert!(world.cloud.set_edge(other.unwrap()).await.is_ok());
        publish(&three, 3, reading(1 << 43, 38)).await;
        let _refused = refused(&mut three).await;

        // Moved: the same certificate at another address keeps its grants.
        assert!(world.reaches(1).await);
        let moved = world.edge(1, 0).await;
        let address = spec(1, moved.port);
        let Edge { silo, .. } = core::mem::replace(&mut world.one, moved);
        ends(silo).await;
        assert!(world.cloud.set_edge(address).await.is_ok());
        assert!(world.reaches(1).await);
        assert_eq!(world.post(1, Power::On).await, Ok(()));
        assert_eq!(switched(&mut world.one).await, Power::On);
        assert!(world.heard_from(&world.one, 1, 42).await);
    }))
    .await;
}

#[rstest]
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_cloud_does_not_start_with_edges_that_contradict_each_other(
    #[future(awt)] etcd: Option<Etcd>,
) {
    let Some(server) = etcd else {
        return;
    };
    let endpoint = server.endpoint();
    Box::pin(provisioned(endpoint)).await;
    let authority = Authority::new().unwrap();
    let shared = EdgeSpec::new(
        "edge-2",
        "https://127.0.0.1:2",
        vec![(DeviceId(1), InstallationId(1))],
    )
    .unwrap();
    let renamed = EdgeSpec {
        name: "edge-1".to_owned(),
        ..spec(2, 2)
    };
    for (second, named) in [(shared, "edge-2"), (renamed, "https://127.0.0.1:2")] {
        let (listener, settings) = listen(&certify(&authority, CLOUD_IDENTITY), 0);
        let border = cloud_to_things_cloud_silo::Border::builder()
            .listener(listener)
            .settings(settings)
            .edges(vec![spec(1, 1), second])
            .build();
        let refused = CloudSilo::start(&deployment(endpoint), border).await;
        let told = refused.unwrap_err().to_string();
        assert!(told.contains("edge-1") && told.contains(named), "{told}");
    }
}

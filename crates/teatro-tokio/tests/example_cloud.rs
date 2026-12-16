//! The cloud grains of the example on the tokio binding, on a
//! multi-thread runtime: the
//! stateless gateway calls the installation, which sends to devices and
//! publishes dead letters.

#![expect(clippy::unwrap_used, reason = "test fixtures fail loudly")]

extern crate alloc;

use core::convert::Infallible;
use core::future::Future;
use core::future::ready;
use core::time::Duration;
use std::sync::mpsc;
use std::time::SystemTime;
use std::time::UNIX_EPOCH;

use example_cloud_to_things::api::DeadLetters;
use example_cloud_to_things::api::DeviceApi;
use example_cloud_to_things::api::DeviceDisconnected;
use example_cloud_to_things::api::DeviceId;
use example_cloud_to_things::api::DeviceRequest;
use example_cloud_to_things::api::GatewayApi;
use example_cloud_to_things::api::GetDevicePower;
use example_cloud_to_things::api::GetPower;
use example_cloud_to_things::api::InstallationApi;
use example_cloud_to_things::api::InstallationId;
use example_cloud_to_things::api::PostPower;
use example_cloud_to_things::api::Power;
use example_cloud_to_things::api::RefreshPower;
use example_cloud_to_things::api::SetPower;
use example_cloud_to_things::api::Timestamp;
use example_cloud_to_things::api::VerifyPower;
use example_cloud_to_things::cloud::Gateway;
use example_cloud_to_things::cloud::Installation;
use teatro::Accepts;
use teatro::Activated;
use teatro::Activation;
use teatro::Clock;
use teatro::Grain;
use teatro::GrainId;
use teatro::GrainInterface;
use teatro::Message;
use teatro::NoReply;
use teatro::Pinned;
use teatro::runtime::Access;
use teatro::runtime::Dispatch;
use teatro::runtime::Respond;
use teatro::system::Publish;
use teatro::system::SpawnApi;
use teatro::system::StoreApi;
use teatro::system::TopicApi;
use teatro_silo::Boot;
use teatro_silo::Client;
use teatro_silo::Host;
use teatro_silo::HostConfig;
use teatro_silo::Route;
use teatro_silo::SendTask;
use teatro_silo::Silo;
use teatro_silo::SiloConfig;
use teatro_silo::shared;
use teatro_tokio::MemoryStore;
use teatro_tokio::Tokio;

/// What the test observes of the stub grains.
struct Wires {
    commands: mpsc::Receiver<(DeviceId, Power)>,
    letters: mpsc::Receiver<DeviceDisconnected>,
}

/// Devices that keep the commands they were given, report each on a
/// channel, and report the power they were told.
struct Devices {
    commands: Vec<(DeviceId, Power)>,
    seen: mpsc::Sender<(DeviceId, Power)>,
}

impl Grain for Devices {
    type Interface = DeviceApi;
    type Error = Infallible;
}

impl Pinned for Devices {}

impl<C, R> Dispatch<C, R> for Devices
where
    C: Activation<Interface = DeviceApi>,
    R: Respond<SetPower> + Respond<GetPower> + Respond<VerifyPower> + Respond<Activated>,
{
    fn access(_: &DeviceRequest) -> Access {
        Access::Write
    }

    fn dispatch(
        &mut self,
        request: DeviceRequest,
        cx: &mut C,
        responder: &mut R,
    ) -> impl Future<Output = Result<(), Infallible>> + Send {
        let device = *cx.id().key();
        match request {
            DeviceRequest::SetPower(SetPower(power)) => {
                self.commands.push((device, power));
                let _test_gone = self.seen.send((device, power));
                Respond::<SetPower>::respond(responder, ());
            }
            DeviceRequest::GetPower(_) => {
                let last = self
                    .commands
                    .iter()
                    .rev()
                    .find(|(d, _)| *d == device)
                    .map(|(_, p)| *p);
                Respond::<GetPower>::respond(responder, last.map(|_| Power::Off));
            }
            DeviceRequest::VerifyPower(_) => Respond::<VerifyPower>::respond(responder, ()),
            DeviceRequest::Activated(_) => Respond::<Activated>::respond(responder, ()),
        }
        ready(Ok(()))
    }

    fn query(
        &self,
        request: DeviceRequest,
        _: &mut C,
        _: &mut R,
    ) -> impl Future<Output = Result<Result<(), Infallible>, DeviceRequest>> + Send {
        ready(Err(request))
    }
}

/// The dead-letter streams, reporting what is published on a channel.
struct Letters(mpsc::Sender<DeviceDisconnected>);

impl Grain for Letters {
    type Interface = TopicApi<DeadLetters>;
    type Error = Infallible;
}

impl Pinned for Letters {}

impl<C, R: Respond<Publish<DeadLetters>>> Dispatch<C, R> for Letters {
    fn access(_: &Publish<DeadLetters>) -> Access {
        Access::Write
    }

    fn dispatch(
        &mut self,
        Publish(letter): Publish<DeadLetters>,
        _: &mut C,
        responder: &mut R,
    ) -> impl Future<Output = Result<(), Infallible>> + Send {
        let _test_gone = self.0.send(letter);
        Respond::<Publish<DeadLetters>>::respond(responder, ());
        ready(Ok(()))
    }

    fn query(
        &self,
        request: Publish<DeadLetters>,
        _: &mut C,
        _: &mut R,
    ) -> impl Future<Output = Result<Result<(), Infallible>, Publish<DeadLetters>>> + Send {
        ready(Err(request))
    }
}

struct Cloud {
    binding: Tokio,
    config: SiloConfig,
    spawner: Host<SpawnApi<SendTask>, Self>,
    gateways: Host<GatewayApi, Self>,
    installations: Host<InstallationApi, Self>,
    store: Host<StoreApi<Installation>, Self>,
    devices: Host<DeviceApi, Self>,
    letters: Host<TopicApi<DeadLetters>, Self>,
}

impl Silo for Cloud {
    type Binding = Tokio;
    type Config = SiloConfig;
    type Cluster = teatro_silo::Standalone;

    fn binding(&self) -> &Tokio {
        &self.binding
    }

    fn config(&self) -> &SiloConfig {
        &self.config
    }
}

impl Clock for Cloud {
    type Instant = Timestamp;

    fn now(&self) -> Timestamp {
        Timestamp(
            SystemTime::now()
                .duration_since(UNIX_EPOCH)
                .unwrap_or_default(),
        )
    }
}

macro_rules! routes {
    ($($interface:ty => $field:ident),* $(,)?) => {
        $(
            impl Route<$interface> for Cloud {
                fn host(&self) -> &Host<$interface, Self> {
                    &self.$field
                }
            }
        )*
    };
}

routes! {
    SpawnApi<SendTask> => spawner,
    GatewayApi => gateways,
    InstallationApi => installations,
    StoreApi<Installation> => store,
    DeviceApi => devices,
    TopicApi<DeadLetters> => letters,
}

const ONLINE: DeviceId = DeviceId(7);
const OFFLINE: DeviceId = DeviceId(8);
const HOME: InstallationId = InstallationId(1);

fn cloud() -> (Client<Cloud>, Wires) {
    let (seen, commands) = mpsc::channel();
    let (published, letters) = mpsc::channel();
    let mut boot = Boot::new();
    let silo: &'static Cloud = Box::leak(Box::new(Cloud {
        binding: Tokio::current().unwrap(),
        config: SiloConfig::builder()
            .response_timeout(Duration::from_secs(2))
            .build(),
        spawner: shared::spawner(&mut boot, HostConfig::default()),
        gateways: shared::host_stateless::<Gateway, _>(&mut boot, HostConfig::default()),
        installations: shared::host_virtual::<Installation, _>(&mut boot, HostConfig::default()),
        store: shared::pin_all(
            &mut boot,
            HostConfig::default(),
            MemoryStore::<Installation>::default(),
        ),
        devices: shared::pin(
            &mut boot,
            HostConfig::default(),
            [(
                ONLINE,
                Devices {
                    commands: Vec::new(),
                    seen,
                },
            )],
        ),
        letters: shared::pin_all(&mut boot, HostConfig::default(), Letters(published)),
    }));
    assert!(boot.start(silo).is_ok(), "the binding refused a grain");
    (Client::new(silo), Wires { commands, letters })
}

async fn ask<I, M>(client: Client<Cloud>, key: I::Key, msg: M) -> Result<M::Reply, NoReply>
where
    Cloud: Route<I>,
    I: Accepts<M>
        + GrainInterface<
            Key: core::hash::Hash,
            Placement: teatro_silo::Sends<Cloud, I, M> + teatro_silo::Awaits<Cloud, I, M>,
        >,
    M: Message<Reply: Send>,
{
    let awaiting = client
        .request_local(&GrainId::<I>::new(key), msg)
        .await
        .map_err(|_| NoReply)?;
    awaiting.reply().await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn the_gateway_switches_a_device_through_its_installation() {
    let (client, wires) = cloud();
    let post = PostPower {
        device: ONLINE,
        power: Power::On,
    };
    assert_eq!(ask::<GatewayApi, _>(client, HOME, post).await, Ok(()));
    assert_eq!(
        wires
            .commands
            .recv_timeout(Duration::from_secs(2))
            .into_iter()
            .collect::<Vec<_>>(),
        [(ONLINE, Power::On)]
    );
    let get = GetDevicePower { device: ONLINE };
    assert_eq!(
        ask::<InstallationApi, _>(client, HOME, get).await,
        Ok(Some(Power::On))
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_unreachable_device_gets_a_dead_letter_and_no_state() {
    let (client, wires) = cloud();
    let post = PostPower {
        device: OFFLINE,
        power: Power::On,
    };
    assert_eq!(ask::<GatewayApi, _>(client, HOME, post).await, Err(NoReply));
    let letters: Vec<_> = wires
        .letters
        .recv_timeout(Duration::from_secs(2))
        .into_iter()
        .collect();
    assert_eq!(letters.len(), 1);
    assert_eq!(
        (letters[0].installation, letters[0].device),
        (HOME, OFFLINE)
    );
    let get = GetDevicePower { device: OFFLINE };
    assert_eq!(ask::<InstallationApi, _>(client, HOME, get).await, Ok(None));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_refresh_records_the_power_the_device_reports() {
    let (client, _wires) = cloud();
    let post = PostPower {
        device: ONLINE,
        power: Power::On,
    };
    assert_eq!(ask::<GatewayApi, _>(client, HOME, post).await, Ok(()));
    let refresh = RefreshPower { device: ONLINE };
    assert_eq!(
        ask::<InstallationApi, _>(client, HOME, refresh).await,
        Ok(())
    );
    let get = GetDevicePower { device: ONLINE };
    let mut reported = None;
    for _ in 0..50 {
        tokio::time::sleep(Duration::from_millis(10)).await;
        let power = ask::<InstallationApi, _>(client, HOME, get).await;
        if power == Ok(Some(Power::Off)) {
            reported = Some(power);
            break;
        }
    }
    assert_eq!(reported, Some(Ok(Some(Power::Off))));
}

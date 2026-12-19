//! The rules of the cloud grains, each turn run against a stub context.

use core::future::Future;
use core::future::Ready;
use core::future::ready;
use core::pin::pin;
use core::task::Context;
use core::task::Poll;
use core::task::Waker;
use core::time::Duration;

use example_cloud_to_things::api::DeadLetters;
use example_cloud_to_things::api::DeviceApi;
use example_cloud_to_things::api::DeviceDisconnected;
use example_cloud_to_things::api::DeviceId;
use example_cloud_to_things::api::GatewayApi;
use example_cloud_to_things::api::GetDevicePower;
use example_cloud_to_things::api::InstallationApi;
use example_cloud_to_things::api::InstallationId;
use example_cloud_to_things::api::PostPower;
use example_cloud_to_things::api::Power;
use example_cloud_to_things::api::PowerReported;
use example_cloud_to_things::api::SetDevicePower;
use example_cloud_to_things::api::SetPower;
use example_cloud_to_things::api::Timestamp;
use example_cloud_to_things::climate::Climate;
use example_cloud_to_things::climate::ClimateApi;
use example_cloud_to_things::climate::Follow;
use example_cloud_to_things::climate::GetClimate;
use example_cloud_to_things::climate::TemperatureRead;
use example_cloud_to_things::cloud::Gateway;
use example_cloud_to_things::cloud::Installation;
use example_cloud_to_things::cloud::InstallationError;
use example_cloud_to_things::support::CommandLost;
use example_cloud_to_things::support::GetLostCommands;
use example_cloud_to_things::support::Support;
use example_cloud_to_things::telemetry::Reading;
use example_cloud_to_things::telemetry::Telemetry;
use teatro::Activation;
use teatro::Caller;
use teatro::Clock;
use teatro::GrainId;
use teatro::GrainInterface;
use teatro::Handle as _;
use teatro::Messenger;
use teatro::NoReply;
use teatro::Persist;
use teatro::Persistence;
use teatro::Query;
use teatro::Undelivered;
use teatro::system::Publish;
use teatro::system::Subscriptions;
use teatro::system::TopicApi;

/// Every stub resolves immediately, so one poll finishes a turn.
#[expect(clippy::panic, reason = "a stub that waits is a bug in this test")]
fn run<F: Future>(future: F) -> F::Output {
    match pin!(future).poll(&mut Context::from_waker(Waker::noop())) {
        Poll::Ready(output) => output,
        Poll::Pending => panic!("stub contexts never wait"),
    }
}

/// Cloud silo context for a grain of interface `I`.
struct CloudCx<I: GrainInterface> {
    id: GrainId<I>,
    device_online: bool,
    sent: Vec<(DeviceId, SetPower)>,
    dead_letters: Vec<DeviceDisconnected>,
    calls: Vec<(InstallationId, SetDevicePower)>,
    persisted: Option<Persistence>,
}

impl<I: GrainInterface> CloudCx<I> {
    fn new(key: I::Key) -> Self {
        Self {
            id: GrainId::new(key),
            device_online: true,
            sent: Vec::new(),
            dead_letters: Vec::new(),
            calls: Vec::new(),
            persisted: None,
        }
    }
}

impl<I: GrainInterface> Activation for CloudCx<I> {
    type Interface = I;

    fn id(&self) -> &GrainId<I> {
        &self.id
    }
}

impl<I: GrainInterface> Messenger<DeviceApi, SetPower> for CloudCx<I> {
    fn send(
        &mut self,
        to: &GrainId<DeviceApi>,
        msg: SetPower,
    ) -> impl Future<Output = Result<(), Undelivered<SetPower>>> + Send {
        ready(if self.device_online {
            self.sent.push((*to.key(), msg));
            Ok(())
        } else {
            Err(Undelivered::new(msg))
        })
    }
}

impl<I: GrainInterface> Messenger<TopicApi<DeadLetters>, Publish<DeadLetters>> for CloudCx<I> {
    fn send(
        &mut self,
        _: &GrainId<TopicApi<DeadLetters>>,
        Publish(item): Publish<DeadLetters>,
    ) -> impl Future<Output = Result<(), Undelivered<Publish<DeadLetters>>>> + Send {
        self.dead_letters.push(item);
        ready(Ok(()))
    }
}

impl<I: GrainInterface> Clock for CloudCx<I> {
    type Instant = Timestamp;

    fn now(&self) -> Timestamp {
        Timestamp(Duration::from_mins(29_425_000))
    }
}

impl<I: GrainInterface> Caller<InstallationApi, SetDevicePower> for CloudCx<I> {
    type Pending = Ready<Result<(), NoReply>>;

    fn call(
        &mut self,
        to: &GrainId<InstallationApi>,
        msg: SetDevicePower,
    ) -> impl Future<Output = Result<Self::Pending, Undelivered<SetDevicePower>>> + Send {
        self.calls.push((*to.key(), msg));
        ready(Ok(ready(Ok(()))))
    }
}

impl Persist for CloudCx<ClimateApi> {
    fn persist(&mut self, persistence: Persistence) {
        self.persisted = Some(persistence);
    }
}

impl Subscriptions<Telemetry, ClimateApi, TemperatureRead> for CloudCx<ClimateApi> {
    fn subscribe(
        &mut self,
        _: &DeviceId,
        _: &GrainId<ClimateApi>,
        _: DeviceId,
    ) -> impl Future<Output = Result<(), Undelivered<DeviceId>>> + Send {
        ready(Ok(()))
    }

    fn unsubscribe(
        &mut self,
        _: &DeviceId,
        _: &GrainId<ClimateApi>,
    ) -> impl Future<Output = Result<(), Undelivered<()>>> + Send {
        ready(Ok(()))
    }
}

fn known_power(
    installation: &Installation,
    device: DeviceId,
) -> Result<Option<Power>, InstallationError> {
    let mut cx = CloudCx::<InstallationApi>::new(InstallationId(1));
    run(Query::query(
        installation,
        GetDevicePower { device },
        &mut cx,
    ))
}

#[test]
fn an_installation_records_the_power_its_device_took() {
    let mut cx = CloudCx::<InstallationApi>::new(InstallationId(1));
    let mut installation = Installation::default();
    let set = SetDevicePower {
        device: DeviceId(9),
        power: Power::On,
    };

    run(installation.handle(set, &mut cx)).unwrap();

    assert_eq!(cx.sent, [(DeviceId(9), SetPower { power: Power::On })]);
    assert_eq!(known_power(&installation, DeviceId(9)), Ok(Some(Power::On)));
}

#[test]
fn an_installation_publishes_a_dead_letter_and_keeps_its_state_when_the_device_is_offline() {
    let mut cx = CloudCx::<InstallationApi>::new(InstallationId(1));
    cx.device_online = false;
    let mut installation = Installation::default();
    let set = SetDevicePower {
        device: DeviceId(9),
        power: Power::On,
    };

    let result = run(installation.handle(set, &mut cx));

    assert_eq!(result, Err(InstallationError::DeviceUnreachable));
    assert_eq!(known_power(&installation, DeviceId(9)), Ok(None));
    assert_eq!(cx.dead_letters.len(), 1);
    assert_eq!(cx.dead_letters[0].message, SetPower { power: Power::On });
    assert_eq!(cx.dead_letters[0].installation, InstallationId(1));
}

#[test]
fn an_installation_learns_the_power_its_device_reported() {
    let mut cx = CloudCx::<InstallationApi>::new(InstallationId(1));
    let mut installation = Installation::default();
    let reported = PowerReported {
        device: DeviceId(9),
        power: Ok(Some(Power::On)),
    };

    run(installation.handle(reported, &mut cx)).unwrap();

    assert_eq!(known_power(&installation, DeviceId(9)), Ok(Some(Power::On)));
}

#[test]
fn an_installation_forgets_the_power_of_a_device_that_did_not_answer() {
    let mut cx = CloudCx::<InstallationApi>::new(InstallationId(1));
    let mut installation = Installation::default();
    let set = SetDevicePower {
        device: DeviceId(9),
        power: Power::On,
    };
    run(installation.handle(set, &mut cx)).unwrap();
    let unanswered = PowerReported {
        device: DeviceId(9),
        power: Err(NoReply),
    };

    run(installation.handle(unanswered, &mut cx)).unwrap();

    assert_eq!(known_power(&installation, DeviceId(9)), Ok(None));
}

#[test]
fn a_gateway_calls_the_installation_named_by_its_own_key() {
    let mut cx = CloudCx::<GatewayApi>::new(InstallationId(7));
    let post = PostPower {
        device: DeviceId(3),
        power: Power::Off,
    };

    run(Query::query(&Gateway, post, &mut cx)).unwrap();

    let expected = SetDevicePower {
        device: DeviceId(3),
        power: Power::Off,
    };
    assert_eq!(cx.calls, [(InstallationId(7), expected)]);
}

#[test]
fn climate_keeps_the_latest_reading_and_skips_the_save_of_a_late_one() {
    let mut cx = CloudCx::<ClimateApi>::new(InstallationId(1));
    let mut climate = Climate::default();
    run(climate.handle(
        Follow {
            device: DeviceId(9),
        },
        &mut cx,
    ))
    .unwrap();
    let read = |revision, celsius| TemperatureRead {
        device: DeviceId(9),
        reading: Reading { revision, celsius },
    };

    run(climate.handle(read(2, 21), &mut cx)).unwrap();
    assert_eq!(cx.persisted, Some(Persistence::Defer));
    run(climate.handle(read(1, 19), &mut cx)).unwrap();
    assert_eq!(cx.persisted, Some(Persistence::Skip));

    let latest = run(Query::query(&climate, GetClimate, &mut cx)).unwrap();
    assert_eq!(
        latest,
        [(
            DeviceId(9),
            Reading {
                revision: 2,
                celsius: 21
            }
        )]
    );
}

#[test]
fn climate_ignores_devices_it_does_not_follow() {
    let mut cx = CloudCx::<ClimateApi>::new(InstallationId(1));
    let mut climate = Climate::default();
    let read = TemperatureRead {
        device: DeviceId(9),
        reading: Reading {
            revision: 1,
            celsius: 21,
        },
    };

    run(climate.handle(read, &mut cx)).unwrap();

    assert_eq!(cx.persisted, Some(Persistence::Skip));
    assert_eq!(
        run(Query::query(&climate, GetClimate, &mut cx)),
        Ok(Vec::new())
    );
}

#[test]
fn support_keeps_each_lost_command_once() {
    let mut cx = ();
    let mut support = Support::default();
    let letter = DeviceDisconnected {
        installation: InstallationId(1),
        device: DeviceId(9),
        message: SetPower { power: Power::On },
        at: Timestamp(Duration::from_mins(29_425_000)),
    };

    run(support.handle(CommandLost { letter }, &mut cx)).unwrap();
    run(support.handle(CommandLost { letter }, &mut cx)).unwrap();

    assert_eq!(
        run(Query::query(&support, GetLostCommands, &mut cx)),
        Ok(vec![letter])
    );
}

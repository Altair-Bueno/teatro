//! What the cloud and the edge silos agree on, pinned in snapshots: the
//! fingerprints of the interfaces and messages they send each other, and the
//! bytes of their values. A silo running another version of this crate must
//! still recognise and read all of it, so a change here is a change of the
//! protocol: roll it out in two steps, or mean it and accept the snapshots
//! with `cargo insta review`.

use core::time::Duration;

use cloud_to_things_api::Attend;
use cloud_to_things_api::ClimateApi;
use cloud_to_things_api::CommandLost;
use cloud_to_things_api::DeadLetters;
use cloud_to_things_api::DeviceApi;
use cloud_to_things_api::DeviceDisconnected;
use cloud_to_things_api::DeviceId;
use cloud_to_things_api::Follow;
use cloud_to_things_api::GatewayApi;
use cloud_to_things_api::GetClimate;
use cloud_to_things_api::GetDevicePower;
use cloud_to_things_api::GetLostCommands;
use cloud_to_things_api::GetPower;
use cloud_to_things_api::GetReading;
use cloud_to_things_api::InstallationApi;
use cloud_to_things_api::InstallationId;
use cloud_to_things_api::PostPower;
use cloud_to_things_api::Power;
use cloud_to_things_api::Reading;
use cloud_to_things_api::RefreshPower;
use cloud_to_things_api::SensorApi;
use cloud_to_things_api::SetDevicePower;
use cloud_to_things_api::SetPower;
use cloud_to_things_api::StartSampling;
use cloud_to_things_api::StopSampling;
use cloud_to_things_api::SupportApi;
use cloud_to_things_api::Telemetry;
use cloud_to_things_api::TemperatureRead;
use cloud_to_things_api::Timestamp;
use cloud_to_things_api::Unfollow;
use teatro::system::Publish;
use teatro::system::StreamApi;
use teatro::system::SubscribersApi;
use teatro::system::TopicApi;
use teatro_postcard::Postcard;
use teatro_test::wire::CodecCheck;
use teatro_test::wire::Encodings;
use teatro_test::wire::WireCatalog;

#[test]
fn the_interfaces_keep_their_fingerprints() {
    let wire = WireCatalog::new()
        .interface::<GatewayApi>()
        .interface::<InstallationApi>()
        .interface::<DeviceApi>()
        .interface::<SensorApi>()
        .interface::<ClimateApi>()
        .interface::<SupportApi>()
        .interface::<TopicApi<DeadLetters>>()
        .interface::<StreamApi<DeadLetters>>()
        .interface::<SubscribersApi<DeadLetters, SupportApi, CommandLost>>()
        .interface::<TopicApi<Telemetry>>()
        .interface::<StreamApi<Telemetry>>()
        .interface::<SubscribersApi<Telemetry, ClimateApi, TemperatureRead>>()
        .render();

    insta::assert_snapshot!(wire);
}

const KITCHEN: DeviceId = DeviceId(9);

const READING: Reading = Reading {
    revision: 300,
    celsius: -4,
};

fn lost() -> DeviceDisconnected {
    DeviceDisconnected {
        installation: InstallationId(1),
        device: KITCHEN,
        message: SetPower { power: Power::On },
        at: Timestamp(Duration::new(1_700_000_000, 5)),
    }
}

#[test]
fn the_messages_keep_their_encoding() {
    let encodings = Encodings::new(CodecCheck::builder().codec(Postcard).build())
        .sample(
            "post power",
            &PostPower {
                device: KITCHEN,
                power: Power::On,
            },
        )
        .sample(
            "set device power",
            &SetDevicePower {
                device: KITCHEN,
                power: Power::Off,
            },
        )
        .sample("get device power", &GetDevicePower { device: KITCHEN })
        .sample("refresh power", &RefreshPower { device: KITCHEN })
        .sample("set power", &SetPower { power: Power::On })
        .sample("get power", &GetPower)
        .sample(
            "start sampling",
            &StartSampling {
                every: Duration::new(60, 5),
            },
        )
        .sample("stop sampling", &StopSampling)
        .sample("get reading", &GetReading)
        .sample("follow", &Follow { device: KITCHEN })
        .sample("unfollow", &Unfollow { device: KITCHEN })
        .sample("get climate", &GetClimate)
        .sample("attend", &Attend { device: KITCHEN })
        .sample("get lost commands", &GetLostCommands)
        .sample("installation key", &InstallationId(1))
        .sample("device key", &KITCHEN)
        .sample("dead letter", &Publish::<DeadLetters>(lost()))
        .sample("command lost", &CommandLost { letter: lost() })
        .sample("telemetry", &Publish::<Telemetry>(READING))
        .sample(
            "temperature read",
            &TemperatureRead {
                device: KITCHEN,
                reading: READING,
            },
        );

    insta::assert_snapshot!(encodings.render());
}

#[test]
fn the_replies_keep_their_encoding() {
    let encodings = Encodings::new(CodecCheck::builder().codec(Postcard).build())
        .sample("device power", &Some(Power::On))
        .sample("no device power", &None::<Power>)
        .sample("reading", &Some(READING))
        .sample("climate", &vec![(KITCHEN, READING)])
        .sample("lost commands", &vec![lost()]);

    insta::assert_snapshot!(encodings.render());
}

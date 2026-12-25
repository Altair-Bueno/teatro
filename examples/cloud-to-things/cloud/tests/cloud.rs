//! The rules of the cloud grains, each turn run on a stage.

use core::time::Duration;

use cloud_to_things_cloud::api::Attend;
use cloud_to_things_cloud::api::ClimateApi;
use cloud_to_things_cloud::api::CommandLost;
use cloud_to_things_cloud::api::DeadLetters;
use cloud_to_things_cloud::api::DeviceApi;
use cloud_to_things_cloud::api::DeviceDisconnected;
use cloud_to_things_cloud::api::DeviceId;
use cloud_to_things_cloud::api::Follow;
use cloud_to_things_cloud::api::GetClimate;
use cloud_to_things_cloud::api::GetDevicePower;
use cloud_to_things_cloud::api::GetLostCommands;
use cloud_to_things_cloud::api::GetPower;
use cloud_to_things_cloud::api::InstallationApi;
use cloud_to_things_cloud::api::InstallationId;
use cloud_to_things_cloud::api::PostPower;
use cloud_to_things_cloud::api::Power;
use cloud_to_things_cloud::api::PowerReported;
use cloud_to_things_cloud::api::Reading;
use cloud_to_things_cloud::api::RefreshPower;
use cloud_to_things_cloud::api::SetDevicePower;
use cloud_to_things_cloud::api::SetPower;
use cloud_to_things_cloud::api::SupportApi;
use cloud_to_things_cloud::api::Telemetry;
use cloud_to_things_cloud::api::TemperatureRead;
use cloud_to_things_cloud::api::Timestamp;
use cloud_to_things_cloud::api::Unfollow;
use cloud_to_things_cloud::climate::Climate;
use cloud_to_things_cloud::installation::Gateway;
use cloud_to_things_cloud::installation::Installation;
use cloud_to_things_cloud::installation::InstallationError;
use cloud_to_things_cloud::support::Support;
use teatro::CallError;
use teatro::GrainId;
use teatro::Persistence;
use teatro::Refusal;
use teatro::system::Publish;
use teatro::system::TopicApi;
use teatro_postcard::Postcard;
use teatro_test::Stage;
use teatro_test::wire::CodecCheck;

const NOW: Timestamp = Timestamp(Duration::from_mins(29_425_000));

const HOME: InstallationId = InstallationId(1);

const KITCHEN: DeviceId = DeviceId(9);

fn installation() -> Stage<Installation, Timestamp, CodecCheck<Postcard>> {
    Stage::new(HOME)
        .clock(NOW)
        .codec_check(CodecCheck::builder().codec(Postcard).build())
}

fn device(id: DeviceId) -> GrainId<DeviceApi> {
    GrainId::new(id)
}

fn switch_on(device: DeviceId) -> SetDevicePower {
    SetDevicePower {
        device,
        power: Power::On,
    }
}

#[test]
fn an_installation_records_the_power_its_device_took() {
    let mut stage = installation();

    stage
        .on(switch_on(KITCHEN))
        .sends(&device(KITCHEN), SetPower { power: Power::On })
        .replies(())
        .persists(Persistence::Save)
        .run();

    stage
        .on(GetDevicePower { device: KITCHEN })
        .replies(Some(Power::On))
        .only_reads()
        .run();
}

#[test]
fn an_installation_publishes_a_dead_letter_and_keeps_its_state_when_the_device_is_offline() {
    let mut stage = installation();
    let letter = DeviceDisconnected {
        installation: HOME,
        device: KITCHEN,
        message: SetPower { power: Power::On },
        at: NOW,
    };

    stage
        .on(switch_on(KITCHEN))
        .sends_undelivered(
            &device(KITCHEN),
            SetPower { power: Power::On },
            CallError::Refused(Refusal::Other),
        )
        .sends(
            &GrainId::<TopicApi<DeadLetters>>::new(KITCHEN),
            Publish(letter),
        )
        .fails(InstallationError::DeviceUnreachable)
        .persists(Persistence::Save)
        .run();

    stage
        .on(GetDevicePower { device: KITCHEN })
        .replies(None)
        .run();
}

#[test]
fn an_installation_fails_differently_when_the_dead_letter_is_lost_too() {
    installation()
        .on(switch_on(KITCHEN))
        .sends_undelivered(
            &device(KITCHEN),
            SetPower { power: Power::On },
            CallError::Refused(Refusal::Other),
        )
        .sends_undelivered(
            &GrainId::<TopicApi<DeadLetters>>::new(KITCHEN),
            Publish(DeviceDisconnected {
                installation: HOME,
                device: KITCHEN,
                message: SetPower { power: Power::On },
                at: NOW,
            }),
            CallError::NoReply,
        )
        .fails(InstallationError::DeadLetterLost)
        .run();
}

#[test]
fn an_installation_asks_its_device_for_the_power_to_learn_it_later() {
    installation()
        .on(RefreshPower { device: KITCHEN })
        .calls_into::<_, _, _, PowerReported>(
            &device(KITCHEN),
            GetPower,
            &GrainId::<InstallationApi>::new(HOME),
            KITCHEN,
        )
        .replies(())
        .run();
}

#[test]
fn an_installation_learns_the_power_its_device_reported() {
    let mut stage = installation();

    stage
        .on(PowerReported {
            device: KITCHEN,
            power: Ok(Some(Power::On)),
        })
        .replies(())
        .run();

    stage
        .on(GetDevicePower { device: KITCHEN })
        .replies(Some(Power::On))
        .run();
}

#[test]
fn an_installation_forgets_the_power_of_a_device_that_did_not_answer() {
    let mut stage = installation();
    stage.on(switch_on(KITCHEN)).accepts(|_| true).run();

    stage
        .on(PowerReported {
            device: KITCHEN,
            power: Err(CallError::NoReply),
        })
        .replies(())
        .run();

    stage
        .on(GetDevicePower { device: KITCHEN })
        .replies(None)
        .run();
}

#[test]
fn a_gateway_calls_the_installation_named_by_its_own_key() {
    Stage::<Gateway>::new(InstallationId(7))
        .on(PostPower {
            device: DeviceId(3),
            power: Power::Off,
        })
        .calls(
            &GrainId::<InstallationApi>::new(InstallationId(7)),
            SetDevicePower {
                device: DeviceId(3),
                power: Power::Off,
            },
            Ok(()),
        )
        .replies(())
        .only_reads()
        .run();
}

#[test]
fn a_gateway_reports_an_installation_that_did_not_confirm() {
    Stage::<Gateway>::new(InstallationId(7))
        .on(PostPower {
            device: DeviceId(3),
            power: Power::Off,
        })
        .calls(
            &GrainId::<InstallationApi>::new(InstallationId(7)),
            SetDevicePower {
                device: DeviceId(3),
                power: Power::Off,
            },
            Err(CallError::NoReply),
        )
        .fails(cloud_to_things_cloud::installation::NotApplied)
        .run();
}

fn read(revision: u64, celsius: i8) -> TemperatureRead {
    TemperatureRead {
        device: KITCHEN,
        reading: Reading { revision, celsius },
    }
}

#[test]
fn climate_keeps_the_latest_reading_and_skips_the_save_of_a_late_one() {
    let mut stage = Stage::<Climate>::new(HOME);
    let me = GrainId::<ClimateApi>::new(HOME);

    stage
        .on(Follow { device: KITCHEN })
        .subscribes::<Telemetry, TemperatureRead, _>(KITCHEN, &me, KITCHEN)
        .replies(())
        .persists(Persistence::Save)
        .run();
    stage.on(read(2, 21)).persists(Persistence::Defer).run();
    stage.on(read(1, 19)).persists(Persistence::Skip).run();

    stage
        .on(GetClimate)
        .replies(vec![(
            KITCHEN,
            Reading {
                revision: 2,
                celsius: 21,
            },
        )])
        .run();
}

#[test]
fn climate_ignores_devices_it_does_not_follow() {
    let mut stage = Stage::<Climate>::new(HOME);

    stage.on(read(1, 21)).persists(Persistence::Skip).run();

    stage.on(GetClimate).replies(Vec::new()).run();
}

#[test]
fn climate_forgets_a_device_it_unfollows() {
    let mut stage = Stage::<Climate>::new(HOME);
    let me = GrainId::<ClimateApi>::new(HOME);
    stage.on(Follow { device: KITCHEN }).accepts(|_| true).run();
    stage.on(read(1, 21)).run();

    stage
        .on(Unfollow { device: KITCHEN })
        .unsubscribes::<Telemetry, TemperatureRead, _>(KITCHEN, &me)
        .replies(())
        .run();

    stage.on(GetClimate).replies(Vec::new()).run();
}

#[test]
fn support_subscribes_to_the_dead_letters_of_a_device() {
    Stage::<Support>::new(())
        .on(Attend { device: KITCHEN })
        .subscribes::<DeadLetters, CommandLost, _>(KITCHEN, &GrainId::<SupportApi>::new(()), ())
        .replies(())
        .run();
}

#[test]
fn support_keeps_each_lost_command_once() {
    let mut stage = Stage::<Support>::new(());
    let letter = DeviceDisconnected {
        installation: HOME,
        device: KITCHEN,
        message: SetPower { power: Power::On },
        at: NOW,
    };

    stage.on(CommandLost { letter }).replies(()).run();
    stage.on(CommandLost { letter }).replies(()).run();

    stage.on(GetLostCommands).replies(vec![letter]).run();
}

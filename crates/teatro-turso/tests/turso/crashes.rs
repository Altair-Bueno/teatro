//! The firings run outside of any grain: a panic in them ends the process all
//! the same. The case runs in a child process.

#![expect(
    clippy::unwrap_used,
    clippy::panic,
    reason = "the key panics on purpose, and test fixtures fail loudly"
)]

use core::future::pending;
use core::time::Duration;

use serde::Deserialize;
use serde::Deserializer;
use serde::Serialize;
use teatro::Anywhere;
use teatro::GrainId;
use teatro::runtime::Fingerprint;
use teatro::runtime::Postcard;
use teatro::system::ReminderName;
use teatro::system::SpawnApi;
use teatro_fixtures::part;
use teatro_fixtures::rerun;
use teatro_fixtures::tell;
use teatro_silo::Boot;
use teatro_silo::Client;
use teatro_silo::Cluster;
use teatro_silo::Host;
use teatro_silo::HostConfig;
use teatro_silo::SendTask;
use teatro_silo::Silo;
use teatro_silo::SiloConfig;
use teatro_silo::shared;
use teatro_tokio::Tokio;
use teatro_turso::Known;
use teatro_turso::ReminderConfig;
use teatro_turso::ReminderRow;
use teatro_turso::ReminderTable;
use teatro_turso::ReminderTableApi;
use teatro_turso::ReminderTableConfig;
use teatro_turso::SaveReminder;
use teatro_turso::SendDelivery;
use teatro_turso::WallClock;

/// What the key here panics with.
const PANIC: &str = "a codec panicked on purpose";

/// How long a child process may take, on a busy machine.
const WITHIN: Duration = Duration::from_secs(60);

/// A key that panics while it is decoded.
#[derive(Debug, Clone, PartialEq, Eq, Hash, Serialize)]
struct Fragile;

impl<'de> Deserialize<'de> for Fragile {
    fn deserialize<D: Deserializer<'de>>(_: D) -> Result<Self, D::Error> {
        panic!("{PANIC}");
    }
}

#[teatro::interface(
    name = "turso.crashes.fragile",
    version = 1,
    key = Fragile,
    placement = Anywhere,
    derive(Debug, Serialize, Deserialize),
    mailbox(derive(Debug)),
)]
trait FragileApi {
    fn poke();
}

/// What a silo's frames would carry.
enum Wire {}

impl Cluster for Wire {
    type Codec = Postcard;
    type Buffer = Vec<u8>;
    type Peer = u32;
}

/// A silo keeping reminders of grains that it does not host.
struct Bare {
    binding: Tokio,
    config: SiloConfig,
    spawner: Host<SpawnApi<SendTask>, Self>,
    tables: Host<ReminderTableApi, Self>,
    fragile: Host<FragileApi, Self>,
}

impl Silo for Bare {
    type Binding = Tokio;
    type Cluster = Wire;

    fn binding(&self) -> &Tokio {
        &self.binding
    }

    fn config(&self) -> &SiloConfig {
        &self.config
    }
}

teatro_silo::routes!(Bare {
    SpawnApi<SendTask> => spawner,
    ReminderTableApi => tables,
    FragileApi => fragile,
});

/// Deliver firings, one of which is for a grain whose key panics.
async fn fire() {
    let binding = Tokio::current().unwrap();
    let database = turso::Builder::new_local(":memory:").build().await.unwrap();
    let table = ReminderTable::new(&database, &ReminderTableConfig::default())
        .await
        .unwrap();
    let clock = WallClock::system(&binding);
    let known = Known::<FragileApi, Bare, SendDelivery>::default().knowing::<Poke, _>();
    let (_reminders, firings) =
        teatro_turso::reminders(Postcard, clock, known, &ReminderConfig::default());
    let mut boot = Boot::new();
    let silo: &'static Bare = Box::leak(Box::new(Bare {
        binding,
        config: SiloConfig::default(),
        spawner: shared::spawner(&mut boot, HostConfig::default()),
        tables: shared::pin_all(&mut boot, HostConfig::default(), table),
        fragile: shared::host_remote::<FragileApi, _>(&mut boot, HostConfig::default()),
    }));
    assert!(boot.start(silo).is_ok(), "the binding refused a grain");
    let due = SaveReminder {
        row: ReminderRow {
            interface: Fingerprint::interface::<FragileApi>(),
            key: vec![0],
            name: ReminderName::new("wake"),
        },
        message: Fingerprint::message::<Poke>(),
        payload: Vec::new(),
        due: 0,
        period: None,
    };
    let table = GrainId::<ReminderTableApi>::new(());
    let saved = Client::new(silo).request(&table, due).await.unwrap();
    assert_eq!(saved.reply().await, Ok(()));
    let ended = tokio::spawn(firings.run(silo, pending())).await;
    tell(format_args!("went on {ended:?}"));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_key_that_panics_in_the_firings_ends_the_process() {
    if part().is_some() {
        return fire().await;
    }
    let path = concat!(
        module_path!(),
        "::a_key_that_panics_in_the_firings_ends_the_process"
    );
    let ended = rerun(path, "firings", WITHIN);
    assert!(
        ended.aborted() && ended.stderr.contains(PANIC) && ended.told().is_empty(),
        "{ended:#?}"
    );
}

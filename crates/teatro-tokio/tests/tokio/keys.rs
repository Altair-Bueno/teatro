//! A grain whose key is coarser than its encoding: it runs its write turns and
//! is saved under the key it was activated for, however a message spells it.

#![expect(clippy::unwrap_used, reason = "test fixtures fail loudly")]

use core::convert::Infallible;
use core::future::Future;
use core::future::ready;
use core::hash::Hash;
use core::hash::Hasher;
use core::time::Duration;

use serde::Deserialize;
use serde::Serialize;
use teatro::Activation;
use teatro::Anywhere;
use teatro::ChannelId;
use teatro::Dispatch;
use teatro::Grain;
use teatro::GrainId;
use teatro::Handle;
use teatro::Message;
use teatro::NoReply;
use teatro::Persist;
use teatro::Persistence;
use teatro::Pinned;
use teatro::Settled;
use teatro::Virtual;
use teatro::runtime::Encode;
use teatro::runtime::Fingerprint;
use teatro::system::Attempt;
use teatro::system::Clear;
use teatro::system::Conflict;
use teatro::system::ETag;
use teatro::system::Entry;
use teatro::system::Load;
use teatro::system::Progress;
use teatro::system::Save;
use teatro::system::Saved;
use teatro::system::SpawnApi;
use teatro::system::StoreApi;
use teatro_postcard::Postcard;
use teatro_silo::Boot;
use teatro_silo::Client;
use teatro_silo::Host;
use teatro_silo::HostConfig;
use teatro_silo::LocalTask;
use teatro_silo::Silo;
use teatro_silo::SiloConfig;
use teatro_silo::Standalone;
use teatro_silo::local;
use teatro_tokio::TokioLocal;
use tokio::sync::mpsc::UnboundedSender;
use tokio::sync::mpsc::unbounded_channel;

/// A name that ignores case, but is encoded as it is spelled.
#[derive(Debug, Clone, Serialize, Deserialize)]
struct Name(String);

impl PartialEq for Name {
    fn eq(&self, other: &Self) -> bool {
        self.0.eq_ignore_ascii_case(&other.0)
    }
}

impl Eq for Name {}

impl Hash for Name {
    fn hash<H: Hasher>(&self, state: &mut H) {
        self.0.to_ascii_lowercase().hash(state);
    }
}

/// Have the turn end this way, and answer with how its grain is spelled.
#[derive(Debug, Clone, Serialize, Deserialize, Message)]
#[message(name = "test.keys.end", reply = String)]
struct End {
    cleared: bool,
}

#[teatro::interface(name = "test.keys.desk", version = 1, key = Name, placement = Anywhere)]
trait DeskApi {
    #[accepts]
    fn end(_: End);
}

#[derive(Debug, Clone, Default, Dispatch)]
struct Desk(Settled);

impl Grain for Desk {
    type Interface = DeskApi;
    type Error = NoReply;
}

impl Virtual for Desk {
    fn settled(&mut self) -> Option<&mut Settled> {
        Some(&mut self.0)
    }
}

impl<C: Activation<Interface = DeskApi> + Persist> Handle<End, C> for Desk {
    fn handle(
        &mut self,
        End { cleared }: End,
        cx: &mut C,
    ) -> impl Future<Output = Result<String, NoReply>> {
        if cleared {
            cx.persist(Persistence::Clear);
        }
        ready(Ok(cx.id().key().0.clone()))
    }
}

/// What the store was asked, for the key spelled this way.
#[derive(Debug, PartialEq, Eq)]
enum Asked {
    Load(String),
    Save(String),
    Clear(String),
}

/// A store that tells how the keys are spelled, and takes everything.
#[derive(Debug, Dispatch)]
struct Shelf(UnboundedSender<Asked>);

impl Grain for Shelf {
    type Interface = StoreApi<Desk>;
    type Error = Infallible;
}

impl Pinned for Shelf {}

impl Shelf {
    fn tell<C: Activation<Interface = StoreApi<Desk>>>(
        &self,
        asked: impl FnOnce(String) -> Asked,
        cx: &C,
    ) {
        self.0.send(asked(cx.id().key().key().0.clone())).unwrap();
    }
}

impl<C: Activation<Interface = StoreApi<Desk>>> Handle<Load<Desk>, C> for Shelf {
    fn handle(
        &mut self,
        _: Load<Desk>,
        cx: &mut C,
    ) -> impl Future<Output = Result<Option<(Desk, ETag)>, Infallible>> {
        self.tell(Asked::Load, cx);
        ready(Ok(None))
    }
}

impl<C: Activation<Interface = StoreApi<Desk>>> Handle<Save<Desk>, C> for Shelf {
    fn handle(
        &mut self,
        Save { grain, .. }: Save<Desk>,
        cx: &mut C,
    ) -> impl Future<Output = Result<Saved<Desk>, Infallible>> {
        self.tell(Asked::Save, cx);
        ready(Ok(Saved {
            grain,
            outcome: Ok(ETag(1)),
        }))
    }
}

impl<C: Activation<Interface = StoreApi<Desk>>> Handle<Clear<Desk>, C> for Shelf {
    fn handle(
        &mut self,
        _: Clear<Desk>,
        cx: &mut C,
    ) -> impl Future<Output = Result<Result<(), Conflict>, Infallible>> {
        self.tell(Asked::Clear, cx);
        ready(Ok(Ok(())))
    }
}

struct Office {
    binding: TokioLocal,
    config: SiloConfig,
    spawner: Host<SpawnApi<LocalTask>, Self>,
    desks: Host<DeskApi, Self>,
    shelf: Host<StoreApi<Desk>, Self>,
}

impl Silo for Office {
    type Binding = TokioLocal;
    type Flavor = teatro_silo::binding::Local;
    type Cluster = Standalone<Postcard>;

    fn binding(&self) -> &TokioLocal {
        &self.binding
    }

    fn config(&self) -> &SiloConfig {
        &self.config
    }

    fn codec(&self) -> Option<&Postcard> {
        Some(&Postcard)
    }
}

teatro_silo::routes!(Office {
    SpawnApi<LocalTask> => spawner,
    DeskApi => desks,
    StoreApi<Desk> => shelf,
});

/// The entry of a persistent channel at `position` that brings `end`.
fn entry(position: u64, end: &End) -> Attempt<Vec<u8>> {
    let mut payload = vec![0; 8];
    let written = Encode::<End>::encode(&Postcard, end, &mut payload).unwrap();
    payload.truncate(written);
    Attempt {
        channel: ChannelId::from_bytes([7; 16]),
        limit: Duration::from_secs(60),
        entries: vec![Entry {
            position,
            message: Fingerprint::message::<End>(),
            payload,
            ttl: None,
        }],
    }
}

#[tokio::test]
async fn a_grain_is_saved_under_the_key_of_the_activation() {
    let binding = TokioLocal::current().unwrap();
    let driver = binding.clone();
    let test = async move {
        let (asked, mut heard) = unbounded_channel();
        let mut boot = Boot::new();
        let office: &'static Office = Box::leak(Box::new(Office {
            binding,
            config: SiloConfig::default(),
            spawner: local::spawner(&mut boot, HostConfig::default()),
            desks: local::host_virtual::<Desk, _>(&mut boot, HostConfig::default()),
            shelf: local::pin_all(&mut boot, HostConfig::default(), Shelf(asked)),
        }));
        let _running = boot.start(office).unwrap();
        let client = Client::new(office);
        let [first, other] =
            ["Desk", "desk"].map(|name| GrainId::<DeskApi>::new(Name(name.into())));
        let (save, clear) = (End { cleared: false }, End { cleared: true });
        for (to, end) in [(&first, &save), (&other, &save), (&other, &clear)] {
            let asked = client.request_local(to, end.clone()).await.unwrap();
            assert_eq!(asked.reply().await.as_deref(), Ok("Desk"));
        }
        for (position, end) in [(1, &save), (2, &clear)] {
            let progress = client.attempt_local(&other, entry(position, end)).await;
            let settled = Progress {
                settled: Some(position),
                ..Progress::default()
            };
            assert_eq!(progress, Some(settled));
        }
        let mut told = Vec::new();
        while let Ok(asked) = heard.try_recv() {
            told.push(asked);
        }
        told
    };
    let told = Box::pin(driver.run_until(test)).await;
    let desk = || "Desk".to_owned();
    assert_eq!(told.first(), Some(&Asked::Load(desk())));
    assert_eq!(told.len(), 6, "{told:?}");
    for asked in told {
        let (Asked::Load(key) | Asked::Save(key) | Asked::Clear(key)) = asked;
        assert_eq!(key, desk());
    }
}

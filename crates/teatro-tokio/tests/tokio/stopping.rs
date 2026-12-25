//! A silo stops on the multi-threaded tokio binding while turns run on other
//! threads and clients go on calling from tasks of their own.

use core::future::Future;
use core::future::pending;
use core::future::ready;
use core::time::Duration;
use std::sync::mpsc;
use std::sync::mpsc::Sender;

use futures_util::future::join_all;
use teatro::Anywhere;
use teatro::CallError;
use teatro::Dispatch;
use teatro::Grain;
use teatro::GrainId;
use teatro::Handle;
use teatro::NoReply;
use teatro::Refusal;
use teatro::Virtual;
use teatro::system::SpawnApi;
use teatro::system::StoreApi;
use teatro_silo::Boot;
use teatro_silo::Client;
use teatro_silo::DrainConfig;
use teatro_silo::Host;
use teatro_silo::HostConfig;
use teatro_silo::SendTask;
use teatro_silo::Silo;
use teatro_silo::SiloConfig;
use teatro_silo::shared;
use teatro_tokio::MemoryStore;
use teatro_tokio::Tokio;

/// Tells the test when the grain that keeps it is dropped.
struct Trace(Sender<()>);

impl Drop for Trace {
    fn drop(&mut self) {
        let _test_gone = self.0.send(());
    }
}

#[teatro::interface(name = "test.stopping.guest", version = 1, key = u32, placement = Anywhere)]
trait GuestApi {
    /// Have the grain keep `trace`.
    #[message(name = "test.stopping.keep")]
    fn keep(trace: Trace);
    /// Tell the test that the turn began, which never ends.
    #[message(name = "test.stopping.linger")]
    fn linger(began: Sender<()>);
    /// Do nothing.
    #[message(name = "test.stopping.greet")]
    fn greet();
}

#[derive(Default, Dispatch)]
struct Guest {
    kept: Vec<Trace>,
}

/// The store keeps clones, which are not the grain.
impl Clone for Guest {
    fn clone(&self) -> Self {
        Self::default()
    }
}

impl Grain for Guest {
    type Interface = GuestApi;
    type Error = NoReply;
}

impl Virtual for Guest {}

impl<C> Handle<Keep, C> for Guest {
    fn handle(
        &mut self,
        Keep { trace }: Keep,
        _: &mut C,
    ) -> impl Future<Output = Result<(), NoReply>> {
        self.kept.push(trace);
        ready(Ok(()))
    }
}

impl<C> Handle<Linger, C> for Guest {
    fn handle(
        &mut self,
        Linger { began }: Linger,
        _: &mut C,
    ) -> impl Future<Output = Result<(), NoReply>> {
        let _test_gone = began.send(());
        pending()
    }
}

impl<C> Handle<Greet, C> for Guest {
    fn handle(&mut self, Greet: Greet, _: &mut C) -> impl Future<Output = Result<(), NoReply>> {
        ready(Ok(()))
    }
}

struct Inn {
    binding: Tokio,
    config: SiloConfig,
    spawner: Host<SpawnApi<SendTask>, Self>,
    guests: Host<GuestApi, Self>,
    store: Host<StoreApi<Guest>, Self>,
}

impl Silo for Inn {
    type Binding = Tokio;
    type Flavor = teatro_silo::binding::Shared;
    type Cluster = teatro_silo::Standalone;

    fn binding(&self) -> &Tokio {
        &self.binding
    }

    fn config(&self) -> &SiloConfig {
        &self.config
    }
}

teatro_silo::routes!(Inn {
    SpawnApi<SendTask> => spawner,
    GuestApi => guests,
    StoreApi<Guest> => store,
});
teatro_silo::tasks!(Inn {
    virtual Guest,
});

/// The guests that only keep a trace, and one whose turn never ends.
const GUESTS: u8 = 32;
const LINGERING: u32 = 32;

/// Greet guests until one is refused.
async fn greet_until_refused(client: &Client<Inn>, first: u8) -> CallError {
    for key in (0..GUESTS).cycle().skip(first.into()) {
        let greeted = match client
            .request(&GrainId::<GuestApi>::new(key.into()), Greet)
            .await
        {
            Ok(awaiting) => awaiting.reply().await,
            Err(_handed_back) => Err(CallError::Refused(Refusal::Other)),
        };
        if let Err(error) = greeted {
            return error;
        }
    }
    unreachable!("the guests never run out")
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn stopped_silos_drop_grains_on_every_thread_and_refuse_every_client() {
    let mut boot = Boot::new();
    let silo: &'static Inn = Box::leak(Box::new(Inn {
        binding: Tokio::current().unwrap(),
        config: SiloConfig::default(),
        spawner: shared::spawner(&mut boot, HostConfig::default()),
        guests: shared::host_virtual::<Guest, _>(&mut boot, HostConfig::default()),
        store: shared::pin_all(
            &mut boot,
            HostConfig::default(),
            MemoryStore::<Guest>::default(),
        ),
    }));
    let running = boot.start(silo).unwrap();
    let client = &Client::new(silo);
    let (dropping, drops) = mpsc::channel();
    let kept = (0..=LINGERING).map(|key| {
        let trace = Trace(dropping.clone());
        async move {
            let keep = client.request(&GrainId::<GuestApi>::new(key), Keep { trace });
            keep.await.map_err(drop).unwrap().reply().await
        }
    });
    assert!(join_all(kept).await.iter().all(Result::is_ok));
    let (began, turns) = mpsc::channel();
    let lingering = GrainId::<GuestApi>::new(LINGERING);
    let held = client.request(&lingering, Linger { began }).await;
    let held = held.map_err(drop).unwrap();
    tokio::task::spawn_blocking(move || turns.recv().unwrap())
        .await
        .unwrap();
    let callers: Vec<_> = (0..8)
        .map(|first| {
            let client = client.clone();
            tokio::spawn(async move { greet_until_refused(&client, first).await })
        })
        .collect();
    let window = DrainConfig::builder()
        .window(Some(Duration::from_secs(1)))
        .build();
    let drained = running.stop(window).await;
    assert!(drained.cut_short, "{drained:?}");
    assert_eq!(drops.try_iter().count(), usize::from(GUESTS) + 1);
    assert_eq!(held.reply().await, Err(CallError::NoReply));
    for refused in join_all(callers).await {
        assert_eq!(refused.unwrap(), CallError::Refused(Refusal::Other));
    }
}

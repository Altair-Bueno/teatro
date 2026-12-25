//! Silos written with `silo!`.

use core::future::Future;
use core::future::ready;
use core::num::NonZeroUsize;
use core::time::Duration;
use std::sync::mpsc;

use futures_util::FutureExt as _;
use teatro::Anywhere;
use teatro::CallError;
use teatro::Dispatch;
use teatro::Grain;
use teatro::GrainId;
use teatro::GrainInterface;
use teatro::Handle;
use teatro::LocalDispatch;
use teatro::LocalHandle;
use teatro::Message;
use teatro::NoReply;
use teatro::Query;
use teatro::Receives;
use teatro::Refusal;
use teatro::system::Clear;
use teatro::system::Conflict;
use teatro::system::ETag;
use teatro::system::Load;
use teatro::system::Save;
use teatro::system::Saved;
use teatro::system::Spawn;
use teatro::system::SpawnApi;
use teatro::system::StoreApi;
use teatro_silo as renamed;
use teatro_silo::Awaits;
use teatro_silo::Capacity;
use teatro_silo::PinsAll;
use teatro_silo::Sends;
use teatro_silo::binding::Binding;
use teatro_silo::binding::Flavor;
use teatro_silo::binding::Local;
use teatro_silo::binding::LocalTask;
use teatro_silo::binding::SpawnLocal;
use teatro_silo::binding::Threading;
use teatro_silo::host::Host;
use teatro_silo::host::HostConfig;
use teatro_silo::host::StoredConfig;
use teatro_silo::lifecycle::Boot;
use teatro_silo::lifecycle::DrainConfig;
use teatro_silo::part::Keyed;
use teatro_silo::part::Part;
use teatro_silo::part::Pinned;
use teatro_silo::part::Pool;
use teatro_silo::part::Remote;
use teatro_silo::part::SiloOf;
use teatro_silo::part::StartConfig;
use teatro_silo::part::Stateless;
use teatro_silo::part::Stored;
use teatro_silo::part::Virtual;
use teatro_silo::silo::Client;
use teatro_silo::silo::Route;
use teatro_silo::silo::Silo;
use teatro_silo::silo::SiloConfig;
use teatro_silo::store::MemoryStore;
use teatro_silo::store::MemoryStores;
use teatro_silo::store::Stores;
use teatro_tokio::Tokio;
use teatro_tokio::TokioChannels;
use teatro_tokio::TokioLocal;

/// Adds to the number a grain keeps, and tells the sum.
#[derive(Debug, Clone, Copy, teatro::Message)]
#[message(name = "described.add", reply = u32)]
struct Add(u32);

/// Declares a grain that takes [`Add`], and its interface.
macro_rules! adder {
    ($api:ident $grain:ident $kind:ident $name:literal) => {
        #[teatro::interface(name = $name, version = 1, key = u8, placement = Anywhere)]
        trait $api {
            #[accepts]
            fn add(_: Add);
        }

        #[derive(Debug, Clone, Default, Dispatch, LocalDispatch)]
        struct $grain(u32);

        impl Grain for $grain {
            type Interface = $api;
            type Error = NoReply;
        }

        impl teatro::$kind for $grain {}

        impl<C: Send> Handle<Add, C> for $grain {
            fn handle(
                &mut self,
                Add(number): Add,
                _: &mut C,
            ) -> impl Future<Output = Result<u32, NoReply>> + Send {
                self.0 += number;
                ready(Ok(self.0))
            }
        }

        impl<C> LocalHandle<Add, C> for $grain {
            fn handle(
                &mut self,
                Add(number): Add,
                _: &mut C,
            ) -> impl Future<Output = Result<u32, NoReply>> {
                self.0 += number;
                ready(Ok(self.0))
            }
        }
    };
}

adder!(KeptApi Kept Virtual "described.kept");
adder!(LoggedApi Logged Virtual "described.logged");
adder!(SumApi Sum Pinned "described.sum");
adder!(LampApi Lamp Pinned "described.lamp");
adder!(WorkApi Worker Pinned "described.work");

#[teatro::interface(name = "described.hash", version = 1, key = u8, placement = teatro::Worker)]
trait HashApi {
    #[query]
    fn double(number: u32) -> u32;
}

#[derive(Default, Dispatch)]
struct Hasher;

impl Grain for Hasher {
    type Interface = HashApi;
    type Error = NoReply;
}

impl teatro::Stateless for Hasher {}

impl<C: Sync + Send> Query<Double, C> for Hasher {
    fn query(
        &self,
        Double { number }: Double,
        _: &mut C,
    ) -> impl Future<Output = Result<u32, NoReply>> + Send {
        ready(Ok(number * 2))
    }
}

#[teatro::interface(name = "described.far", version = 1, key = u8, placement = Anywhere)]
trait FarApi {
    fn ring() -> u32;
}

/// A grain with an interface besides its own.
#[derive(Debug, Clone, Default, Dispatch, teatro::Interfaces)]
#[interfaces(BellNotes)]
struct Bell(u32);

#[teatro::interface(name = "described.bell", version = 1, key = u8, placement = Anywhere)]
trait BellApi {
    fn strike() -> u32;
}

#[teatro::interface(private)]
trait BellNotes {
    #[message(name = "described.bell.note")]
    fn note();
}

impl Grain for Bell {
    type Interface = BellApi;
    type Error = NoReply;
}

impl teatro::Virtual for Bell {}

impl<C: Send> Handle<Strike, C> for Bell {
    fn handle(
        &mut self,
        _: Strike,
        _: &mut C,
    ) -> impl Future<Output = Result<u32, NoReply>> + Send {
        self.0 += 1;
        ready(Ok(self.0))
    }
}

impl<C: Send> Handle<Note, C> for Bell {
    fn handle(&mut self, _: Note, _: &mut C) -> impl Future<Output = Result<(), NoReply>> + Send {
        ready(Ok(()))
    }
}

teatro_silo::silo! {
    /// One field of every kind.
    #[derive(Debug, Clone)]
    struct Node on Tokio {
        /// Attributes of a field are its own.
        kept: stored KeptApi => Kept in MemoryStores,
        bells: stored BellApi as Bell in MemoryStores,
        logged: virtual LoggedApi => Logged,
        logs: hosted StoreApi<Logged> => MemoryStore<Logged> by Fresh,
        hashers: stateless HashApi => Hasher,
        sum: pinned SumApi => Sum,
        lamps: hosted LampApi => Lamp by Keyed<Lamp>,
        workers: pool WorkApi => Worker,
        far: remote FarApi,
        #[cfg(any())]
        absent: remote NoSuchApi,
    }
}

/// Hosts a new store of logged grains: a part of the test's own.
#[derive(Debug, Clone, Copy)]
struct Fresh;

impl<S: Silo, F: Flavor> Part<S, F> for Fresh
where
    MemoryStore<Logged>: PinsAll<S, F, Interface = StoreApi<Logged>>,
{
    type Grain = MemoryStore<Logged>;
    type Hosted = Host<StoreApi<Logged>, S>;

    fn open(self, boot: &mut Boot<S>) -> Self::Hosted {
        Part::<S, F>::open(Pinned::new(MemoryStore::default()), boot)
    }
}

fn node() -> Node {
    Node {
        kept: Stored::new(MemoryStores).with(StoredConfig::default()),
        bells: Stored::new(MemoryStores),
        logged: Virtual::default().with(HostConfig::default()),
        logs: Fresh,
        hashers: Stateless::default(),
        sum: Pinned::new(Sum(10)),
        lamps: Keyed::new([(1, Lamp(100)), (2, Lamp(200))]),
        workers: Pool::new(NonZeroUsize::MIN, [7]),
        far: Remote::default(),
    }
}

/// Asks the grain `key` of `I`, and hands its answer over.
async fn ask<I, M, S>(client: Client<S>, key: I::Key, message: M) -> Result<M::Reply, CallError>
where
    I: Receives<M>
        + GrainInterface<Key: core::hash::Hash, Placement: Sends<S, I, M> + Awaits<S, I, M>>,
    M: Message<Reply: Send>,
    S: Route<I>,
{
    let asked = client.request_local(&GrainId::<I>::new(key), message).await;
    asked
        .map_err(|undelivered| undelivered.error())?
        .reply()
        .await
}

#[tokio::test(start_paused = true)]
async fn a_silo_hosts_a_field_of_every_kind() {
    let running = node().start(Tokio::current().unwrap()).unwrap();
    let client: Client<SiloOf<Node>> = running.client();

    assert_eq!(ask::<KeptApi, _, _>(client, 1, Add(2)).await, Ok(2));
    assert_eq!(ask::<KeptApi, _, _>(client, 1, Add(2)).await, Ok(4));
    assert_eq!(ask::<BellApi, _, _>(client, 1, Strike).await, Ok(1));
    assert_eq!(ask::<LoggedApi, _, _>(client, 1, Add(3)).await, Ok(3));
    assert_eq!(
        ask::<HashApi, _, _>(client, 1, Double { number: 4 }).await,
        Ok(8)
    );
    assert_eq!(ask::<SumApi, _, _>(client, 9, Add(5)).await, Ok(15));
    assert_eq!(ask::<LampApi, _, _>(client, 2, Add(6)).await, Ok(206));
    assert_eq!(ask::<WorkApi, _, _>(client, 7, Add(7)).await, Ok(7));
    // A silo that stands alone reaches no other, nor other keys of its own.
    assert_eq!(
        ask::<FarApi, _, _>(client, 1, Ring).await,
        Err(CallError::Refused(Refusal::Other))
    );
    assert_eq!(
        ask::<LampApi, _, _>(client, 3, Add(6)).await,
        Err(CallError::Refused(Refusal::Other))
    );

    assert!(running.drain(DrainConfig::default()).await.is_clean());
}

teatro_silo::silo! {
    /// Names the crate itself, as one that renames it must, and a field by a
    /// word of Rust.
    #[silo(crate = renamed)]
    struct Ringer on Tokio {
        r#type: remote BellApi as Bell,
    }
}

#[tokio::test(start_paused = true)]
async fn a_remote_field_can_have_the_mailbox_of_a_grain() {
    let ringer = Ringer {
        r#type: Remote::default(),
    };
    let running = ringer.start(Tokio::current().unwrap()).unwrap();
    let client = running.client();
    assert_eq!(
        ask::<BellApi, _, _>(client, 1, Strike).await,
        Err(CallError::Refused(Refusal::Other))
    );
    assert!(running.drain(DrainConfig::default()).await.is_clean());
}

/// A part of the test's own that hosts no grain.
struct Elsewhere;

impl<S: Route<FarApi>, F: Flavor> Part<S, F> for Elsewhere
where
    Remote<FarApi>: Part<S, F>,
{
    type Grain = ();
    type Hosted = <Remote<FarApi> as Part<S, F>>::Hosted;

    fn open(self, boot: &mut Boot<S>) -> Self::Hosted {
        Part::<S, F>::open(Remote::default(), boot)
    }
}

teatro_silo::silo! {
    /// Names the part of every grain but one.
    struct Belfry on Tokio {
        bells: hosted BellApi as Bell by Virtual<Bell>,
        rung: pinned StoreApi<Bell> => MemoryStore<Bell>,
        kept: stored KeptApi => Kept by Stored<Kept, MemoryStores>,
        far: hosted FarApi by Elsewhere,
    }
}

#[tokio::test(start_paused = true)]
async fn a_field_can_name_its_part() {
    let belfry = Belfry {
        bells: Virtual::default(),
        rung: Pinned::new(MemoryStore::default()),
        kept: Stored::new(MemoryStores),
        far: Elsewhere,
    };
    let running = belfry.start(Tokio::current().unwrap()).unwrap();
    let client = running.client();
    assert_eq!(ask::<BellApi, _, _>(client, 1, Strike).await, Ok(1));
    assert_eq!(ask::<KeptApi, _, _>(client, 1, Add(2)).await, Ok(2));
    assert_eq!(
        ask::<FarApi, _, _>(client, 1, Ring).await,
        Err(CallError::Refused(Refusal::Other))
    );
    assert!(running.drain(DrainConfig::default()).await.is_clean());
}

teatro_silo::silo! {
    /// Names no binding, and a store in a type parameter too.
    pub(crate) struct Kit<B, P: Clone = MemoryStores>
    where
        B: SpawnLocal,
        P: Stores<Kept, Grain = MemoryStore<Kept>> + 'static,
    on local B {
        kept: stored KeptApi => Kept in P,
        sum: pinned SumApi => Sum,
    }
}

#[tokio::test(start_paused = true)]
async fn a_generic_silo_runs_on_the_binding_it_is_given() {
    let binding = TokioLocal::current().unwrap();
    let kit = Kit {
        kept: Stored::new(MemoryStores),
        sum: Pinned::new(Sum(1)),
    };
    let running = kit.start(binding.clone()).unwrap();
    let asked = async {
        let client = running.client();
        assert_eq!(ask::<KeptApi, _, _>(client, 1, Add(2)).await, Ok(2));
        assert_eq!(ask::<SumApi, _, _>(client, 1, Add(2)).await, Ok(3));
        running.drain(DrainConfig::default()).await
    };
    assert!(binding.run_until(asked).await.is_clean());
}

/// Whether the grain `key` of `I` has room for `message` in its mailbox now.
fn fits<I, M, S>(client: Client<S>, key: I::Key, message: M) -> bool
where
    I: Receives<M> + GrainInterface<Key: core::hash::Hash, Placement: Sends<S, I, M>>,
    M: Message,
    S: Route<I>,
{
    let sent = client.post_local(&GrainId::<I>::new(key), message);
    sent.now_or_never().is_some_and(|sent| sent.is_ok())
}

/// No task of the silo runs before the test first waits, so what is sent until
/// then stays in the mailboxes.
#[tokio::test(start_paused = true)]
async fn the_settings_of_a_part_and_of_the_spawner_reach_their_hosts() {
    let binding = TokioLocal::current().unwrap();
    let one = HostConfig::builder().mailbox(Capacity::ONE).build();
    let kit = Kit {
        kept: Stored::new(MemoryStores),
        sum: Pinned::new(Sum(1)).with(one),
    };
    let config = StartConfig::builder().spawner(one).build();
    let running = kit.start_with(binding.clone(), config).unwrap();
    let client = running.client();
    assert!(fits::<SumApi, _, _>(client, 1, Add(1)));
    assert!(!fits::<SumApi, _, _>(client, 1, Add(1)));
    let task = || -> LocalTask { Box::pin(ready(())) };
    assert!(fits::<SpawnApi<LocalTask>, _, _>(client, (), Spawn(task())));
    assert!(!fits::<SpawnApi<LocalTask>, _, _>(
        client,
        (),
        Spawn(task())
    ));
    let drained = binding.run_until(running.drain(DrainConfig::default()));
    assert!(drained.await.is_clean());
}

/// A binding of the test's own, whose clock starts at an hour.
struct Late(TokioLocal);

const HOUR: Duration = Duration::from_secs(3600);

impl Binding for Late {
    type Channels = TokioChannels;
    type Sleep = <TokioLocal as Binding>::Sleep;

    fn now(&self) -> Duration {
        self.0.now() + HOUR
    }

    fn sleep(&self, duration: Duration) -> Self::Sleep {
        self.0.sleep(duration)
    }
}

impl SpawnLocal for Late {
    fn spawn_local(&self, task: LocalTask) -> Result<(), LocalTask> {
        SpawnLocal::spawn_local(&self.0, task)
    }

    fn offer_local(&self, task: LocalTask) -> impl Future<Output = Result<(), LocalTask>> {
        self.0.offer_local(task)
    }
}

impl Threading for Late {
    type Flavor = Local;
}

/// A store of the test's own, in which every grain was left at 40.
#[derive(LocalDispatch)]
struct Shelf;

impl Grain for Shelf {
    type Interface = StoreApi<Kept>;
    type Error = NoReply;
}

impl teatro::Pinned for Shelf {}

impl<C> LocalHandle<Load<Kept>, C> for Shelf {
    fn handle(
        &mut self,
        _: Load<Kept>,
        _: &mut C,
    ) -> impl Future<Output = Result<Option<(Kept, ETag)>, NoReply>> {
        ready(Ok(Some((Kept(40), ETag(1)))))
    }
}

impl<C> LocalHandle<Save<Kept>, C> for Shelf {
    fn handle(
        &mut self,
        save: Save<Kept>,
        _: &mut C,
    ) -> impl Future<Output = Result<Saved<Kept>, NoReply>> {
        ready(Ok(Saved {
            grain: save.grain,
            outcome: Ok(ETag(1)),
        }))
    }
}

impl<C> LocalHandle<Clear<Kept>, C> for Shelf {
    fn handle(
        &mut self,
        _: Clear<Kept>,
        _: &mut C,
    ) -> impl Future<Output = Result<Result<(), Conflict>, NoReply>> {
        ready(Ok(Ok(())))
    }
}

struct Shelves;

impl Stores<Kept> for Shelves {
    type Grain = Shelf;

    fn grain(&self) -> Shelf {
        Shelf
    }
}

/// A part of the test's own, which tells the response timeout and the time of
/// its silo when that drains.
struct Told(mpsc::Sender<(Duration, Duration)>);

impl<S: Silo, F: Flavor> Part<S, F> for Told
where
    Sum: PinsAll<S, F>,
{
    type Grain = Sum;
    type Hosted = Host<SumApi, S>;

    fn open(self, boot: &mut Boot<S>) -> Self::Hosted {
        boot.on_drain(move |silo| {
            let told = (silo.config().response_timeout, silo.binding().now());
            let _hung_up = self.0.send(told);
            ready(())
        });
        Part::<S, F>::open(Pinned::new(Sum(7)), boot)
    }
}

teatro_silo::silo! {
    struct Own on Late {
        kept: stored KeptApi => Kept in Shelves,
        sum: hosted SumApi => Sum by Told,
    }
}

#[tokio::test(start_paused = true)]
async fn a_silo_takes_parts_a_binding_and_a_store_of_the_users_own() {
    let binding = TokioLocal::current().unwrap();
    let (tell, told) = mpsc::channel();
    let own = Own {
        kept: Stored::new(Shelves),
        sum: Told(tell),
    };
    let config = StartConfig::builder()
        .silo(SiloConfig::builder().response_timeout(HOUR).build())
        .build();
    let running = own.start_with(Late(binding.clone()), config).unwrap();
    let asked = async {
        let client = running.client();
        assert_eq!(ask::<KeptApi, _, _>(client, 1, Add(2)).await, Ok(42));
        assert_eq!(ask::<SumApi, _, _>(client, 1, Add(2)).await, Ok(9));
        running.drain(DrainConfig::default()).await
    };
    assert!(binding.run_until(asked).await.is_clean());
    let (response_timeout, now) = told.try_recv().unwrap();
    assert_eq!(response_timeout, HOUR);
    assert!(now >= HOUR);
}

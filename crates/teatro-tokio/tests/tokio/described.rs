//! Silos written with `silo!`.

mod services;

use core::error::Error;
use core::future::Future;
use core::future::ready;
use core::num::NonZeroU64;
use core::num::NonZeroU128;
use core::num::NonZeroUsize;
use core::time::Duration;
use std::sync::mpsc;
use std::thread;
use std::thread::ThreadId;

use futures_util::FutureExt as _;
use teatro::Activation;
use teatro::Anywhere;
use teatro::Blocking;
use teatro::CallError;
use teatro::Caller;
use teatro::Dispatch;
use teatro::Grain;
use teatro::GrainId;
use teatro::GrainInterface;
use teatro::Handle;
use teatro::Message;
use teatro::Messenger;
use teatro::NoReply;
use teatro::Query;
use teatro::Receives;
use teatro::Refusal;
use teatro::SiloOnly;
use teatro::system::BlockingApi;
use teatro::system::Clear;
use teatro::system::Conflict;
use teatro::system::ETag;
use teatro::system::Load;
use teatro::system::Save;
use teatro::system::Saved;
use teatro::system::Spawn;
use teatro::system::SpawnApi;
use teatro::system::StoreApi;
use teatro::system::TraceContext;
use teatro_silo as renamed;
use teatro_silo::Awaits;
use teatro_silo::Capacity;
use teatro_silo::PinsAll;
use teatro_silo::Sends;
use teatro_silo::binding::Binding;
use teatro_silo::binding::Blocker;
use teatro_silo::binding::Flavor;
use teatro_silo::binding::Local;
use teatro_silo::binding::LocalTask;
use teatro_silo::binding::SpawnLocal;
use teatro_silo::binding::Threading;
use teatro_silo::host;
use teatro_silo::host::Host;
use teatro_silo::host::HostConfig;
use teatro_silo::host::Mail;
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
use teatro_silo::part::Traces;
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
use tracing::Span;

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

        #[derive(Debug, Clone, Default, Dispatch)]
        struct $grain(u32);

        impl Grain for $grain {
            type Interface = $api;
            type Error = NoReply;
        }

        impl teatro::$kind for $grain {}

        impl<C> Handle<Add, C> for $grain {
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

impl<C> Query<Double, C> for Hasher {
    fn query(
        &self,
        Double { number }: Double,
        _: &mut C,
    ) -> impl Future<Output = Result<u32, NoReply>> {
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

impl<C> Handle<Strike, C> for Bell {
    fn handle(&mut self, _: Strike, _: &mut C) -> impl Future<Output = Result<u32, NoReply>> {
        self.0 += 1;
        ready(Ok(self.0))
    }
}

impl<C> Handle<Note, C> for Bell {
    fn handle(&mut self, _: Note, _: &mut C) -> impl Future<Output = Result<(), NoReply>> {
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
        lamps: pinned LampApi => Lamp by Keyed<Lamp>,
        workers: pool WorkApi => Worker,
        far: remote FarApi,
        #[cfg(any())]
        absent: remote NoSuchApi,
        #[cfg(any())]
        gone: stored GoneApi => Gone in MemoryStores,
    }
}

/// Hosts a new store of logged grains: a part of the test's own.
#[derive(Debug, Clone, Copy)]
struct Fresh;

impl<S: Silo, F: Flavor> Part<S, F> for Fresh
where
    Pinned<MemoryStore<Logged>>: Part<S, F, Hosted = Host<StoreApi<Logged>, S>>,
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
async fn ask<I, M, S>(client: &Client<S>, key: I::Key, message: M) -> Result<M::Reply, CallError>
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

    assert_eq!(ask::<KeptApi, _, _>(&client, 1, Add(2)).await, Ok(2));
    assert_eq!(ask::<KeptApi, _, _>(&client, 1, Add(2)).await, Ok(4));
    assert_eq!(ask::<BellApi, _, _>(&client, 1, Strike).await, Ok(1));
    assert_eq!(ask::<LoggedApi, _, _>(&client, 1, Add(3)).await, Ok(3));
    assert_eq!(
        ask::<HashApi, _, _>(&client, 1, Double { number: 4 }).await,
        Ok(8)
    );
    assert_eq!(ask::<SumApi, _, _>(&client, 9, Add(5)).await, Ok(15));
    assert_eq!(ask::<LampApi, _, _>(&client, 2, Add(6)).await, Ok(206));
    assert_eq!(ask::<WorkApi, _, _>(&client, 7, Add(7)).await, Ok(7));
    // A silo that stands alone reaches no other, nor other keys of its own.
    assert_eq!(
        ask::<FarApi, _, _>(&client, 1, Ring).await,
        Err(CallError::Refused(Refusal::Other))
    );
    assert_eq!(
        ask::<LampApi, _, _>(&client, 3, Add(6)).await,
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
        ask::<BellApi, _, _>(&client, 1, Strike).await,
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

/// A part of the test's own that brings the store of its grain.
struct Beside(MemoryStore<Kept>);

impl<S: Route<KeptApi>, F: Flavor> Part<S, F> for Beside
where
    Virtual<Kept>: Part<S, F, Hosted = Host<KeptApi, S, Mail<KeptApi, S>>>,
    MemoryStore<Kept>: PinsAll<S, F, Interface = StoreApi<Kept>>,
{
    type Grain = Kept;
    type Hosted = host::Stored<Kept, S>;

    fn open(self, boot: &mut Boot<S>) -> Self::Hosted {
        host::Stored {
            grains: Part::<S, F>::open(Virtual::default(), boot),
            store: self.0.pin_all(boot, HostConfig::default(), "the store"),
        }
    }
}

teatro_silo::silo! {
    /// Names the part of every field.
    struct Belfry on Tokio {
        bells: virtual BellApi as Bell by Virtual<Bell>,
        rung: hosted StoreApi<Bell> => MemoryStore<Bell> by Pinned<MemoryStore<Bell>>,
        kept: stored KeptApi => Kept by Beside,
        far: hosted FarApi by Elsewhere,
    }
}

#[tokio::test(start_paused = true)]
async fn a_field_can_name_its_part() {
    let belfry = Belfry {
        bells: Virtual::default(),
        rung: Pinned::new(MemoryStore::default()),
        kept: Beside(MemoryStore::default()),
        far: Elsewhere,
    };
    let running = belfry.start(Tokio::current().unwrap()).unwrap();
    let client = running.client();
    assert_eq!(ask::<BellApi, _, _>(&client, 1, Strike).await, Ok(1));
    assert_eq!(ask::<KeptApi, _, _>(&client, 1, Add(2)).await, Ok(2));
    assert_eq!(
        ask::<FarApi, _, _>(&client, 1, Ring).await,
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
        assert_eq!(ask::<KeptApi, _, _>(&client, 1, Add(2)).await, Ok(2));
        assert_eq!(ask::<SumApi, _, _>(&client, 1, Add(2)).await, Ok(3));
        running.drain(DrainConfig::default()).await
    };
    assert!(binding.run_until(asked).await.is_clean());
}

/// Whether the grain `key` of `I` has room for `message` in its mailbox now.
fn fits<I, M, S>(client: &Client<S>, key: I::Key, message: M) -> bool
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
    assert!(fits::<SumApi, _, _>(&client, 1, Add(1)));
    assert!(!fits::<SumApi, _, _>(&client, 1, Add(1)));
    let task = || -> LocalTask { Box::pin(ready(())) };
    assert!(fits::<SpawnApi<LocalTask>, _, _>(
        &client,
        (),
        Spawn(task())
    ));
    assert!(!fits::<SpawnApi<LocalTask>, _, _>(
        &client,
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
    type Handles = <TokioLocal as Binding>::Handles;
    type Sleep = <TokioLocal as Binding>::Sleep;

    fn now(&self) -> Duration {
        self.0.now() + HOUR
    }

    fn sleep(&self, duration: Duration) -> Self::Sleep {
        self.0.sleep(duration)
    }

    fn end(&self) -> impl Future<Output = ()> {
        self.0.end()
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
#[derive(Dispatch)]
struct Shelf;

impl Grain for Shelf {
    type Interface = StoreApi<Kept>;
    type Error = NoReply;
}

impl teatro::Pinned for Shelf {}

impl<C> Handle<Load<Kept>, C> for Shelf {
    fn handle(
        &mut self,
        _: Load<Kept>,
        _: &mut C,
    ) -> impl Future<Output = Result<Option<(Kept, ETag)>, NoReply>> {
        ready(Ok(Some((Kept(40), ETag(1)))))
    }
}

impl<C> Handle<Save<Kept>, C> for Shelf {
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

impl<C> Handle<Clear<Kept>, C> for Shelf {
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
    Pinned<Sum>: Part<S, F, Hosted = Host<SumApi, S>>,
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
        sum: pinned SumApi => Sum by Told,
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
        assert_eq!(ask::<KeptApi, _, _>(&client, 1, Add(2)).await, Ok(42));
        assert_eq!(ask::<SumApi, _, _>(&client, 1, Add(2)).await, Ok(9));
        running.drain(DrainConfig::default()).await
    };
    assert!(binding.run_until(asked).await.is_clean());
    let (response_timeout, now) = told.try_recv().unwrap();
    assert_eq!(response_timeout, HOUR);
    assert!(now >= HOUR);
}

#[teatro::interface(
    name = "described.tally",
    version = 1,
    key = String,
    placement = Anywhere,
    derive(Debug),
)]
trait TallyApi {
    fn count(number: u32) -> u32;
    fn label() -> &'static str;
    fn lines() -> Vec<String>;
}

#[derive(Debug, Clone, Default, Dispatch)]
struct Tally(u32);

impl Grain for Tally {
    type Interface = TallyApi;
    type Error = NoReply;
}

impl teatro::Virtual for Tally {}

impl<C> Handle<Count, C> for Tally {
    async fn handle(&mut self, Count { number }: Count, _: &mut C) -> Result<u32, NoReply> {
        let held = &mut self.0;
        tokio::task::yield_now().await;
        *held += number;
        Ok(*held)
    }
}

impl<C> Handle<Label, C> for Tally {
    fn handle(
        &mut self,
        _: Label,
        _: &mut C,
    ) -> impl Future<Output = Result<&'static str, NoReply>> {
        ready(Ok("tally"))
    }
}

impl<C> Handle<Lines, C> for Tally {
    fn handle(
        &mut self,
        _: Lines,
        _: &mut C,
    ) -> impl Future<Output = Result<Vec<String>, NoReply>> {
        ready(Ok(vec![self.0.to_string()]))
    }
}

type Failure = Box<dyn Error + Send + Sync>;

#[teatro::interface(
    name = "described.front",
    version = 1,
    key = &'static str,
    placement = teatro::Worker,
)]
trait FrontApi {
    /// Sends `number` to the tally of this key, asks for it again, and hands
    /// the count to the sum.
    #[query]
    fn through(number: u32) -> u32;
}

#[derive(Default, Dispatch)]
struct Front;

impl Grain for Front {
    type Interface = FrontApi;
    type Error = Failure;
}

impl teatro::Stateless for Front {}

impl<C> Query<Through, C> for Front
where
    C: Activation<Interface = FrontApi>
        + Messenger<TallyApi, Count>
        + Caller<TallyApi, Count>
        + Caller<TallyApi, Label>
        + Caller<SumApi, Add>,
{
    async fn query(&self, Through { number }: Through, cx: &mut C) -> Result<u32, Failure> {
        let key = *cx.id().key();
        let mut tally = cx.grain::<TallyApi>(key);
        let sent = tally.post(Count { number }).await;
        sent.map_err(|_| "undelivered")?;
        let label = tally.request(Label).await.map_err(|_| "undelivered")?;
        assert_eq!(label.await?, "tally");
        let counted = tally.request(Count { number }).await;
        let count = counted.map_err(|_| "undelivered")?.await?;
        let added = cx.grain::<SumApi>(1_u8).request(Add(count)).await;
        Ok(added.map_err(|_| "undelivered")?.await?)
    }
}

/// How long a [`Booth`] waits for the other: only a test that fails waits this
/// long.
const GIVE_UP: Duration = Duration::from_secs(10);

#[teatro::interface(
    name = "described.booth",
    version = 1,
    key = u8,
    placement = SiloOnly,
)]
trait BoothApi {
    /// Tell the other booth and block the thread until it tells this one.
    fn meet(tell: mpsc::Sender<()>, told: mpsc::Receiver<()>) -> ThreadId;
    #[query]
    fn fail(why: Failure) -> String;
    #[query]
    fn work(job: Box<dyn FnOnce() -> u32 + Send>) -> Failure;
    /// Whether the silo's pool for blocking work has a thread of its own.
    #[query]
    fn aside() -> bool;
}

#[derive(Dispatch)]
struct Booth;

impl Grain for Booth {
    type Interface = BoothApi;
    type Error = Failure;
}

impl teatro::Pinned for Booth {}

impl<C> Handle<Meet, C> for Booth {
    async fn handle(&mut self, Meet { tell, told }: Meet, _: &mut C) -> Result<ThreadId, Failure> {
        tokio::task::yield_now().await;
        tell.send(())?;
        told.recv_timeout(GIVE_UP)?;
        Ok(thread::current().id())
    }
}

impl<C> Query<Fail, C> for Booth {
    async fn query(&self, Fail { why }: Fail, _: &mut C) -> Result<String, Failure> {
        tokio::task::yield_now().await;
        Err(why)
    }
}

impl<C> Query<Work, C> for Booth {
    async fn query(&self, Work { job }: Work, _: &mut C) -> Result<Failure, Failure> {
        tokio::task::yield_now().await;
        Ok(job().to_string().into())
    }
}

impl<C: Blocking> Query<Aside, C> for Booth {
    async fn query(&self, _: Aside, cx: &mut C) -> Result<bool, Failure> {
        let here = thread::current().id();
        let there = cx.blocking(|| thread::current().id()).await?;
        Ok(here != there)
    }
}

teatro_silo::silo! {
    /// Moves grains between threads that say nothing of it.
    struct Wide on Tokio {
        tallies: stored TallyApi => Tally in MemoryStores,
        fronts: stateless FrontApi => Front,
        sum: pinned SumApi => Sum,
        booths: pinned BoothApi => Booth by Keyed<Booth>,
        workers: pool WorkApi => Worker,
        blocking: hosted BlockingApi => Blocker by Pool<Blocker>,
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn grains_with_local_handlers_run_on_several_threads() {
    let wide = Wide {
        tallies: Stored::new(MemoryStores),
        fronts: Stateless::default(),
        sum: Pinned::new(Sum(10)),
        booths: Keyed::new([(1, Booth), (2, Booth)]),
        workers: Pool::new(NonZeroUsize::MIN, [7]),
        blocking: Pool::new(NonZeroUsize::MIN, [()]),
    };
    let running = wide.start(Tokio::current().unwrap()).unwrap();
    let client = running.client();

    let (tell_first, first_told) = mpsc::channel();
    let (tell_second, second_told) = mpsc::channel();
    let first = Meet {
        tell: tell_second,
        told: first_told,
    };
    let second = Meet {
        tell: tell_first,
        told: second_told,
    };
    // Each blocks its thread until the other runs too.
    let (first, second) = tokio::join!(
        ask::<BoothApi, _, _>(&client, 1, first),
        ask::<BoothApi, _, _>(&client, 2, second),
    );
    assert_ne!(first.unwrap(), second.unwrap());

    let through = Through { number: 2 };
    assert_eq!(ask::<FrontApi, _, _>(&client, "a", through).await, Ok(14));
    let lines = ask::<TallyApi, _, _>(&client, "a".to_owned(), Lines).await;
    assert_eq!(lines, Ok(vec!["4".to_owned()]));
    let fail = Fail {
        why: "on purpose".into(),
    };
    assert_eq!(
        ask::<BoothApi, _, _>(&client, 1, fail).await,
        Err(CallError::NoReply)
    );
    let work = Work {
        job: Box::new(|| 5),
    };
    let worked = ask::<BoothApi, _, _>(&client, 1, work).await.unwrap();
    assert_eq!(worked.to_string(), "5");
    assert_eq!(ask::<BoothApi, _, _>(&client, 1, Aside).await, Ok(true));
    assert_eq!(ask::<WorkApi, _, _>(&client, 7, Add(7)).await, Ok(7));

    assert!(running.drain(DrainConfig::default()).await.is_clean());
}

/// Keeps a value of any type, and counts.
#[derive(Dispatch)]
struct Noted<T: 'static>(T, u32);

impl<T: 'static> Grain for Noted<T> {
    type Interface = LampApi;
    type Error = NoReply;
}

impl<T: 'static> teatro::Pinned for Noted<T> {}

impl<T: 'static, C> Handle<Add, C> for Noted<T> {
    async fn handle(&mut self, Add(number): Add, _: &mut C) -> Result<u32, NoReply> {
        tokio::task::yield_now().await;
        self.1 += number;
        Ok(self.1)
    }
}

teatro_silo::silo! {
    /// Generic over a store and a value, on several threads.
    struct Chest<P, T>
    where
        P: Stores<Kept, Grain = MemoryStore<Kept>> + 'static,
        T: Send + Sync + 'static,
    on Tokio {
        kept: stored KeptApi => Kept in P,
        noted: pinned LampApi => Noted<T>,
    }
}

#[tokio::test(start_paused = true)]
async fn a_generic_silo_moves_grains_between_threads() {
    let chest = Chest {
        kept: Stored::new(MemoryStores),
        noted: Pinned::new(Noted("a value", 1)),
    };
    let running = chest.start(Tokio::current().unwrap()).unwrap();
    let client = running.client();
    assert_eq!(ask::<KeptApi, _, _>(&client, 1, Add(2)).await, Ok(2));
    assert_eq!(ask::<LampApi, _, _>(&client, 1, Add(2)).await, Ok(3));
    assert!(running.drain(DrainConfig::default()).await.is_clean());
}

/// Says of every span that it is part of one trace, and tells what it adopts.
struct Tracer(TraceContext, mpsc::Sender<TraceContext>);

impl Traces for Tracer {
    fn context(&self, _: &Span) -> Option<TraceContext> {
        Some(self.0)
    }

    fn adopt(&self, _: &Span, context: TraceContext) {
        let _test_gone = self.1.send(context);
    }
}

teatro_silo::silo! {
    /// Keeps its distributed traces itself.
    struct Traced on TokioLocal {
        traces: traces in Tracer,
    }
}

#[tokio::test(start_paused = true)]
async fn a_traces_field_keeps_the_traces_of_the_silo() {
    let binding = TokioLocal::current().unwrap();
    let (told, adopted) = mpsc::channel();
    let own = TraceContext {
        trace: NonZeroU128::MIN,
        span: NonZeroU64::MIN,
        flags: 1,
    };
    let running = Traced {
        traces: Tracer(own, told),
    }
    .start(binding.clone())
    .unwrap();

    let silo = running.handle();
    assert_eq!(silo.trace_context(&Span::none()), Some(own));
    silo.continue_trace(&Span::none(), own);
    assert_eq!(adopted.try_iter().collect::<Vec<_>>(), [own]);
    let drained = binding.run_until(running.drain(DrainConfig::default()));
    assert!(drained.await.is_clean());
}

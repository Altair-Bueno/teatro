//! Silos of `silo!` with topics, reminders, a clock and a pool for blocking
//! work.

use alloc::rc::Rc;
use core::future::Future;
use core::future::ready;
use core::hash::Hash;
use core::marker::PhantomData;
use core::num::NonZeroUsize;
use core::time::Duration;
use std::collections::HashMap;
use std::sync::mpsc;

use teatro::Activation;
use teatro::Anywhere;
use teatro::Grain;
use teatro::GrainId;
use teatro::GrainInterface;
use teatro::Interfaces;
use teatro::LocalDispatch;
use teatro::LocalHandle;
use teatro::LocalQuery;
use teatro::NoReply;
use teatro::messaging::LocalBlocking;
use teatro::system::Clear;
use teatro::system::Conflict;
use teatro::system::Delivery;
use teatro::system::ETag;
use teatro::system::Load;
use teatro::system::LocalSetReminder;
use teatro::system::LocalSubscriptions;
use teatro::system::Loss;
use teatro::system::Publish;
use teatro::system::ReminderName;
use teatro::system::Save;
use teatro::system::Saved;
use teatro::system::Scan;
use teatro::system::ScanApi;
use teatro::system::ScanPage;
use teatro::system::Schedule;
use teatro::system::StoreApi;
use teatro::system::Topic;
use teatro::system::TopicApi;
use teatro_fixtures::eventually;
use teatro_silo::Cx;
use teatro_silo::binding::Flavor;
use teatro_silo::binding::SpawnLocal;
use teatro_silo::lifecycle::Boot;
use teatro_silo::lifecycle::DrainConfig;
use teatro_silo::lifecycle::NotStarted;
use teatro_silo::part;
use teatro_silo::part::Blocking as BlockingPart;
use teatro_silo::part::Clock;
use teatro_silo::part::Part;
use teatro_silo::part::Reminders;
use teatro_silo::part::Sourced;
use teatro_silo::part::Stored;
use teatro_silo::part::Undelivered;
use teatro_silo::silo::Route;
use teatro_silo::silo::Silo;
use teatro_silo::store::MemoryStore;
use teatro_silo::store::MemoryStores;
use teatro_silo::store::Scans;
use teatro_silo::store::Stores;
use teatro_silo::topic::given_up;
use teatro_tokio::Tokio;
use teatro_tokio::TokioLocal;

use super::ask;

/// A topic of numbers, about a number.
macro_rules! topic {
    ($topic:ident $namespace:literal) => {
        enum $topic {}

        impl Topic for $topic {
            const NAMESPACE: &'static str = $namespace;
            type Key = u32;
            type Item = u32;
        }
    };
}

topic!(Chatter "described.chatter");
topic!(Quiet "described.quiet");
topic!(News "described.news");

/// Hears what is said, and dims itself some time after it is lit.
#[teatro::interface(
    name = "described.listener",
    version = 1,
    key = u32,
    placement = Anywhere,
    derive(Clone),
    mailbox(derive(Clone)),
)]
trait ListenerApi {
    fn listen(stream: u32) -> bool;
    fn light();
    #[query]
    fn heard_all() -> Vec<(&'static str, u32)>;
    #[callback]
    fn heard(context: (), item: u32);
    #[callback]
    fn echoed(context: (), item: u32);
}

#[teatro::interface(private, derive(Clone), mailbox(derive(Clone)))]
trait ListenerReminders {
    #[message(name = "described.listener.dim")]
    fn dim();
}

#[derive(Debug, Default, Clone, LocalDispatch, Interfaces)]
#[interfaces(ListenerReminders)]
struct Listener(Vec<(&'static str, u32)>);

impl Grain for Listener {
    type Interface = ListenerApi;
    type Error = NoReply;
}

impl teatro::Virtual for Listener {}

impl Listener {
    fn note(&mut self, how: &'static str, item: u32) {
        self.0.push((how, item));
        self.0.sort_unstable();
    }
}

/// Declares a message that brings the items of topics, and how it is noted.
macro_rules! delivered {
    ($message:ident $how:literal: $($topic:ident)*) => {
        impl From<((), u32)> for $message {
            fn from((context, item): ((), u32)) -> Self {
                Self { context, item }
            }
        }

        $(impl Delivery<$topic> for $message {
            type Context = ();
        })*

        impl<C> LocalHandle<$message, C> for Listener {
            fn handle(
                &mut self,
                message: $message,
                _: &mut C,
            ) -> impl Future<Output = Result<(), NoReply>> {
                self.note($how, message.item);
                ready(Ok(()))
            }
        }
    };
}

delivered!(Heard "heard": Chatter News);
delivered!(Echoed "echoed": Chatter);

impl<C> LocalHandle<Listen, C> for Listener
where
    C: Activation<Interface = ListenerApi>
        + LocalSubscriptions<Chatter, ListenerApi, Heard>
        + LocalSubscriptions<Chatter, ListenerApi, Echoed>,
{
    async fn handle(&mut self, Listen { stream }: Listen, cx: &mut C) -> Result<bool, NoReply> {
        let me = cx.id().clone();
        let heard =
            LocalSubscriptions::<Chatter, ListenerApi, Heard>::subscribe(cx, &stream, &me, ())
                .await;
        let echoed =
            LocalSubscriptions::<Chatter, ListenerApi, Echoed>::subscribe(cx, &stream, &me, ())
                .await;
        Ok(heard.is_ok() && echoed.is_ok())
    }
}

impl<C: LocalSetReminder<Self>> LocalHandle<Light, C> for Listener {
    async fn handle(&mut self, _: Light, cx: &mut C) -> Result<(), NoReply> {
        let soon = Schedule::once(Duration::from_millis(1));
        cx.remind(ReminderName::new("dim"), soon, Dim).await?;
        Ok(())
    }
}

impl<C> LocalHandle<Dim, C> for Listener {
    fn handle(&mut self, _: Dim, _: &mut C) -> impl Future<Output = Result<(), NoReply>> {
        self.note("dimmed", 0);
        ready(Ok(()))
    }
}

impl<C> LocalQuery<HeardAll, C> for Listener {
    fn query(
        &self,
        _: HeardAll,
        _: &mut C,
    ) -> impl Future<Output = Result<Vec<(&'static str, u32)>, NoReply>> {
        ready(Ok(self.0.clone()))
    }
}

/// Publishes to a source that takes nothing, and has the silo report it.
#[derive(Debug, Clone, LocalDispatch)]
struct Unconfirmed;

impl Grain for Unconfirmed {
    type Interface = TopicApi<News>;
    type Error = NoReply;
}

impl teatro::Pinned for Unconfirmed {}

impl<S: Route<TopicApi<News>>> LocalQuery<Publish<News>, Cx<S, TopicApi<News>>> for Unconfirmed {
    fn query(
        &self,
        _: Publish<News>,
        cx: &mut Cx<S, TopicApi<News>>,
    ) -> impl Future<Output = Result<(), NoReply>> {
        given_up::<TopicApi<News>, Publish<News>, _>(cx.silo(), Loss::Lost);
        ready(Err(NoReply))
    }
}

/// Stores that say they outlive the silo, as those on a server do.
#[derive(Debug, Clone, Copy)]
struct Lasting;

impl<G: teatro::Virtual> Stores<G> for Lasting
where
    MemoryStore<G>: Default,
{
    type Grain = MemoryStore<G>;

    fn grain(&self) -> MemoryStore<G> {
        MemoryStore::default()
    }
}

/// Stores of the test's own, none of whose grains the engine knows, which tell
/// each time they kept a grain.
struct Shelves(mpsc::Sender<()>);

/// The store that [`Shelves`] hand out.
#[derive(LocalDispatch)]
struct Shelf<G: teatro::Virtual> {
    grains: HashMap<GrainId<G::Interface>, (G, ETag)>,
    issued: u64,
    kept: mpsc::Sender<()>,
}

/// The scanner that [`Shelves`] hand out, which finds nothing: no silo ran
/// before.
#[derive(LocalDispatch)]
struct Unsearched<G>(PhantomData<fn() -> G>);

impl<G: teatro::Virtual> Stores<G> for Shelves {
    type Grain = Shelf<G>;

    fn grain(&self) -> Shelf<G> {
        Shelf {
            grains: HashMap::new(),
            issued: 0,
            kept: self.0.clone(),
        }
    }
}

impl<G: teatro::Virtual> Scans<G> for Shelves {
    type Scanner = Unsearched<G>;

    fn scanner(&self) -> Unsearched<G> {
        Unsearched(PhantomData)
    }
}

impl<G: teatro::Virtual> Grain for Shelf<G> {
    type Interface = StoreApi<G>;
    type Error = NoReply;
}

impl<G: teatro::Virtual> teatro::Pinned for Shelf<G> {}

impl<G: teatro::Virtual> Grain for Unsearched<G> {
    type Interface = ScanApi<G>;
    type Error = NoReply;
}

impl<G: teatro::Virtual> teatro::Pinned for Unsearched<G> {}

impl<G, C> LocalHandle<Load<G>, C> for Shelf<G>
where
    G: teatro::Virtual<Interface: GrainInterface<Key: Hash>> + Clone,
    C: Activation<Interface = StoreApi<G>>,
{
    fn handle(
        &mut self,
        _: Load<G>,
        cx: &mut C,
    ) -> impl Future<Output = Result<Option<(G, ETag)>, NoReply>> {
        ready(Ok(self.grains.get(cx.id().key()).cloned()))
    }
}

impl<G, C> LocalHandle<Save<G>, C> for Shelf<G>
where
    G: teatro::Virtual<Interface: GrainInterface<Key: Hash>> + Clone,
    C: Activation<Interface = StoreApi<G>>,
{
    fn handle(
        &mut self,
        Save { grain, expected }: Save<G>,
        cx: &mut C,
    ) -> impl Future<Output = Result<Saved<G>, NoReply>> {
        let key = cx.id().key();
        let outcome = if self.grains.get(key).map(|(_, tag)| *tag) == expected {
            self.issued += 1;
            let tag = ETag(self.issued);
            self.grains.insert(key.clone(), (grain.clone(), tag));
            let _nobody_counts = self.kept.send(());
            Ok(tag)
        } else {
            Err(Conflict)
        };
        ready(Ok(Saved { grain, outcome }))
    }
}

impl<G, C> LocalHandle<Clear<G>, C> for Shelf<G>
where
    G: teatro::Virtual<Interface: GrainInterface<Key: Hash>> + Clone,
    C: Activation<Interface = StoreApi<G>>,
{
    fn handle(
        &mut self,
        clear: Clear<G>,
        cx: &mut C,
    ) -> impl Future<Output = Result<Result<(), Conflict>, NoReply>> {
        let key = cx.id().key();
        let outcome = if self.grains.get(key).map(|(_, tag)| *tag) == clear.expected {
            self.grains.remove(key);
            Ok(())
        } else {
            Err(Conflict)
        };
        ready(Ok(outcome))
    }
}

impl<G: teatro::Virtual, C> LocalHandle<Scan<G>, C> for Unsearched<G> {
    fn handle(
        &mut self,
        _: Scan<G>,
        _: &mut C,
    ) -> impl Future<Output = Result<ScanPage<G::Interface>, NoReply>> {
        ready(Ok(ScanPage {
            ids: Vec::new(),
            next: None,
        }))
    }
}

/// A part of the test's own that opens the clock.
#[derive(Debug)]
struct Ticking {
    /// Whether the drains of the silo ask it.
    asked: bool,
}

impl<S: Silo, F: Flavor> Part<S, F> for Ticking
where
    Clock: Part<S, F>,
{
    type Grain = ();
    type Hosted = <Clock as Part<S, F>>::Hosted;

    fn open(self, boot: &mut Boot<S>) -> Self::Hosted {
        if self.asked {
            Part::<S, F>::open(Clock::default(), boot)
        } else {
            Part::<S, F>::open(Clock::default(), &mut Boot::new())
        }
    }
}

teatro_silo::silo! {
    /// A field of every kind that a silo alone can use, and one that is not
    /// there, whose codec does not exist.
    #[derive(Debug)]
    struct House on Tokio {
        clock: clock by Ticking,
        listeners: stored ListenerApi as Listener in MemoryStores,
        dimming: reminders ListenerApi in MemoryStores,
        chatter: topic Chatter to [ListenerApi with Heard, ListenerApi with Echoed] in MemoryStores,
        quiet: topic Quiet in MemoryStores,
        news: sourced News => Unconfirmed to [ListenerApi with Heard] in Lasting,
        lost: undelivered,
        #[cfg(any())]
        outbox: channel in NoSuchCodec,
    }
}

teatro_silo::silo! {
    /// The same on a binding in a type parameter, without the last field.
    struct Cabin<B> where B: SpawnLocal, on local B {
        clock: clock by Ticking,
        listeners: stored ListenerApi as Listener in MemoryStores,
        dimming: reminders ListenerApi in MemoryStores,
        chatter: topic Chatter to [ListenerApi with Heard, ListenerApi with Echoed] in MemoryStores,
        quiet: topic Quiet in MemoryStores,
        news: sourced News => Unconfirmed to [ListenerApi with Heard] in Lasting,
        lost: undelivered,
    }
}

teatro_silo::silo! {
    /// Keeps its reminders and its topic in stores of the test's own.
    struct Library on Tokio {
        clock: clock,
        listeners: stored ListenerApi as Listener in MemoryStores,
        dimming: reminders ListenerApi in Shelves,
        chatter: topic Chatter to [ListenerApi with Heard, ListenerApi with Echoed] in Shelves,
    }
}

/// Fills a silo with those fields.
macro_rules! filled {
    ($silo:ident, $tell:ident) => {
        $silo {
            clock: Ticking { asked: true },
            listeners: Stored::new(MemoryStores),
            dimming: Reminders::new(MemoryStores),
            chatter: part::Topic::new(MemoryStores),
            quiet: part::Topic::new(MemoryStores),
            news: Sourced::new(Unconfirmed, Lasting),
            lost: Undelivered::new(move |lost| {
                let _hung_up = $tell.send(lost.loss);
            }),
        }
    };
}

/// Has a listener of the silo hear an item and be reminded.
macro_rules! hear {
    ($client:ident) => {
        let client = $client;
        assert_eq!(client.grain::<ListenerApi>(1_u32).listen(5).await, Ok(true));
        let said = ask::<TopicApi<Chatter>, _, _>(client, 5, Publish(42)).await;
        assert_eq!(said, Ok(()));
        assert_eq!(client.grain::<ListenerApi>(1_u32).light().await, Ok(()));
        let all = || async {
            let heard = client.grain::<ListenerApi>(1_u32).heard_all().await;
            heard == Ok(vec![("dimmed", 0), ("echoed", 42), ("heard", 42)])
        };
        assert!(eventually(all).await, "an item or the reminder never came");
    };
}

/// Uses every field of such a silo.
macro_rules! exercise {
    ($client:expr, $told:ident) => {
        let client = $client;
        let unheard = ask::<TopicApi<Quiet>, _, _>(client, 5, Publish(7)).await;
        assert_eq!(unheard, Ok(()));
        hear!(client);

        assert!($told.try_recv().is_err(), "nothing was lost yet");
        let refused = ask::<TopicApi<News>, _, _>(client, 5, Publish(1)).await;
        assert!(refused.is_err(), "the source took nothing");
        assert_eq!($told.try_recv(), Ok(Loss::Lost));
    };
}

#[tokio::test(start_paused = true)]
async fn a_silo_has_topics_reminders_and_a_clock() {
    let (tell, told) = mpsc::channel();
    let house = filled!(House, tell);
    let running = house.start(Tokio::current().unwrap()).unwrap();
    exercise!(running.client(), told);
    assert!(running.drain(DrainConfig::default()).await.is_clean());
}

#[tokio::test(start_paused = true)]
async fn a_silo_with_reminders_whose_drains_ask_no_clock_does_not_start() {
    let (tell, _told) = mpsc::channel();
    let house = House {
        clock: Ticking { asked: false },
        ..filled!(House, tell)
    };
    let interface = "described.listener";
    let refused = house.start(Tokio::current().unwrap()).err();
    assert_eq!(refused, Some(NotStarted::UndrainedClock { interface }));
}

#[tokio::test(start_paused = true)]
async fn a_silo_of_several_threads_keeps_reminders_and_topics_in_a_users_stores() {
    let (reminders, reminders_kept) = mpsc::channel();
    let (topics, topics_kept) = mpsc::channel();
    let library = Library {
        clock: Clock::default(),
        listeners: Stored::new(MemoryStores),
        dimming: Reminders::new(Shelves(reminders)),
        chatter: part::Topic::new(Shelves(topics)),
    };
    let running = library.start(Tokio::current().unwrap()).unwrap();
    let client = running.client();
    hear!(client);
    assert_eq!(reminders_kept.try_recv(), Ok(()), "no reminder was kept");
    assert_eq!(topics_kept.try_recv(), Ok(()), "no subscription was kept");
    assert!(running.drain(DrainConfig::default()).await.is_clean());
}

#[tokio::test(start_paused = true)]
async fn a_generic_silo_has_topics_reminders_and_a_clock() {
    let binding = TokioLocal::current().unwrap();
    let (tell, told) = mpsc::channel();
    // Neither `Send` nor `Sync`, as the channels of a binding may be.
    let tell = Rc::new(tell);
    let cabin = filled!(Cabin, tell);
    let running = cabin.start(binding.clone()).unwrap();
    let used = async {
        exercise!(running.client(), told);
        running.drain(DrainConfig::default()).await
    };
    assert!(binding.run_until(used).await.is_clean());
}

teatro_silo::silo! {
    struct Mine on Tokio {
        clock: clock,
        work: blocking,
    }
}

teatro_silo::silo! {
    struct LocalMine<B> where B: SpawnLocal, on local B {
        work: blocking,
    }
}

#[tokio::test(start_paused = true)]
async fn a_silo_has_a_pool_for_blocking_work() {
    let mine = Mine {
        clock: Clock::default(),
        work: BlockingPart::new(NonZeroUsize::MIN),
    };
    let running = mine.start(Tokio::current().unwrap()).unwrap();
    let mut client = running.client();
    let dug = LocalBlocking::blocking(&mut client, || 7).await;
    assert_eq!(dug, Ok(7));
    assert!(running.drain(DrainConfig::default()).await.is_clean());
}

#[tokio::test(start_paused = true)]
async fn a_generic_silo_has_a_pool_for_blocking_work() {
    let binding = TokioLocal::current().unwrap();
    let mine = LocalMine {
        work: BlockingPart::new(NonZeroUsize::MIN),
    };
    let running = mine.start(binding.clone()).unwrap();
    let used = async {
        let mut client = running.client();
        assert_eq!(LocalBlocking::blocking(&mut client, || 7).await, Ok(7));
        running.drain(DrainConfig::default()).await
    };
    assert!(binding.run_until(used).await.is_clean());
}

//! A silo handing out topic items that an outside source keeps, hosting only
//! the subscribers beside a publishing grain of its own, on both bindings.

#![expect(clippy::unwrap_used, reason = "test fixtures fail loudly")]

use teatro::Anywhere;
use teatro::Dispatch;
use teatro::Grain;
use teatro::LocalDispatch;
use teatro::NoReply;
use teatro::Pinned;
use teatro::runtime::Decode as _;
use teatro::runtime::Encode as _;
use teatro::system::Delivery;
use teatro::system::Topic;
use teatro::system::TopicApi;
use teatro_postcard::Postcard;
use teatro_silo::Enlists;
use teatro_silo::Sourced;
use teatro_silo::Stores;
use teatro_silo::Subscribers;
use teatro_tokio::MemoryStore;

/// Numbers said on channels keyed by number, which some stream outside the
/// silo keeps.
enum Chatter {}

impl Topic for Chatter {
    const NAMESPACE: &'static str = "sourced.chatter";
    type Key = u32;
    type Item = u32;
}

#[teatro::interface(
    name = "sourced.listener",
    version = 1,
    key = u32,
    placement = Anywhere,
    derive(Debug, Clone, PartialEq, Eq),
    mailbox(derive(Debug)),
)]
trait ListenerApi {
    fn listen(stream: u32) -> bool;
    #[query]
    fn logged() -> Vec<(u32, u32)>;
    /// An item of [`Chatter`], with the context its listener subscribed with.
    #[callback]
    fn heard(context: u32, item: u32);
}

impl From<(u32, u32)> for Heard {
    fn from((context, item): (u32, u32)) -> Self {
        Self { context, item }
    }
}

impl Delivery<Chatter> for Heard {
    type Context = u32;
}

#[derive(Debug, Default, Clone, Dispatch, LocalDispatch)]
struct Listener {
    heard: Vec<(u32, u32)>,
}

impl Grain for Listener {
    type Interface = ListenerApi;
    type Error = NoReply;
}

impl teatro::Virtual for Listener {}

/// Publishes to a stream that confirms nothing.
#[derive(Debug, Dispatch, LocalDispatch)]
struct Unconfirmed;

impl Grain for Unconfirmed {
    type Interface = TopicApi<Chatter>;
    type Error = NoReply;
}

impl Pinned for Unconfirmed {}

/// Stores that say they outlive the silo, as those on a server do.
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

macro_rules! suite {
    (
        $module:ident,
        $binding:ty,
        $task:ty,
        $flavor:ident,
        $handle:ident,
        $query:ident,
        $subscriptions:ident,
        $request:ident,
        $post:ident,
        $($test:item),* $(,)?
    ) => {
        mod $module {
            use core::future::Future;
            use core::future::ready;
            use core::time::Duration;

            use teatro::Activation as _;
            use teatro::GrainId;
            use teatro::NoReply;
            use teatro::$handle;
            use teatro::$query;
            use teatro::runtime::Fingerprint;
            use teatro::system::Publish;
            use teatro::system::SpawnApi;
            use teatro::system::SubscribersApi;
            use teatro::system::$subscriptions;
            use teatro::system::TopicApi;
            use teatro_silo::Boot;
            use teatro_silo::Capacity;
            use teatro_silo::Channels;
            use teatro_silo::Client;
            use teatro_silo::Cx;
            use teatro_silo::HandedOut;
            use teatro_silo::Host;
            use teatro_silo::HostConfig;
            use teatro_silo::Loss;
            use teatro_silo::NotStarted;
            use teatro_silo::PeerOf;
            use teatro_silo::Silo;
            use teatro_silo::SiloConfig;
            use teatro_silo::Sourced;
            use teatro_silo::SourcedHosts;
            use teatro_silo::Standalone;
            use teatro_silo::Stored;
            use teatro_silo::StoredConfig;
            use teatro_silo::Subscribers;
            use teatro_silo::Undeliverable;
            use teatro_silo::$flavor;
            use teatro_silo::given_up;
            use teatro_tokio::MemoryStores;
            use teatro_tokio::TokioChannels;

            use super::Chatter;
            use super::Heard;
            use super::Lasting;
            use super::Listen;
            use super::Listener;
            use super::ListenerApi;
            use super::Logged;
            use super::Unconfirmed;

            type ListenerCx = Cx<Fed, ListenerApi>;

            impl $handle<Listen, ListenerCx> for Listener {
                async fn handle(
                    &mut self,
                    Listen { stream }: Listen,
                    cx: &mut ListenerCx,
                ) -> Result<bool, NoReply> {
                    let me = cx.id().clone();
                    let context = me.key() * 10;
                    let subscribed = $subscriptions::<Chatter, ListenerApi, Heard>::subscribe(
                        cx, &stream, &me, context,
                    )
                    .await;
                    Ok(subscribed.is_ok())
                }
            }

            impl $handle<Heard, ListenerCx> for Listener {
                fn handle(
                    &mut self,
                    heard: Heard,
                    _: &mut ListenerCx,
                ) -> impl Future<Output = Result<(), NoReply>> {
                    self.heard.push((heard.context, heard.item));
                    ready(Ok(()))
                }
            }

            impl $query<Logged, ListenerCx> for Listener {
                fn query(
                    &self,
                    _: Logged,
                    _: &mut ListenerCx,
                ) -> impl Future<Output = Result<Vec<(u32, u32)>, NoReply>> {
                    ready(Ok(self.heard.clone()))
                }
            }

            type PublisherCx = Cx<Fed, TopicApi<Chatter>>;

            impl $query<Publish<Chatter>, PublisherCx> for Unconfirmed {
                fn query(
                    &self,
                    _: Publish<Chatter>,
                    cx: &mut PublisherCx,
                ) -> impl Future<Output = Result<(), NoReply>> {
                    given_up::<TopicApi<Chatter>, Publish<Chatter>, _>(cx.silo(), Loss::Lost);
                    ready(Err(NoReply))
                }
            }

            /// The interface and message of what was given up, and why.
            type Told = (Fingerprint, Fingerprint, Loss);

            /// The hosts of the topic, and of those listening to it.
            type Hosts = (
                SourcedHosts<Chatter, Fed>,
                Stored<Subscribers<Chatter, ListenerApi, Heard, Sourced>, Fed>,
            );

            /// A silo that routes no stream of the topic and no fanout.
            struct Fed {
                told: <TokioChannels as Channels>::Sender<Told>,
                binding: $binding,
                config: SiloConfig,
                spawner: Host<SpawnApi<$task>, Self>,
                listeners: Stored<Listener, Self>,
                chatter: SourcedHosts<Chatter, Self>,
                listening: Stored<Subscribers<Chatter, ListenerApi, Heard, Sourced>, Self>,
            }

            impl Silo for Fed {
                type Binding = $binding;
                type Flavor = <$binding as teatro_silo::binding::Threading>::Flavor;
                type Cluster = Standalone;

                fn binding(&self) -> &$binding {
                    &self.binding
                }

                fn config(&self) -> &SiloConfig {
                    &self.config
                }

                fn undelivered(&'static self, lost: &Undeliverable<PeerOf<Self>>) {
                    let told = (lost.header.interface, lost.header.message, lost.loss);
                    let _nobody_listens = TokioChannels::try_send(&self.told, told);
                }
            }

            teatro_silo::routes!(Fed {
                SpawnApi<$task> => spawner,
                stored ListenerApi = Listener => listeners,
                sourced Chatter => chatter,
                stored SubscribersApi<Chatter, ListenerApi, Heard>
                    = Subscribers<Chatter, ListenerApi, Heard, Sourced> => listening,
            });

            /// A silo not started yet whose topic `host` hosts beside its
            /// publisher, and what it gives up.
            fn fed(
                binding: $binding,
                host: impl FnOnce(&mut Boot<Fed>, Host<TopicApi<Chatter>, Fed>) -> Hosts,
            ) -> (
                Boot<Fed>,
                &'static Fed,
                <TokioChannels as Channels>::Receiver<Told>,
            ) {
                let (told, hears) = TokioChannels::channel(Capacity::Unbounded);
                let mut boot = Boot::new();
                let publisher = $flavor::pin_all(&mut boot, HostConfig::default(), Unconfirmed);
                let (chatter, listening) = host(&mut boot, publisher);
                let silo: &'static Fed = Box::leak(Box::new(Fed {
                    told,
                    binding,
                    config: SiloConfig::default(),
                    spawner: $flavor::spawner(&mut boot, HostConfig::default()),
                    listeners: $flavor::host_stored(
                        &mut boot,
                        StoredConfig::default(),
                        MemoryStores,
                    ),
                    chatter,
                    listening,
                }));
                (boot, silo, hears)
            }

            /// Host the topic with stores that outlive the silo.
            fn lasting(boot: &mut Boot<Fed>, publisher: Host<TopicApi<Chatter>, Fed>) -> Hosts {
                $flavor::sourced(boot, publisher, Lasting)
                    .subscriber::<ListenerApi, Heard>(StoredConfig::default())
                    .finish()
            }

            async fn hands_out(binding: $binding) {
                let (boot, silo, _hears) = fed(binding, lasting);
                let _running = boot.start(silo).unwrap();
                let client = Client::new(silo);
                let listener = GrainId::<ListenerApi>::new(1);
                let listen = client.$request(&listener, Listen { stream: 5 }).await.unwrap();
                assert_eq!(listen.reply().await, Ok(true));
                let handed =
                    $flavor::hand_out::<Chatter, ListenerApi, Heard, _>(silo, 5, 42).await;
                assert_eq!(handed, HandedOut::Done);
                let logged = client.$request(&listener, Logged).await.unwrap();
                assert_eq!(logged.reply().await, Ok(vec![(10, 42)]));
            }

            async fn refuses_fleeting_stores(binding: $binding) {
                let (boot, silo, _hears) = fed(binding, |boot, publisher| {
                    $flavor::sourced(boot, publisher, MemoryStores)
                        .subscriber::<ListenerApi, Heard>(StoredConfig::default())
                        .finish()
                });
                let interface = "sourced.listener";
                assert_eq!(
                    boot.start(silo).err(),
                    Some(NotStarted::StoreEnds { interface })
                );
            }

            async fn reports_what_the_source_did_not_take(binding: $binding) {
                let (boot, silo, mut hears) = fed(binding, lasting);
                let _running = boot.start(silo).unwrap();
                let stream = GrainId::<TopicApi<Chatter>>::new(5);
                let posted = Client::new(silo).$post(&stream, Publish(42)).await;
                assert!(posted.is_ok());
                let told = TokioChannels::recv(&mut hears);
                let told = tokio::time::timeout(Duration::from_secs(10), told).await;
                let expected = (
                    Fingerprint::interface::<TopicApi<Chatter>>(),
                    Fingerprint::message::<Publish<Chatter>>(),
                    Loss::Lost,
                );
                assert_eq!(told, Ok(Some(expected)));
            }

            $($test)*
        }
    };
}

suite!(
    shared_sourced,
    teatro_tokio::Tokio,
    teatro_silo::SendTask,
    shared,
    Handle,
    Query,
    Subscriptions,
    request,
    post,
    teatro_silo::tasks!(Fed {
        virtual Listener,
        pinned Unconfirmed,
    });,
    #[tokio::test]
    async fn a_silo_without_streams_hands_items_to_its_subscribers() {
        hands_out(teatro_tokio::Tokio::current().unwrap()).await;
    },
    #[tokio::test]
    async fn a_silo_whose_store_of_subscribers_ends_with_it_does_not_start() {
        refuses_fleeting_stores(teatro_tokio::Tokio::current().unwrap()).await;
    },
    #[tokio::test]
    async fn a_one_way_item_the_source_did_not_take_is_reported() {
        reports_what_the_source_did_not_take(teatro_tokio::Tokio::current().unwrap()).await;
    }
);

suite!(
    local_sourced,
    teatro_tokio::TokioLocal,
    teatro_silo::LocalTask,
    local,
    LocalHandle,
    LocalQuery,
    LocalSubscriptions,
    request_local,
    post_local,
    #[tokio::test]
    async fn a_silo_without_streams_hands_items_to_its_subscribers() {
        let binding = teatro_tokio::TokioLocal::current().unwrap();
        binding.run_until(hands_out(binding.clone())).await;
    },
    #[tokio::test]
    async fn a_silo_whose_store_of_subscribers_ends_with_it_does_not_start() {
        let binding = teatro_tokio::TokioLocal::current().unwrap();
        binding
            .run_until(refuses_fleeting_stores(binding.clone()))
            .await;
    },
    #[tokio::test]
    async fn a_one_way_item_the_source_did_not_take_is_reported() {
        let binding = teatro_tokio::TokioLocal::current().unwrap();
        binding
            .run_until(reports_what_the_source_did_not_take(binding.clone()))
            .await;
    }
);

/// Two subscribers and their contexts, as a store keeps them.
const STORED: [u8; 5] = [2, 5, 50, 6, 60];

/// Load [`STORED`] into subscribers marked `E`: what they say they hold, and
/// what they are stored as.
fn loaded<E: 'static>() -> (String, [u8; STORED.len()]) {
    let subscribers: Subscribers<Chatter, ListenerApi, Heard, E> =
        Postcard.decode(&STORED).unwrap();
    let mut stored = [0; STORED.len()];
    let written = Postcard.encode(&subscribers, &mut stored).unwrap();
    assert_eq!(written, STORED.len());
    (format!("{subscribers:?}"), stored)
}

#[test]
fn subscribers_keep_their_stored_form_whichever_backend_hosts_them() {
    let held = (String::from("[5, 6]"), STORED);
    assert_eq!(loaded::<Enlists>(), held);
    assert_eq!(loaded::<Sourced>(), held);
}

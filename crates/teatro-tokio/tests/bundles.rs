//! Topics and virtual grains hosted through the bundled helpers, on both
//! bindings.

use core::future::Future;
use core::time::Duration;

use teatro::Anywhere;
use teatro::Dispatch;
use teatro::Grain;
use teatro::LocalDispatch;
use teatro::NoReply;
use teatro::system::Delivery;
use teatro::system::Topic;

enum Chatter {}

impl Topic for Chatter {
    const NAMESPACE: &'static str = "bundles.chatter";
    type Key = u32;
    type Item = u32;
}

#[teatro::interface(
    name = "bundles.listener",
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

async fn eventually<F: Future<Output = bool>>(mut check: impl FnMut() -> F) -> bool {
    for _ in 0..400 {
        if check().await {
            return true;
        }
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
    false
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
        { $($routes:tt)* },
        $($test:item),* $(,)?
    ) => {
        mod $module {
            use core::future::Future;
            use core::future::ready;

            use teatro::Activation as _;
            use teatro::GrainId;
            use teatro::NoReply;
            use teatro::$handle;
            use teatro::$query;
            use teatro::system::$subscriptions;
            use teatro::system::Load;
            use teatro::system::Publish;
            use teatro::system::SpawnApi;
            use teatro::system::StoreApi;
            use teatro::system::SubscribersApi;
            use teatro::system::TopicApi;
            use teatro_silo::Boot;
            use teatro_silo::Client;
            use teatro_silo::Host;
            use teatro_silo::Silo;
            use teatro_silo::SiloConfig;
            use teatro_silo::Standalone;
            use teatro_silo::Stored;
            use teatro_silo::StoredConfig;
            use teatro_silo::Subscribers;
            use teatro_silo::TopicConfig;
            use teatro_silo::TopicHosts;
            use teatro_silo::$flavor;
            use teatro_tokio::MemoryStore;

            use super::Chatter;
            use super::Heard;
            use super::Listen;
            use super::Listener;
            use super::ListenerApi;
            use super::Logged;
            use super::eventually;

            type ListenerCx = teatro_silo::Cx<Node, ListenerApi>;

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

            struct Node {
                binding: $binding,
                config: SiloConfig,
                spawner: Host<SpawnApi<$task>, Self>,
                listeners: Stored<Listener, Self>,
                chatter: TopicHosts<Chatter, Self>,
                listening: Stored<Subscribers<Chatter, ListenerApi, Heard>, Self>,
            }

            impl Silo for Node {
                type Binding = $binding;
                type Cluster = Standalone;

                fn binding(&self) -> &$binding {
                    &self.binding
                }

                fn config(&self) -> &SiloConfig {
                    &self.config
                }
            }

            teatro_silo::routes!(Node {
                SpawnApi<$task> => spawner,
                $($routes)*
            });

            fn node(binding: $binding, one_call: bool) -> &'static Node {
                let mut boot = Boot::new();
                let stored = StoredConfig::default;
                let (chatter, listening) = if one_call {
                    $flavor::topic_for::<Chatter, ListenerApi, Heard, Node, _, _>(
                        &mut boot,
                        TopicConfig::default(),
                        stored(),
                        MemoryStore::default(),
                        MemoryStore::default(),
                    )
                } else {
                    let mut chatter = $flavor::topic::<Chatter, Node, _>(
                        &mut boot,
                        TopicConfig::default(),
                        MemoryStore::default(),
                    );
                    let listening = chatter.subscribers::<ListenerApi, Heard, _>(
                        &mut boot,
                        stored(),
                        MemoryStore::default(),
                    );
                    (chatter.finish(&mut boot), listening)
                };
                let node: &'static Node = Box::leak(Box::new(Node {
                    binding,
                    config: SiloConfig::default(),
                    spawner: $flavor::spawner(&mut boot, Default::default()),
                    listeners: $flavor::host_stored(&mut boot, stored(), MemoryStore::default()),
                    chatter,
                    listening,
                }));
                assert!(boot.start(node).is_ok(), "the binding refused a grain");
                node
            }

            async fn exercise(node: &'static Node) {
                let client = Client::new(node);
                let listen = client
                    .$request(&GrainId::<ListenerApi>::new(1), Listen { stream: 5 })
                    .await
                    .unwrap();
                assert_eq!(listen.reply().await, Ok(true));
                let said = client
                    .$request(&GrainId::<TopicApi<Chatter>>::new(5), Publish(42))
                    .await
                    .unwrap();
                assert_eq!(said.reply().await, Ok(()));
                let logged = || async {
                    let asked = client
                        .$request(&GrainId::<ListenerApi>::new(1), Logged)
                        .await
                        .unwrap();
                    asked.reply().await == Ok(vec![(10, 42)])
                };
                assert!(eventually(logged).await, "the item never arrived");
                let stored = || async {
                    let key = GrainId::<StoreApi<Listener>>::new(GrainId::new(1));
                    let loaded = client
                        .$request(&key, Load::<Listener>::new())
                        .await
                        .unwrap();
                    let loaded = loaded.reply().await.unwrap();
                    loaded.map(|(listener, _tag)| listener.heard) == Some(vec![(10, 42)])
                };
                assert!(eventually(stored).await, "the grain was never stored");
            }

            $($test)*
        }
    };
}

suite!(
    shared_bundles,
    teatro_tokio::Tokio,
    teatro_silo::SendTask,
    shared,
    Handle,
    Query,
    Subscriptions,
    request,
    {
        stored ListenerApi = Listener => listeners,
        topic Chatter => chatter,
        stored SubscribersApi<Chatter, ListenerApi, Heard> = Subscribers<Chatter, ListenerApi, Heard> => listening,
    },
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn a_built_topic_delivers_and_its_grains_are_stored() {
        exercise(node(teatro_tokio::Tokio::current().unwrap(), false)).await;
    },
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn a_topic_hosted_in_one_call_delivers_and_its_grains_are_stored() {
        exercise(node(teatro_tokio::Tokio::current().unwrap(), true)).await;
    }
);

suite!(
    local_bundles,
    teatro_tokio::TokioLocal,
    teatro_silo::LocalTask,
    local,
    LocalHandle,
    LocalQuery,
    LocalSubscriptions,
    request_local,
    {
        ListenerApi => listeners.grains,
        StoreApi<Listener> => listeners.store,
        TopicApi<Chatter> => chatter.publisher,
        teatro::system::StreamApi<Chatter> => chatter.streams.grains,
        StoreApi<teatro_silo::Stream<Chatter>> => chatter.streams.store,
        teatro_silo::FanoutApi<Chatter> => chatter.fanout,
        SubscribersApi<Chatter, ListenerApi, Heard> => listening.grains,
        StoreApi<Subscribers<Chatter, ListenerApi, Heard>> => listening.store,
    },
    #[tokio::test]
    async fn a_built_topic_delivers_and_its_grains_are_stored() {
        let binding = teatro_tokio::TokioLocal::current().unwrap();
        let node = node(binding.clone(), false);
        binding.run_until(exercise(node)).await;
    },
    #[tokio::test]
    async fn a_topic_hosted_in_one_call_delivers_and_its_grains_are_stored() {
        let binding = teatro_tokio::TokioLocal::current().unwrap();
        let node = node(binding.clone(), true);
        binding.run_until(exercise(node)).await;
    }
);

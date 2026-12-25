//! Topics and virtual grains hosted through the bundled helpers, on both
//! bindings.

use teatro::Anywhere;
use teatro::Dispatch;
use teatro::Grain;
use teatro::Interfaces;
use teatro::LocalDispatch;
use teatro::NoReply;
use teatro::system::Delivery;
use teatro::system::Topic;
use teatro_fixtures::eventually;

enum Chatter {}

impl Topic for Chatter {
    const NAMESPACE: &'static str = "bundles.chatter";
    type Key = u32;
    type Item = u32;
}

enum Quiet {}

impl Topic for Quiet {
    const NAMESPACE: &'static str = "bundles.quiet";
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
    #[callback]
    fn echoed(context: u32, item: u32);
}

impl From<(u32, u32)> for Heard {
    fn from((context, item): (u32, u32)) -> Self {
        Self { context, item }
    }
}

impl Delivery<Chatter> for Heard {
    type Context = u32;
}

impl From<(u32, u32)> for Echoed {
    fn from((context, item): (u32, u32)) -> Self {
        Self { context, item }
    }
}

impl Delivery<Chatter> for Echoed {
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

#[teatro::interface(
    name = "bundles.lamp",
    version = 1,
    key = u32,
    placement = Anywhere,
    derive(Debug, Clone, Copy, PartialEq, Eq),
    mailbox(derive(Debug, Clone)),
)]
trait LampApi {
    fn light();
    #[query]
    fn dimmed() -> u32;
}

#[teatro::interface(
    private,
    derive(Debug, Clone, Copy, PartialEq, Eq),
    mailbox(derive(Debug, Clone))
)]
trait LampReminders {
    #[message(name = "bundles.lamp.dim")]
    fn dim();
}

#[derive(Debug, Default, Clone, Dispatch, LocalDispatch, Interfaces)]
#[interfaces(LampReminders)]
struct Lamp {
    dimmed: u32,
}

impl Grain for Lamp {
    type Interface = LampApi;
    type Error = NoReply;
}

impl teatro::Virtual for Lamp {}

macro_rules! suite {
    (
        $module:ident,
        $binding:ty,
        $task:ty,
        $kind:ty,
        $flavor:ident,
        $handle:ident,
        $query:ident,
        $subscriptions:ident,
        $set_reminder:ident,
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
            use teatro::system::$set_reminder;
            use teatro::system::ReminderName;
            use teatro::system::Schedule;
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
            use teatro_silo::ReminderHosts;
            use teatro_silo::RemindersConfig;
            use teatro_silo::TopicConfig;
            use teatro_silo::TopicHosts;
            use teatro_silo::$flavor;
            use teatro_tokio::MemoryStores;

            use super::Chatter;
            use super::Dim;
            use super::Echoed;
            use super::Dimmed;
            use super::Heard;
            use super::Lamp;
            use super::LampApi;
            use super::Light;
            use super::Listen;
            use super::Listener;
            use super::ListenerApi;
            use super::Logged;
            use super::Quiet;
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
                    let heard = $subscriptions::<Chatter, ListenerApi, Heard>::subscribe(
                        cx, &stream, &me, context,
                    )
                    .await;
                    let echoed = $subscriptions::<Chatter, ListenerApi, Echoed>::subscribe(
                        cx,
                        &stream,
                        &me,
                        context + 1,
                    )
                    .await;
                    Ok(heard.is_ok() && echoed.is_ok())
                }
            }

            impl $handle<Heard, ListenerCx> for Listener {
                fn handle(
                    &mut self,
                    heard: Heard,
                    _: &mut ListenerCx,
                ) -> impl Future<Output = Result<(), NoReply>> {
                    self.heard.push((heard.context, heard.item));
                    self.heard.sort_unstable();
                    ready(Ok(()))
                }
            }

            impl $handle<Echoed, ListenerCx> for Listener {
                fn handle(
                    &mut self,
                    echoed: Echoed,
                    _: &mut ListenerCx,
                ) -> impl Future<Output = Result<(), NoReply>> {
                    self.heard.push((echoed.context, echoed.item));
                    self.heard.sort_unstable();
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

            type LampCx = teatro_silo::Cx<Node, LampApi>;

            impl $handle<Light, LampCx> for Lamp {
                async fn handle(&mut self, _: Light, cx: &mut LampCx) -> Result<(), NoReply> {
                    let soon = Schedule::once(core::time::Duration::from_millis(1));
                    $set_reminder::<Lamp>::remind(cx, ReminderName::new("dim"), soon, Dim).await?;
                    Ok(())
                }
            }

            impl $handle<Dim, LampCx> for Lamp {
                fn handle(
                    &mut self,
                    _: Dim,
                    _: &mut LampCx,
                ) -> impl Future<Output = Result<(), NoReply>> {
                    self.dimmed += 1;
                    ready(Ok(()))
                }
            }

            impl $query<Dimmed, LampCx> for Lamp {
                fn query(
                    &self,
                    _: Dimmed,
                    _: &mut LampCx,
                ) -> impl Future<Output = Result<u32, NoReply>> {
                    ready(Ok(self.dimmed))
                }
            }

            struct Node {
                binding: $binding,
                config: SiloConfig,
                spawner: Host<SpawnApi<$task>, Self>,
                listeners: Stored<Listener, Self>,
                chatter: TopicHosts<Chatter, Self>,
                listening: Stored<Subscribers<Chatter, ListenerApi, Heard>, Self>,
                echoing: Stored<Subscribers<Chatter, ListenerApi, Echoed>, Self>,
                quiet: TopicHosts<Quiet, Self>,
                lamps: Stored<Lamp, Self>,
                lamp_reminders: ReminderHosts<LampApi, Self>,
                clock: Host<teatro_silo::ClockApi<$kind>, Self>,
            }

            impl Silo for Node {
                type Binding = $binding;
                type Flavor = <$binding as teatro_silo::binding::Threading>::Flavor;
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
                stored LampApi as Lamp => lamps,
                SetReminderApi<LampApi, _> => lamp_reminders,
                teatro_silo::ClockApi<$kind> => clock,
                $($routes)*
            });

            fn node(binding: $binding) -> &'static Node {
                let mut boot = Boot::new();
                let stored = StoredConfig::default;
                let (chatter, listening, echoing) =
                    $flavor::topic(&mut boot, TopicConfig::default(), MemoryStores)
                        .subscriber::<ListenerApi, Heard>(stored())
                        .subscriber::<ListenerApi, Echoed>(stored())
                        .finish();
                let quiet = $flavor::topic(&mut boot, TopicConfig::default(), MemoryStores).finish();
                let node: &'static Node = Box::leak(Box::new(Node {
                    binding,
                    config: SiloConfig::default(),
                    spawner: $flavor::spawner(&mut boot, Default::default()),
                    listeners: $flavor::host_stored(&mut boot, stored(), MemoryStores),
                    chatter,
                    listening,
                    echoing,
                    quiet,
                    lamps: $flavor::host_stored(&mut boot, stored(), MemoryStores),
                    lamp_reminders: $flavor::host_reminders(&mut boot, RemindersConfig::default(), teatro_silo::MemoryStores),
                    clock: $flavor::clock(&mut boot, teatro_silo::ClockConfig::default()),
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
                let unheard = client
                    .$request(&GrainId::<TopicApi<Quiet>>::new(5), Publish(7))
                    .await
                    .unwrap();
                assert_eq!(unheard.reply().await, Ok(()));
                let logged = || async {
                    let asked = client
                        .$request(&GrainId::<ListenerApi>::new(1), Logged)
                        .await
                        .unwrap();
                    asked.reply().await == Ok(vec![(10, 42), (11, 42)])
                };
                assert!(eventually(logged).await, "the item never arrived");
                let stored = || async {
                    let key = GrainId::<StoreApi<Listener>>::new(GrainId::new(1));
                    let loaded = client
                        .$request(&key, Load::<Listener>::new())
                        .await
                        .unwrap();
                    let loaded = loaded.reply().await.unwrap();
                    loaded.map(|(listener, _tag)| listener.heard) == Some(vec![(10, 42), (11, 42)])
                };
                assert!(eventually(stored).await, "the grain was never stored");
            }

            async fn dim(node: &'static Node) {
                let client = Client::new(node);
                let lamp = GrainId::<LampApi>::new(3);
                let lit = client.$request(&lamp, Light).await.unwrap();
                assert_eq!(lit.reply().await, Ok(()));
                let dimmed = || async {
                    let asked = client.$request(&lamp, Dimmed).await.unwrap();
                    asked.reply().await == Ok(1)
                };
                assert!(eventually(dimmed).await, "the reminder never reached the lamp");
                let stored = || async {
                    let key = GrainId::<StoreApi<Lamp>>::new(lamp.clone());
                    let loaded = client.$request(&key, Load::<Lamp>::new()).await.unwrap();
                    let loaded = loaded.reply().await.unwrap();
                    loaded.map(|(lamp, _tag)| lamp.dimmed) == Some(1)
                };
                assert!(eventually(stored).await, "the lamp was never stored");
            }

            $($test)*
        }
    };
}

suite!(
    shared_bundles,
    teatro_tokio::Tokio,
    teatro_silo::SendTask,
    teatro_silo::Shared,
    shared,
    Handle,
    Query,
    Subscriptions,
    SetReminder,
    request,
    {
        stored ListenerApi = Listener => listeners,
        topic Chatter => chatter,
        stored SubscribersApi<Chatter, ListenerApi, Heard> = Subscribers<Chatter, ListenerApi, Heard> => listening,
        stored SubscribersApi<Chatter, ListenerApi, Echoed> = Subscribers<Chatter, ListenerApi, Echoed> => echoing,
        topic Quiet => quiet,
    },
    teatro_silo::tasks!(Node {
        virtual Listener,
        virtual Lamp,
    });,
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn a_topic_delivers_and_its_grains_are_stored() {
        exercise(node(teatro_tokio::Tokio::current().unwrap())).await;
    },
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn a_stored_grain_with_a_private_interface_takes_its_reminder() {
        dim(node(teatro_tokio::Tokio::current().unwrap())).await;
    }
);

suite!(
    local_bundles,
    teatro_tokio::TokioLocal,
    teatro_silo::LocalTask,
    teatro_silo::Local,
    local,
    LocalHandle,
    LocalQuery,
    LocalSubscriptions,
    LocalSetReminder,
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
        SubscribersApi<Chatter, ListenerApi, Echoed> => echoing.grains,
        StoreApi<Subscribers<Chatter, ListenerApi, Echoed>> => echoing.store,
        TopicApi<Quiet> => quiet.publisher,
        teatro::system::StreamApi<Quiet> => quiet.streams.grains,
        StoreApi<teatro_silo::Stream<Quiet>> => quiet.streams.store,
        teatro_silo::FanoutApi<Quiet> => quiet.fanout,
    },
    #[tokio::test]
    async fn a_topic_delivers_and_its_grains_are_stored() {
        let binding = teatro_tokio::TokioLocal::current().unwrap();
        let node = node(binding.clone());
        binding.run_until(exercise(node)).await;
    },
    #[tokio::test]
    async fn a_stored_grain_with_a_private_interface_takes_its_reminder() {
        let binding = teatro_tokio::TokioLocal::current().unwrap();
        let node = node(binding.clone());
        binding.run_until(dim(node)).await;
    }
);

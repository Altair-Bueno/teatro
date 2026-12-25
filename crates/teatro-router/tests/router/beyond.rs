//! Routes beyond a silo's domain, in front of a directory of its own, on
//! both kinds of executor.

use core::convert::Infallible;
use core::future::Future;
use core::future::ready;
use core::time::Duration;
use std::collections::HashSet;

use duplicate::duplicate;
use teatro::Anywhere;
use teatro::GrainId;
use teatro::GrainInterface;
use teatro::Handle;
use teatro::LocalHandle;
use teatro::LocalQuery;
use teatro::Message;
use teatro::NoReply;
use teatro::Pinned;
use teatro::Query;
use teatro::runtime::Fingerprint;
use teatro::system::Advertise;
use teatro::system::Claim;
use teatro::system::ClaimNumber;
use teatro::system::Claimed;
use teatro::system::DirectoryApi;
use teatro::system::Eligible;
use teatro::system::Hosting;
use teatro::system::Leave;
use teatro::system::Locate;
use teatro::system::Located;
use teatro::system::Release;
use teatro::system::Renew;
use teatro::system::Sharing;
use teatro::system::Superseded;
use teatro::system::Term;
use teatro_router::beyond::Alone;
use teatro_router::beyond::Beyond;
use teatro_router::beyond::FindRoute;
use teatro_router::beyond::ReplaceRoutes;
use teatro_router::beyond::RouteTable;
use teatro_router::beyond::Routes;
use teatro_router::beyond::RoutesApi;
use teatro_silo::Boot;
use teatro_silo::Client;
use teatro_silo::Host;
use teatro_silo::HostConfig;
use teatro_silo::Seed;
use teatro_silo::Silo;
use teatro_silo::SiloConfig;
use teatro_silo::Standalone;
use teatro_silo::local;
use teatro_silo::shared;
use teatro_tokio::Tokio;
use teatro_tokio::TokioLocal;
use tokio::sync::mpsc;

type Peer = u32;
type Dir = DirectoryApi<Vec<u8>, Peer>;

#[teatro::interface(name = "test.beyond.device", version = 1, key = u8, placement = Anywhere)]
trait DeviceApi {}

#[teatro::interface(name = "test.beyond.other", version = 1, key = u8, placement = Anywhere)]
trait OtherApi {}

/// Who holds what the domain's own directory is asked about.
const HOLDER: Peer = 90;
/// The peers with routes.
const FIRST: Peer = 1;
const SECOND: Peer = 2;
const THIRD: Peer = 3;
/// The one with a route for a key of its own.
const KEYED: Peer = 7;

/// The domain's own directory: tells the test what it is asked, and names
/// [`HOLDER`] for every grain. It takes every message as a write.
#[derive(teatro::LocalDispatch, teatro::Dispatch)]
#[dispatch(writes)]
struct Domain(mpsc::UnboundedSender<&'static str>);

impl teatro::Grain for Domain {
    type Interface = Dir;
    type Error = Infallible;
}

impl Pinned for Domain {}

duplicate! {
[
    handle_trait maybe_send message reply answer;
    [LocalHandle] [] [Renew] [Result<Term, Superseded>] [Err(Superseded)];
    [LocalHandle] [] [Leave] [()] [()];
    [LocalHandle] [] [Advertise<Vec<u8>>] [()] [()];
    [LocalHandle] [] [Release<Vec<u8>>] [()] [()];
    [LocalHandle] [] [Claim<Vec<u8>, Peer>] [Result<(), Claimed<Peer>>] [Err(Claimed(HOLDER))];
    [LocalHandle] [] [Locate<Vec<u8>, Peer>] [Located<Peer>] [Located::At(HOLDER)];
    [Handle] [+ Send] [Renew] [Result<Term, Superseded>] [Err(Superseded)];
    [Handle] [+ Send] [Leave] [()] [()];
    [Handle] [+ Send] [Advertise<Vec<u8>>] [()] [()];
    [Handle] [+ Send] [Release<Vec<u8>>] [()] [()];
    [Handle] [+ Send] [Claim<Vec<u8>, Peer>] [Result<(), Claimed<Peer>>] [Err(Claimed(HOLDER))];
    [Handle] [+ Send] [Locate<Vec<u8>, Peer>] [Located<Peer>] [Located::At(HOLDER)];
]
impl<C> handle_trait<message, C> for Domain {
    fn handle(
        &mut self,
        _: message,
        _: &mut C,
    ) -> impl Future<Output = Result<reply, Infallible>> maybe_send {
        let _test_gone = self.0.send(<message as Message>::NAME);
        ready(Ok(answer))
    }
}
}

fn locate<J: GrainInterface>(key: u8) -> Locate<Vec<u8>, Peer> {
    Locate::new(Fingerprint::interface::<J>(), 1, vec![key])
}

fn claim<J: GrainInterface>(key: u8) -> Claim<Vec<u8>, Peer> {
    Claim::new(Fingerprint::interface::<J>(), vec![key], ClaimNumber(1))
}

/// The routes a silo starts with.
fn first_routes() -> Routes<Peer> {
    Routes::new()
        .every::<DeviceApi>(FIRST, [SECOND, THIRD])
        .key::<DeviceApi>([7], KEYED, [])
        .key::<OtherApi>([7], KEYED, [])
}

fn routed<D>(inner: D) -> Beyond<D> {
    Beyond::new(Seed::from_bytes([7; 16]), inner)
}

/// A table of routes that answers no lookup.
#[derive(teatro::LocalDispatch, teatro::Dispatch)]
struct Mute;

impl teatro::Grain for Mute {
    type Interface = RoutesApi<Peer>;
    type Error = NoReply;
}

impl Pinned for Mute {}

duplicate! {
[
    handle_trait query_trait maybe_send;
    [LocalHandle] [LocalQuery] [];
    [Handle] [Query] [+ Send];
]
impl<C> handle_trait<ReplaceRoutes<Peer>, C> for Mute {
    fn handle(
        &mut self,
        _: ReplaceRoutes<Peer>,
        _: &mut C,
    ) -> impl Future<Output = Result<(), NoReply>> maybe_send {
        ready(Err(NoReply))
    }
}

impl<C> query_trait<FindRoute<Peer>, C> for Mute {
    fn query(
        &self,
        _: FindRoute<Peer>,
        _: &mut C,
    ) -> impl Future<Output = Result<Option<Peer>, NoReply>> maybe_send {
        ready(Err(NoReply))
    }
}
}

/// Runs a scenario where the grains of its silo run too.
trait Drive {
    async fn drive(&self, scenario: impl Future<Output = ()>);
}

impl Drive for TokioLocal {
    async fn drive(&self, scenario: impl Future<Output = ()>) {
        self.run_until(scenario).await;
    }
}

impl Drive for Tokio {
    async fn drive(&self, scenario: impl Future<Output = ()>) {
        scenario.await;
    }
}

macro_rules! scenarios {
    ($name:ident, $flavour:ident, $binding:ty, $request:ident $(, $tasks:item)?) => {
        mod $name {
            use super::*;

            $($tasks)?

            struct Node {
                binding: $binding,
                config: SiloConfig,
                directory: Host<Dir, Self>,
                table: Host<RoutesApi<Peer>, Self>,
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
                Dir => directory,
                RoutesApi<Peer> => table,
            });

            fn start(host: impl FnOnce(&mut Boot<Node>) -> Host<Dir, Node>) -> &'static Node {
                start_with(host, |boot| {
                    let table = RouteTable::new(first_routes());
                    $flavour::pin_all(boot, HostConfig::default(), table)
                })
            }

            fn start_with(
                directory: impl FnOnce(&mut Boot<Node>) -> Host<Dir, Node>,
                table: impl FnOnce(&mut Boot<Node>) -> Host<RoutesApi<Peer>, Node>,
            ) -> &'static Node {
                let mut boot = Boot::new();
                let directory = directory(&mut boot);
                let table = table(&mut boot);
                let silo: &'static Node = Box::leak(Box::new(Node {
                    binding: <$binding>::current().unwrap(),
                    config: SiloConfig::default(),
                    directory,
                    table,
                }));
                let _running = boot.start(silo).unwrap();
                silo
            }

            async fn ask<M>(silo: &'static Node, msg: M) -> Result<M::Reply, NoReply>
            where
                M: Message<Reply: Send> + Send,
                Dir: teatro::Receives<M>,
            {
                let asked = Client::new(silo).$request(&GrainId::<Dir>::new(()), msg);
                let Ok(asked) = asked.await else {
                    return Err(NoReply);
                };
                asked.reply().await.map_err(NoReply::from)
            }

            async fn replace(silo: &'static Node, routes: Routes<Peer>) {
                let table = GrainId::<RoutesApi<Peer>>::new(());
                let sent = Client::new(silo).$request(&table, ReplaceRoutes(routes));
                let replaced = sent.await.ok().unwrap();
                assert_eq!(replaced.reply().await, Ok(()));
            }

            #[tokio::test(start_paused = true)]
            async fn lookups_and_claims_follow_the_table_that_replaced_the_first() {
                let (told, _asked) = mpsc::unbounded_channel();
                let silo = start(|boot| {
                    $flavour::pin_all(boot, HostConfig::default(), routed(Domain(told)))
                });
                let scenario = async {
                    let claimed = ask(silo, claim::<DeviceApi>(7)).await.unwrap();
                    assert_eq!(claimed, Err(Claimed(KEYED)));
                    let routes = Routes::new().key::<DeviceApi>([7], SECOND, []);
                    replace(silo, routes).await;
                    let claimed = ask(silo, claim::<DeviceApi>(7)).await.unwrap();
                    assert_eq!(claimed, Err(Claimed(SECOND)));
                    assert_eq!(ask(silo, locate::<DeviceApi>(7)).await, Ok(Located::At(SECOND)));
                    // No route is left of the first table.
                    assert_eq!(ask(silo, locate::<OtherApi>(7)).await, Ok(Located::At(HOLDER)));
                    replace(silo, Routes::new()).await;
                    let claimed = ask(silo, claim::<DeviceApi>(7)).await.unwrap();
                    assert_eq!(claimed, Err(Claimed(HOLDER)));
                };
                silo.binding.drive(scenario).await;
            }

            #[tokio::test(start_paused = true)]
            async fn a_table_that_does_not_answer_lets_no_grain_be_claimed() {
                let (told, mut asked) = mpsc::unbounded_channel();
                let silo = start_with(
                    |boot| $flavour::pin_all(boot, HostConfig::default(), routed(Domain(told))),
                    |boot| $flavour::pin_all(boot, HostConfig::default(), Mute),
                );
                let scenario = async {
                    // Whether the table has a route for it is not known.
                    for key in [7, 8] {
                        assert_eq!(ask(silo, claim::<OtherApi>(key)).await, Err(NoReply));
                        assert_eq!(ask(silo, locate::<OtherApi>(key)).await, Err(NoReply));
                    }
                    assert!(asked.try_recv().is_err(), "the domain was asked");
                };
                silo.binding.drive(scenario).await;
            }

            #[tokio::test(start_paused = true)]
            async fn routes_answer_for_their_grains_and_leave_the_rest_to_the_domain() {
                let (told, mut asked) = mpsc::unbounded_channel();
                let silo = start(|boot| {
                    $flavour::pin_all(boot, HostConfig::default(), routed(Domain(told)))
                });
                let scenario = async {
                    for _ in 0..3 {
                        assert_eq!(ask(silo, locate::<DeviceApi>(7)).await, Ok(Located::At(KEYED)));
                        let claimed = ask(silo, claim::<DeviceApi>(7)).await.unwrap();
                        assert_eq!(claimed, Err(Claimed(KEYED)));
                        tokio::time::advance(Duration::from_secs(1)).await;
                    }
                    assert_eq!(ask(silo, locate::<OtherApi>(7)).await, Ok(Located::At(KEYED)));
                    assert!(asked.try_recv().is_err(), "the domain heard of a route");

                    assert_eq!(ask(silo, locate::<OtherApi>(8)).await, Ok(Located::At(HOLDER)));
                    let claimed = ask(silo, claim::<OtherApi>(8)).await.unwrap();
                    assert_eq!(claimed, Err(Claimed(HOLDER)));
                    let (interface, lease) =
                        (Fingerprint::interface::<DeviceApi>(), Duration::from_secs(1));
                    assert_eq!(ask(silo, Renew { lease }).await, Ok(Err(Superseded)));
                    let advertise = Advertise {
                        interface,
                        version: 1,
                        eligible: Eligible::AnyKey,
                        hosting: Hosting::Open,
                        sharing: Sharing::One,
                    };
                    assert_eq!(ask(silo, advertise).await, Ok(()));
                    let release = Release {
                        interface,
                        key: vec![7],
                        number: ClaimNumber(1),
                    };
                    assert_eq!(ask(silo, release).await, Ok(()));
                    assert_eq!(ask(silo, Leave).await, Ok(()));
                    let mut heard = Vec::new();
                    while let Ok(name) = asked.try_recv() {
                        heard.push(name);
                    }
                    assert_eq!(
                        heard,
                        [
                            Locate::<Vec<u8>, Peer>::NAME,
                            Claim::<Vec<u8>, Peer>::NAME,
                            Renew::NAME,
                            Advertise::<Vec<u8>>::NAME,
                            Release::<Vec<u8>>::NAME,
                            Leave::NAME,
                        ]
                    );
                };
                silo.binding.drive(scenario).await;
            }

            /// Whatever the pace at which it is asked: here one that a turn
            /// taken from the clock would never see change.
            #[tokio::test(start_paused = true)]
            async fn a_route_with_several_peers_names_each_of_them_in_time() {
                let (told, _asked) = mpsc::unbounded_channel();
                let silo = start(|boot| {
                    $flavour::pin_all(boot, HostConfig::default(), routed(Domain(told)))
                });
                let scenario = async {
                    let (mut located, mut claimed) = (HashSet::new(), HashSet::new());
                    for _ in 0..64 {
                        let Ok(Located::At(border)) = ask(silo, locate::<DeviceApi>(8)).await else {
                            panic!("the border stands in for the directory");
                        };
                        located.insert(border);
                        let held = ask(silo, claim::<DeviceApi>(8)).await.unwrap();
                        claimed.insert(held.unwrap_err().0);
                        tokio::time::advance(Duration::from_secs(6)).await;
                    }
                    let all = HashSet::from([FIRST, SECOND, THIRD]);
                    assert_eq!((located, claimed), (all.clone(), all));
                };
                silo.binding.drive(scenario).await;
            }

            #[tokio::test]
            async fn a_silo_alone_holds_what_it_claims_until_it_leaves() {
                let silo = start(|boot| $flavour::pin_all(boot, HostConfig::default(), Alone::new()));
                let scenario = async {
                    let lease = Duration::from_secs(1);
                    assert_eq!(ask(silo, Renew { lease }).await, Ok(Ok(Term::OPENING)));
                    assert_eq!(ask(silo, locate::<DeviceApi>(7)).await, Ok(Located::Nowhere));
                    assert_eq!(ask(silo, claim::<DeviceApi>(7)).await.unwrap(), Ok(()));
                    assert_eq!(ask(silo, Leave).await, Ok(()));
                    assert_eq!(ask(silo, Renew { lease }).await, Err(NoReply));
                    assert!(ask(silo, claim::<DeviceApi>(7)).await.is_err());
                };
                silo.binding.drive(scenario).await;
            }
        }
    };
}

scenarios!(on_one_thread, local, TokioLocal, request_local);
scenarios!(
    on_any_thread,
    shared,
    Tokio,
    request,
    teatro_silo::tasks!(Node {
        pinned Beyond<Domain>,
        pinned Alone<Vec<u8>, Peer>,
        pinned RouteTable<Peer>,
        pinned Mute,
    });
);

//! One silo with two borders: what one knows about a peer, decides about it
//! and exports to it stays its own.

use alloc::sync::Arc;
use core::convert::Infallible;
use core::fmt::Debug;
use core::future::Future;
use core::future::ready;
use core::marker::PhantomData;
use core::time::Duration;

use derive_where::derive_where;
use teatro::Clock;
use teatro::Dispatch;
use teatro::Grain;
use teatro::GrainId;
use teatro::Pinned;
use teatro::Query;
use teatro::system::SpawnApi;
use teatro_postcard::Postcard;
use teatro_router::authenticate::Attributes;
use teatro_router::authenticate::Authenticate;
use teatro_router::authenticate::AuthenticateApi;
use teatro_router::authenticate::Credentials;
use teatro_router::authenticate::Identity;
use teatro_router::authenticate::Refused;
use teatro_router::authenticate::Subject;
use teatro_router::authorize::AttributeTable;
use teatro_router::authorize::AttributesApi;
use teatro_router::authorize::AuthorizeApi;
use teatro_router::authorize::Grant;
use teatro_router::authorize::GrantsFromSubject;
use teatro_router::authorize::KeyRule;
use teatro_router::authorize::PermitExported;
use teatro_router::authorize::ReplaceAttributes;
use teatro_router::authorize::Rule;
use teatro_router::authorize::RulePolicy;
use teatro_router::authorize::RulePolicyConfig;
use teatro_router::border::Exports;
use teatro_router::border::Reauthenticate;
use teatro_router::border::RouterConfig;
use teatro_router::border::SessionsApi;
use teatro_router::border::pin_sessions;
use teatro_router::border::reauthenticate;
use teatro_router::front::Answer;
use teatro_router::front::Inbound;
use teatro_router::front::OutsideFrame;
use teatro_router::front::Reach;
use teatro_router::front::Refusal;
use teatro_router::front::SessionKey;
use teatro_router::front::shard_of;
use teatro_router_certificate::CertificateAuthenticator;
use teatro_router_fixtures::peers::SEVEN;
use teatro_router_fixtures::peers::certificate;
use teatro_router_fixtures::peers::verified;
use teatro_router_jsonwebtoken::TokenAuthenticator;
use teatro_silo::Boot;
use teatro_silo::Capacity;
use teatro_silo::Channels as _;
use teatro_silo::DrainConfig;
use teatro_silo::Host;
use teatro_silo::HostConfig;
use teatro_silo::Running;
use teatro_silo::SendTask;
use teatro_silo::SharedRoute;
use teatro_silo::Silo;
use teatro_silo::SiloConfig;
use teatro_silo::SiloHandle;
use teatro_silo::Standalone;
use teatro_silo::shared;
use teatro_tokio::TokioChannels;
use tokio::sync::mpsc;

use crate::plugs::alice;
use crate::plugs::device_grants;
use crate::plugs::subject;
use crate::silo::Add;
use crate::silo::CounterApi;
use crate::silo::Counters;
use crate::silo::EPOCH;
use crate::silo::Get;
use crate::silo::Timed;
use crate::silo::call;
use crate::silo::encoded;
use crate::silo::recv;
use crate::silo::replied;

/// A border of [`Two`]. Never built, and neither `Send`, `Clone` nor `Debug`,
/// as nothing may ask that of it.
struct A(PhantomData<*const ()>);

/// The other one.
struct B(PhantomData<*const ()>);

/// A silo with two borders.
struct Two {
    binding: Timed,
    config: SiloConfig,
    spawner: Host<SpawnApi<SendTask>, Self>,
    counters: Host<CounterApi, Self>,
    authenticate_a: Host<AuthenticateApi<A>, Self>,
    authenticate_b: Host<AuthenticateApi<B>, Self>,
    authorize_a: Host<AuthorizeApi<A>, Self>,
    authorize_b: Host<AuthorizeApi<B>, Self>,
    attributes_a: Host<AttributesApi<A>, Self>,
    attributes_b: Host<AttributesApi<B>, Self>,
    sessions_a: Host<SessionsApi<TokioChannels, A>, Self>,
    sessions_b: Host<SessionsApi<TokioChannels, B>, Self>,
    router: RouterConfig,
}

impl Silo for Two {
    type Binding = Timed;
    type Flavor = teatro_silo::binding::Shared;
    type Cluster = Standalone;

    fn binding(&self) -> &Timed {
        &self.binding
    }

    fn config(&self) -> &SiloConfig {
        &self.config
    }
}

impl Clock for Two {
    type Instant = Duration;

    fn now(&self) -> Duration {
        EPOCH
    }
}

teatro_silo::routes!(Two {
    SpawnApi<SendTask> => spawner,
    CounterApi => counters,
    AuthenticateApi<A> => authenticate_a,
    AuthenticateApi<B> => authenticate_b,
    AuthorizeApi<A> => authorize_a,
    AuthorizeApi<B> => authorize_b,
    AttributesApi<A> => attributes_a,
    AttributesApi<B> => attributes_b,
    SessionsApi<TokioChannels, A> => sessions_a,
    SessionsApi<TokioChannels, B> => sessions_b,
});
teatro_silo::tasks!(Two {
    pinned Counters,
    pinned AttributeTable<A>,
    pinned AttributeTable<B>,
});

/// An authentication plug that takes whoever asks for this subject.
#[derive(Dispatch)]
#[derive_where(Clone)]
struct Says<K>(Subject, PhantomData<fn() -> K>);

impl<K: 'static> Grain for Says<K> {
    type Interface = AuthenticateApi<K>;
    type Error = Infallible;
}

impl<K: 'static> Pinned for Says<K> {}

impl<K: 'static, C> Query<Authenticate, C> for Says<K> {
    fn query(
        &self,
        _: Authenticate,
        _: &mut C,
    ) -> impl Future<Output = Result<Result<Subject, Refused>, Infallible>> {
        ready(Ok(Ok(self.0.clone())))
    }
}

type Plugs<K> = (Host<AuthenticateApi<K>, Two>, Host<AuthorizeApi<K>, Two>);

/// The plugs of border `K` that take every peer for `subject` and go by its
/// own grants.
fn says<K: 'static>(boot: &mut Boot<Two>, subject: Subject) -> Plugs<K> {
    let config = HostConfig::default;
    (
        teatro_router_fixtures::pin_plug!(boot, config(), Says(subject, PhantomData)),
        teatro_router_fixtures::pin_plug!(boot, config(), GrantsFromSubject::new()),
    )
}

/// The plugs of border `K` for certificates, with `rules`.
fn certificates<K: 'static>(boot: &mut Boot<Two>, rules: Vec<Rule>) -> Plugs<K>
where
    Two: SharedRoute<AttributesApi<K>>,
{
    let config = HostConfig::default;
    let policy = RulePolicyConfig::builder().rules(rules).build();
    (
        teatro_router_fixtures::pin_plug!(boot, config(), CertificateAuthenticator::default()),
        teatro_router_fixtures::pin_plug!(boot, config(), RulePolicy::new(policy)),
    )
}

/// Every device reads and adds to its own counter.
fn own() -> Vec<Rule> {
    let own = || KeyRule::EqualsAttribute(b"device".to_vec());
    vec![Rule {
        attributes: Attributes::default(),
        grants: vec![
            Grant::call::<CounterApi, Add>(own()),
            Grant::call::<CounterApi, Get>(own()),
        ],
    }]
}

/// The table listing [`SEVEN`] as device `device`.
fn lists<K>(device: u32) -> AttributeTable<K> {
    AttributeTable::new().attribute(SEVEN, "device", encoded(&device))
}

fn exports() -> Exports<Two> {
    Exports::new()
        .call::<CounterApi, Add, _>(Postcard)
        .call::<CounterApi, Get, _>(Postcard)
}

struct Started {
    silo: SiloHandle<Two>,
    running: Running<Two>,
    _seen: mpsc::UnboundedReceiver<(u32, &'static str)>,
    _gate: mpsc::UnboundedSender<u32>,
}

/// What a border of [`Two`] is started with.
struct Border<K: 'static, P: FnOnce(&mut Boot<Two>) -> Plugs<K>> {
    plugs: P,
    table: AttributeTable<K>,
    exports: Exports<Two>,
}

fn start<PA, PB>(a: Border<A, PA>, b: Border<B, PB>) -> Started
where
    PA: FnOnce(&mut Boot<Two>) -> Plugs<A>,
    PB: FnOnce(&mut Boot<Two>) -> Plugs<B>,
{
    let config = HostConfig::default;
    let router = RouterConfig::default();
    let (seen, seen_rx) = mpsc::unbounded_channel();
    let (gate, gate_rx) = mpsc::unbounded_channel();
    let mut boot = Boot::new();
    let (authenticate_a, authorize_a) = (a.plugs)(&mut boot);
    let (authenticate_b, authorize_b) = (b.plugs)(&mut boot);
    let silo = Two {
        binding: Timed::running(),
        config: SiloConfig::default(),
        spawner: shared::spawner(&mut boot, config()),
        counters: shared::pin_all(&mut boot, config(), Counters::new(seen, gate_rx)),
        authenticate_a,
        authenticate_b,
        authorize_a,
        authorize_b,
        attributes_a: shared::pin_all(&mut boot, config(), a.table),
        attributes_b: shared::pin_all(&mut boot, config(), b.table),
        sessions_a: pin_sessions::<A, _>(&mut boot, config(), router, &Arc::new(a.exports)),
        sessions_b: pin_sessions::<B, _>(&mut boot, config(), router, &Arc::new(b.exports)),
        router,
    };
    let running = boot.start(silo).unwrap();
    Started {
        silo: running.handle(),
        running,
        _seen: seen_rx,
        _gate: gate,
    }
}

fn saying(a: Subject, b: Subject) -> Started {
    start(
        Border {
            plugs: |boot: &mut _| says(boot, a),
            table: AttributeTable::new(),
            exports: exports(),
        },
        Border {
            plugs: |boot: &mut _| says(boot, b),
            table: AttributeTable::new(),
            exports: exports(),
        },
    )
}

/// Both borders know peers by their certificate and let devices reach their
/// own counter, each by its own table.
fn knowing(a: AttributeTable<A>, b: AttributeTable<B>) -> Started {
    start(
        Border {
            plugs: |boot: &mut _| certificates(boot, own()),
            table: a,
            exports: exports(),
        },
        Border {
            plugs: |boot: &mut _| certificates(boot, own()),
            table: b,
            exports: exports(),
        },
    )
}

/// Which of the two borders a frame comes to.
#[derive(Debug, Clone, Copy)]
enum At {
    A,
    B,
}

/// Both orders in which the borders can open their sessions.
const ORDERS: [[At; 2]; 2] = [[At::A, At::B], [At::B, At::A]];

/// Hand `frame` to the session `"s"` of border `K`, and wait for its answer.
async fn submit_to<K: 'static>(
    border: &Started,
    credentials: Option<Credentials>,
    frame: OutsideFrame,
) -> Option<Answer>
where
    Two: Reach<SessionsApi<TokioChannels, K>, Inbound<TokioChannels>>,
{
    let session = SessionKey(b"s".to_vec());
    let shard = shard_of(&session, border.silo.router.session_shards);
    let (answer, answered) = TokioChannels::channel(Capacity::ONE);
    let inbound = Inbound::<TokioChannels> {
        session,
        credentials,
        frame,
        interactive: false,
        answer,
    };
    let to = GrainId::<SessionsApi<TokioChannels, K>>::new(shard);
    let told = Two::tell(&border.silo, to, inbound).await;
    assert!(told.is_ok(), "the shard took no frame");
    recv(answered).await
}

async fn submit(
    border: &Started,
    at: At,
    credentials: &Credentials,
    frame: OutsideFrame,
) -> Option<Answer> {
    let credentials = Some(credentials.clone());
    match at {
        At::A => submit_to::<A>(border, credentials, frame).await,
        At::B => submit_to::<B>(border, credentials, frame).await,
    }
}

fn add(key: u32) -> OutsideFrame {
    call(key, &Add { n: 1 })
}

fn get(key: u32) -> OutsideFrame {
    call(key, &Get)
}

const DENIED: Answer = Answer::Refused(Refusal::Denied);

fn token() -> Credentials {
    Credentials::bearer(b"token".to_vec())
}

fn seven() -> Credentials {
    verified(certificate(SEVEN))
}

/// Ask for `key` at each border in `order`, and check that only the border
/// whose peer is its device is served.
async fn each_reaches_its_own(border: &Started, order: [At; 2], credentials: &Credentials) {
    for at in order {
        let (own, other) = match at {
            At::A => (7, 8),
            At::B => (8, 7),
        };
        assert_eq!(
            submit(border, at, credentials, get(own)).await,
            Some(replied(&0_u32)),
            "{at:?}, {order:?}"
        );
        assert_eq!(
            submit(border, at, credentials, get(other)).await,
            Some(DENIED),
            "{at:?}, {order:?}"
        );
    }
}

#[tokio::test(start_paused = true)]
async fn each_border_goes_by_the_subject_of_its_own_plug() {
    let eight = || subject("bob", 8, device_grants_for_get(), None);
    for order in ORDERS {
        let border = saying(alice_reading(), eight());
        each_reaches_its_own(&border, order, &token()).await;
    }
}

/// Alice, who may read her own counter.
fn alice_reading() -> Subject {
    subject("alice", 7, device_grants_for_get(), None)
}

fn device_grants_for_get() -> Vec<Grant> {
    let own = KeyRule::EqualsAttribute(b"device".to_vec());
    vec![Grant::call::<CounterApi, Get>(own)]
}

#[tokio::test(start_paused = true)]
async fn each_border_keeps_its_own_decisions_about_one_identity() {
    let may_add = || alice();
    let may_read = || subject("alice", 7, device_grants_for_get(), None);
    assert!(device_grants().len() > device_grants_for_get().len());
    for order in ORDERS {
        let border = saying(may_add(), may_read());
        for at in order {
            let added = submit(&border, at, &token(), add(7)).await;
            match at {
                At::A => assert!(matches!(added, Some(Answer::Replied(_))), "{order:?}"),
                At::B => assert_eq!(added, Some(DENIED), "{order:?}"),
            }
        }
    }
}

#[tokio::test(start_paused = true)]
async fn each_border_takes_the_attributes_of_its_own_table() {
    for order in ORDERS {
        let border = knowing(lists(7), lists(8));
        each_reaches_its_own(&border, order, &seven()).await;
    }
}

#[tokio::test(start_paused = true)]
async fn a_revocation_in_one_table_does_not_refuse_the_peer_at_the_other_border() {
    for order in ORDERS {
        let border = knowing(lists::<A>(7).revoke(SEVEN), lists(7));
        for at in order {
            let answer = submit(&border, at, &seven(), get(7)).await;
            let want = match at {
                At::A => Some(Answer::Refused(Refusal::Unauthenticated)),
                At::B => Some(replied(&0_u32)),
            };
            assert_eq!(answer, want, "{at:?}, {order:?}");
        }
    }
}

/// Have the table of border `K` be `table`.
async fn replace<K: 'static>(border: &Started, table: AttributeTable<K>)
where
    Two: Reach<AttributesApi<K>, ReplaceAttributes<K>>,
{
    let to = GrainId::<AttributesApi<K>>::new(());
    let replaced = Two::ask(&border.silo, to, ReplaceAttributes { table }).await;
    assert_eq!(replaced, Ok(()));
}

fn seven_identity() -> Identity {
    Identity(SEVEN.as_bytes().to_vec())
}

#[tokio::test(start_paused = true)]
async fn reauthenticating_one_border_leaves_the_sessions_of_the_other() {
    let border = knowing(lists(7), lists(7));
    let seven = seven();
    for at in [At::A, At::B] {
        let answer = submit(&border, at, &seven, get(7)).await;
        assert_eq!(answer, Some(replied(&0_u32)), "{at:?}");
    }
    // Both tables change, but only border A is told: B, which would now deny,
    // goes on by what it was told when its session opened.
    replace(&border, lists::<A>(7).revoke(SEVEN)).await;
    replace(&border, lists::<B>(8)).await;
    let who = Reauthenticate::Peer(seven_identity());
    let told = reauthenticate::<A, _>(&border.silo, &border.silo.router, who.clone()).await;
    assert_eq!(told, Ok(()));
    assert_eq!(
        submit(&border, At::A, &seven, get(7)).await,
        Some(Answer::Refused(Refusal::Unauthenticated))
    );
    assert_eq!(
        submit(&border, At::B, &seven, get(7)).await,
        Some(replied(&0_u32))
    );
    // Once told, B goes by its own table, which revokes nobody.
    let told = reauthenticate::<B, _>(&border.silo, &border.silo.router, who).await;
    assert_eq!(told, Ok(()));
    assert_eq!(submit(&border, At::B, &seven, get(7)).await, Some(DENIED));
    assert_eq!(
        submit(&border, At::B, &seven, get(8)).await,
        Some(replied(&0_u32))
    );
}

#[tokio::test(start_paused = true)]
async fn a_message_one_border_does_not_export_is_refused_there() {
    let border = start(
        Border {
            plugs: |boot: &mut _| says(boot, alice()),
            table: AttributeTable::new(),
            exports: exports(),
        },
        Border {
            plugs: |boot: &mut _| says(boot, alice()),
            table: AttributeTable::new(),
            exports: Exports::new().call::<CounterApi, Get, _>(Postcard),
        },
    );
    assert_eq!(
        submit(&border, At::A, &token(), add(7)).await,
        Some(replied(&1_u32))
    );
    assert_eq!(submit(&border, At::B, &token(), add(7)).await, Some(DENIED));
    assert_eq!(
        submit(&border, At::B, &token(), get(7)).await,
        Some(replied(&1_u32))
    );
    let drained = border.running.drain(DrainConfig::default()).await;
    assert!(!drained.cut_short, "{drained:?}");
}

/// The supplied plugs ask nothing of the marker.
#[test]
fn the_supplied_plugs_ask_nothing_of_their_border() {
    fn unit<T: Debug + Clone + Copy + Default + PartialEq + Eq + Send + Sync + 'static>() {}
    fn held<T: Debug + Clone + PartialEq + Eq + Send + Sync + 'static>() {}
    fn plug<T: Debug + Send + Sync + 'static>() {}
    unit::<GrantsFromSubject<A>>();
    held::<CertificateAuthenticator<A>>();
    held::<PermitExported<A>>();
    held::<RulePolicy<A>>();
    held::<AttributeTable<A>>();
    held::<ReplaceAttributes<A>>();
    plug::<TokenAuthenticator<A>>();
}

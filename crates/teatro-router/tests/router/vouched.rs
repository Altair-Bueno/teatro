//! Peers that a system in front of the border vouches for: fake bindings and
//! plugs that stand for a bus, STS and a broker, each with a scheme of its own.

use alloc::sync::Arc;
use core::convert::Infallible;
use core::future::Future;
use core::future::ready;

use teatro::Dispatch;
use teatro::Grain;
use teatro::GrainId;
use teatro::GrainInterface as _;
use teatro::Message as _;
use teatro::Pinned;
use teatro::Query;
use teatro::runtime::Fingerprint;
use teatro::system::Frame;
use teatro::system::Header;
use teatro::system::Kind;
use teatro::system::Publish;
use teatro::system::SpawnApi;
use teatro::system::StreamApi;
use teatro::system::Topic;
use teatro_postcard::Postcard;
use teatro_router::authenticate::Authenticate;
use teatro_router::authenticate::AuthenticateApi;
use teatro_router::authenticate::Credentials;
use teatro_router::authenticate::FrontName;
use teatro_router::authenticate::Refused;
use teatro_router::authenticate::Scheme;
use teatro_router::authenticate::Subject;
use teatro_router::authenticate::Vouched;
use teatro_router::authorize::Action;
use teatro_router::authorize::AuthorizeApi;
use teatro_router::authorize::Context;
use teatro_router::authorize::Decide;
use teatro_router::authorize::Decision;
use teatro_router::authorize::KeyRule;
use teatro_router::authorize::PermitExported;
use teatro_router::border::Exports;
use teatro_router::border::Reauthenticate;
use teatro_router::border::RouterConfig;
use teatro_router::border::SessionsApi;
use teatro_router::border::pin_sessions;
use teatro_router::border::reauthenticate;
use teatro_router::front::Answer;
use teatro_router::front::Inbound;
use teatro_router::front::OutsideFrame;
use teatro_router::front::Refusal;
use teatro_router::front::SessionKey;
use teatro_router::front::shard_of;
use teatro_silo::Boot;
use teatro_silo::Capacity;
use teatro_silo::Channels as _;
use teatro_silo::Client;
use teatro_silo::Host;
use teatro_silo::HostConfig;
use teatro_silo::SendTask;
use teatro_silo::Silo;
use teatro_silo::SiloConfig;
use teatro_silo::Standalone;
use teatro_silo::TopicConfig;
use teatro_silo::TopicHosts;
use teatro_silo::shared;
use teatro_tokio::MemoryStores;
use teatro_tokio::TokioChannels;
use tokio::sync::mpsc;

use crate::plugs::device_grants;
use crate::plugs::subject;
use crate::plugs::table;
use crate::silo::Add;
use crate::silo::CounterApi;
use crate::silo::Counters;
use crate::silo::Get;
use crate::silo::Plant;
use crate::silo::Reset;
use crate::silo::Started;
use crate::silo::Timed;
use crate::silo::call;
use crate::silo::encoded;
use crate::silo::frame;
use crate::silo::recv;
use crate::silo::replied;
use crate::silo::start;

/// The unique name a message bus gave a sender.
const BUS: Scheme = Scheme("test.bus.name");
/// A request its sender signed, which STS tells the signer of.
const STS: Scheme = Scheme("test.sts.signed-request");
/// The user part of a topic that a broker lets only that user write.
const BROKER: Scheme = Scheme("test.broker.user");

fn front(name: &str) -> Vouched {
    Vouched::Front(FrontName(name.as_bytes().to_vec()))
}

fn credentials(scheme: Scheme, presented: &str, vouched: Vouched) -> Credentials {
    Credentials {
        scheme,
        presented: presented.as_bytes().to_vec(),
        vouched,
        replay_protected: true,
    }
}

fn by_bus() -> Credentials {
    credentials(BUS, "alice", front("bus"))
}

fn by_sts() -> Credentials {
    credentials(STS, "signed:alice", Vouched::Nobody)
}

fn by_broker() -> Credentials {
    credentials(BROKER, "alice", front("broker"))
}

/// The authentication plug of a border behind a bus and a broker, which also
/// takes requests signed for STS. It believes the bus and the broker about
/// their own peers only, and checks a signed request itself.
#[derive(Dispatch)]
struct Fronted;

impl Grain for Fronted {
    type Interface = AuthenticateApi<Plant>;
    type Error = Infallible;
}

impl Pinned for Fronted {}

fn fronted(credentials: &Credentials) -> Result<Subject, Refused> {
    let presented = core::str::from_utf8(&credentials.presented).map_err(|_| Refused)?;
    let vouched_by = |name| credentials.vouched == front(name);
    let name = match credentials.scheme {
        BUS if vouched_by("bus") => presented,
        BROKER if vouched_by("broker") => presented,
        STS => presented.strip_prefix("signed:").ok_or(Refused)?,
        _ => return Err(Refused),
    };
    Ok(subject(name, 7, device_grants(), None))
}

impl<C: Send> Query<Authenticate, C> for Fronted {
    fn query(
        &self,
        msg: Authenticate,
        _: &mut C,
    ) -> impl Future<Output = Result<Result<Subject, Refused>, Infallible>> + Send {
        ready(Ok(fronted(&msg.credentials)))
    }
}

/// Permits everything, and tells the test what it was told of the session.
#[derive(Dispatch)]
struct Watching(mpsc::UnboundedSender<Context>);

impl Grain for Watching {
    type Interface = AuthorizeApi<Plant>;
    type Error = Infallible;
}

impl Pinned for Watching {}

impl<C: Send> Query<Decide, C> for Watching {
    fn query(
        &self,
        msg: Decide,
        _: &mut C,
    ) -> impl Future<Output = Result<Decision, Infallible>> + Send {
        let _test_gone = self.0.send(msg.context);
        ready(Ok(Decision::Permit(KeyRule::Any)))
    }
}

fn watched() -> (Started, mpsc::UnboundedReceiver<Context>) {
    let (told, contexts) = mpsc::unbounded_channel();
    let border = start(RouterConfig::default(), |boot| {
        (
            teatro_router_fixtures::pin_plug!(boot, HostConfig::default(), Fronted),
            teatro_router_fixtures::pin_plug!(boot, HostConfig::default(), Watching(told)),
        )
    });
    (border, contexts)
}

async fn get(border: &Started, session: &str, credentials: Option<Credentials>) -> Option<Answer> {
    recv(border.post_as(session, credentials, call(7, &Get)).await).await
}

#[tokio::test(start_paused = true)]
async fn an_identity_is_taken_only_from_whoever_the_plug_trusts_with_it() {
    let (mut border, _contexts) = watched();
    let refused = [
        (
            "bus by the broker",
            credentials(BUS, "alice", front("broker")),
        ),
        ("bus by nobody", credentials(BUS, "alice", Vouched::Nobody)),
        (
            "bus by the transport",
            credentials(BUS, "alice", Vouched::Transport),
        ),
        (
            "broker by the bus",
            credentials(BROKER, "alice", front("bus")),
        ),
        (
            "broker by nobody",
            credentials(BROKER, "alice", Vouched::Nobody),
        ),
        (
            "broker by the transport",
            credentials(BROKER, "alice", Vouched::Transport),
        ),
        (
            "unknown by a trusted front",
            credentials(Scheme("test.other"), "alice", front("broker")),
        ),
        (
            "unknown by the transport",
            credentials(Scheme("test.other"), "alice", Vouched::Transport),
        ),
        ("unsigned", credentials(STS, "alice", Vouched::Nobody)),
    ];
    for (session, credentials) in refused {
        assert_eq!(
            get(&border, session, Some(credentials)).await,
            Some(Answer::Refused(Refusal::Unauthenticated)),
            "{session}"
        );
    }
    assert_eq!(border.seen(), []);
    for (session, credentials) in [
        ("bus", by_bus()),
        ("sts", by_sts()),
        ("broker", by_broker()),
    ] {
        assert_eq!(
            get(&border, session, Some(credentials)).await,
            Some(replied(&0_u32)),
            "{session}"
        );
    }
}

fn told(contexts: &mut mpsc::UnboundedReceiver<Context>) -> (Scheme, Vouched, u64) {
    let context = contexts.try_recv().unwrap();
    (context.scheme, context.vouched, context.epoch)
}

#[tokio::test(start_paused = true)]
async fn the_context_follows_a_refresh_and_a_renewed_authentication() {
    let (border, mut contexts) = watched();
    assert_eq!(
        get(&border, "s", Some(by_broker())).await,
        Some(replied(&0_u32))
    );
    assert_eq!(told(&mut contexts), (BROKER, front("broker"), 0));

    let refreshed = border.post_refresh_as("s", by_sts()).await;
    assert_eq!(recv(refreshed).await, Some(Answer::Taken));
    assert_eq!(get(&border, "s", None).await, Some(replied(&0_u32)));
    assert_eq!(told(&mut contexts), (STS, Vouched::Nobody, 1));

    let everyone = Reauthenticate::Everyone;
    let done = reauthenticate::<Plant, _>(border.silo, &border.silo.router, everyone).await;
    assert_eq!(done, Ok(()));
    assert_eq!(
        get(&border, "s", Some(by_bus())).await,
        Some(replied(&0_u32))
    );
    assert_eq!(told(&mut contexts), (BUS, front("bus"), 2));
}

#[test]
fn nobody_vouches_for_a_bearer_token() {
    let token = Credentials::bearer(b"token".to_vec());
    assert_eq!(token.scheme, Scheme::BEARER);
    assert_eq!(token.vouched, Vouched::Nobody);
}

/// Permits what its table of names lists, and tells the test what it was
/// asked about.
#[derive(Dispatch)]
pub(crate) struct ByNames(pub mpsc::UnboundedSender<(&'static str, &'static str, Action)>);

impl<C: Send> Query<Decide, C> for ByNames {
    fn query(
        &self,
        msg: Decide,
        _: &mut C,
    ) -> impl Future<Output = Result<Decision, Infallible>> + Send {
        let resource = msg.resource;
        let asked = (resource.interface_name, resource.message_name, msg.action);
        let _test_gone = self.0.send(asked);
        let listed = [
            (CounterApi::NAME, Add::NAME, Action::Call),
            ("test.notes", "_teatro.topic.publish", Action::Send),
        ];
        let decision = if listed.contains(&asked) {
            Decision::Permit(KeyRule::Any)
        } else {
            Decision::Deny
        };
        ready(Ok(decision))
    }
}

impl Grain for ByNames {
    type Interface = AuthorizeApi<Plant>;
    type Error = Infallible;
}

impl Pinned for ByNames {}

/// What the devices note, one stream each.
#[derive(Debug, Clone, Copy)]
struct Notes;

impl Topic for Notes {
    const NAMESPACE: &'static str = "test.notes";
    type Key = u32;
    type Item = u32;
}

/// A border silo that exports a topic beside its counters.
struct Noting {
    binding: Timed,
    config: SiloConfig,
    spawner: Host<SpawnApi<SendTask>, Self>,
    counters: Host<CounterApi, Self>,
    notes: TopicHosts<Notes, Self>,
    authenticate: Host<AuthenticateApi<Plant>, Self>,
    authorize: Host<AuthorizeApi<Plant>, Self>,
    sessions: Host<SessionsApi<TokioChannels, Plant>, Self>,
}

impl Silo for Noting {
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

teatro_silo::routes!(Noting {
    SpawnApi<SendTask> => spawner,
    CounterApi => counters,
    topic Notes => notes,
    AuthenticateApi<Plant> => authenticate,
    AuthorizeApi<Plant> => authorize,
    SessionsApi<TokioChannels, Plant> => sessions,
});
teatro_silo::tasks!(Noting {
    pinned Counters,
    pinned Fronted,
    pinned ByNames,
});

#[tokio::test(start_paused = true)]
async fn a_policy_reads_the_names_of_a_call_a_send_and_a_published_topic() {
    let (asked, mut names) = mpsc::unbounded_channel();
    let (seen, _seen) = mpsc::unbounded_channel();
    let (_gate, gate) = mpsc::unbounded_channel();
    let config = HostConfig::default;
    let router = RouterConfig::default();
    let exports = Exports::<Noting>::new()
        .call::<CounterApi, Add, _>(Postcard)
        .send::<CounterApi, Add, _>(Postcard)
        .publish::<Notes, _>(Postcard);
    let mut boot = Boot::new();
    let silo: &'static Noting = Box::leak(Box::new(Noting {
        binding: Timed::running(),
        config: SiloConfig::default(),
        spawner: shared::spawner(&mut boot, config()),
        counters: shared::pin_all(&mut boot, config(), Counters::new(seen, gate)),
        notes: shared::topic(&mut boot, TopicConfig::default(), MemoryStores).finish(),
        authenticate: shared::pin_all(&mut boot, config(), Fronted),
        authorize: shared::pin_all(&mut boot, config(), ByNames(asked)),
        sessions: pin_sessions::<Plant, _>(&mut boot, config(), router, &Arc::new(exports)),
    }));
    let _running = boot.start(silo).unwrap();
    let session = SessionKey(b"s".to_vec());
    let shard = shard_of(&session, router.session_shards);
    let publish = Publish::<Notes>(5);
    let published = Frame {
        header: Header {
            interface: Fingerprint::interface::<StreamApi<Notes>>(),
            version: StreamApi::<Notes>::VERSION,
            message: Fingerprint::message::<Publish<Notes>>(),
            kind: Kind::Send,
            ttl: None,
            waits: None,
            leave: None,
            hops: 0,
            trace: None,
        },
        key: encoded(&1_u32),
        payload: encoded(&publish),
        continuation: None,
        peer: None,
        id: None,
    };
    let cases = [
        (call(7, &Add { n: 1 }), replied(&1_u32)),
        (
            frame(7, Kind::Send, &Add { n: 1 }),
            Answer::Refused(Refusal::Denied),
        ),
        (published, Answer::Taken),
    ];
    for (frame, expected) in cases {
        let (answer, answered) = TokioChannels::channel(Capacity::ONE);
        let inbound = Inbound::<TokioChannels> {
            session: session.clone(),
            credentials: Some(by_bus()),
            frame,
            interactive: false,
            answer,
        };
        let to = GrainId::<SessionsApi<TokioChannels, Plant>>::new(shard);
        let posted = Client::new(silo).post(&to, inbound).await;
        assert!(posted.is_ok(), "the shard took no frame");
        assert_eq!(recv(answered).await, Some(expected));
    }
    let asked: Vec<_> = core::iter::from_fn(|| names.try_recv().ok()).collect();
    let add = (CounterApi::NAME, Add::NAME);
    assert_eq!(
        asked,
        [
            (add.0, add.1, Action::Call),
            (add.0, add.1, Action::Send),
            ("test.notes", "_teatro.topic.publish", Action::Send),
        ]
    );
}

/// A border whose peers a system in front already decided about.
fn exported_to(permit: PermitExported<Plant>) -> Started {
    start(RouterConfig::default(), |boot| {
        (
            teatro_router_fixtures::pin_plug!(boot, HostConfig::default(), table()),
            teatro_router_fixtures::pin_plug!(boot, HostConfig::default(), permit),
        )
    })
}

/// Submit, as whom `token` names, each frame, and check its answer.
async fn answers(border: &Started, token: &str, expected: &[(OutsideFrame, Answer)]) {
    for (frame, expected) in expected {
        assert_eq!(
            border.submit(token, Some(token), frame.clone()).await,
            Some(expected.clone()),
            "{token}"
        );
    }
}

const DENIED: Answer = Answer::Refused(Refusal::Denied);

#[tokio::test(start_paused = true)]
async fn permit_exported_permits_the_exports_to_those_it_lists_and_no_other() {
    let mut border = exported_to(PermitExported::to(["alice"]));
    // Bob's token grants him reads only, which this plug does not go by.
    answers(
        &border,
        "bob",
        &[(call(8, &Add { n: 1 }), DENIED), (call(8, &Get), DENIED)],
    )
    .await;
    assert_eq!(border.seen(), []);
    // Any key, not only her own, calls and sends, but nothing unexported.
    answers(
        &border,
        "alice",
        &[
            (call(8, &Add { n: 1 }), replied(&1_u32)),
            (frame(8, Kind::Send, &Add { n: 1 }), Answer::Taken),
            (call(7, &Get), replied(&0_u32)),
            (call(7, &Reset), DENIED),
        ],
    )
    .await;
}

#[tokio::test(start_paused = true)]
async fn permit_exported_with_an_empty_list_permits_nobody() {
    let mut border = exported_to(PermitExported::to(Vec::<Vec<u8>>::new()));
    answers(&border, "alice", &[(call(7, &Get), DENIED)]).await;
    answers(&border, "bob", &[(call(8, &Get), DENIED)]).await;
    assert_eq!(border.seen(), []);
}

#[tokio::test(start_paused = true)]
async fn permit_exported_to_every_authenticated_peer_takes_no_unknown_one() {
    let mut border = exported_to(PermitExported::to_every_authenticated_peer());
    let get = [(call(7, &Get), Answer::Refused(Refusal::Unauthenticated))];
    answers(&border, "mallory", &get).await;
    assert_eq!(border.seen(), []);
    answers(
        &border,
        "bob",
        &[
            (call(7, &Add { n: 1 }), replied(&1_u32)),
            (call(7, &Reset), DENIED),
        ],
    )
    .await;
}

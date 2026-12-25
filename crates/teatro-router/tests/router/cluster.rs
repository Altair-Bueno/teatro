//! A border silo in a domain of two: calls from outside reach a grain on
//! the other member as calls of the border silo, under a call id the
//! border's calls grain minted.

use alloc::sync::Arc;
use core::convert::Infallible;
use core::future::Future;
use core::future::poll_fn;
use core::future::ready;
use core::time::Duration;

use serde::Deserialize;
use serde::Serialize;
use teatro::Anywhere;
use teatro::CallError;
use teatro::Dispatch;
use teatro::Grain;
use teatro::GrainId;
use teatro::GrainInterface as _;
use teatro::Handle;
use teatro::NoReply;
use teatro::Pinned;
use teatro::Query;
use teatro::Refusal;
use teatro::Virtual;
use teatro::runtime::Encode;
use teatro::runtime::Fingerprint;
use teatro::system::Frame;
use teatro::system::Header;
use teatro::system::Kind;
use teatro::system::Locate;
use teatro::system::Located;
use teatro::system::Receive;
use teatro::system::SpawnApi;
use teatro::system::StoreApi;
use teatro_conformance::KitClaims;
use teatro_conformance::KitClaimsApi;
use teatro_conformance::KitDirectory;
use teatro_conformance::KitFrames;
use teatro_conformance::KitLink;
use teatro_conformance::KitPeer;
use teatro_conformance::KitReceipt;
use teatro_postcard::Postcard;
use teatro_router::authenticate::Attributes;
use teatro_router::authenticate::Authenticate;
use teatro_router::authenticate::AuthenticateApi;
use teatro_router::authenticate::Credentials;
use teatro_router::authenticate::Identity;
use teatro_router::authenticate::Refused;
use teatro_router::authenticate::Subject;
use teatro_router::authorize::AuthorizeApi;
use teatro_router::authorize::Grant;
use teatro_router::authorize::GrantsFromSubject;
use teatro_router::authorize::KeyRule;
use teatro_router::border::Exports;
use teatro_router::border::RouterConfig;
use teatro_router::border::SessionsApi;
use teatro_router::border::pin_sessions;
use teatro_router::front::Answer;
use teatro_router::front::Inbound;
use teatro_router::front::SessionKey;
use teatro_router::front::shard_of;
use teatro_silo::Boot;
use teatro_silo::Capacity;
use teatro_silo::Channels;
use teatro_silo::Client;
use teatro_silo::Cluster;
use teatro_silo::ClusterConfig;
use teatro_silo::Declined;
use teatro_silo::Host;
use teatro_silo::HostConfig;
use teatro_silo::Joining;
use teatro_silo::Network;
use teatro_silo::SendTask;
use teatro_silo::Silo;
use teatro_silo::SiloConfig;
use teatro_silo::shared;
use teatro_tokio::MemoryStore;
use teatro_tokio::Tokio;
use teatro_tokio::TokioChannels;
use tokio::sync::mpsc;

#[teatro::interface(
    name = "domain.tally",
    version = 1,
    key = u32,
    placement = Anywhere,
    derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize),
)]
trait TallyApi {
    fn bump(by: u32) -> u32;
}

#[derive(Debug, Default, Clone, Dispatch)]
struct Tally(u32);

impl Grain for Tally {
    type Interface = TallyApi;
    type Error = NoReply;
}

impl Virtual for Tally {}

impl<C> Handle<Bump, C> for Tally {
    fn handle(
        &mut self,
        Bump { by }: Bump,
        _: &mut C,
    ) -> impl Future<Output = Result<u32, NoReply>> {
        self.0 += by;
        ready(Ok(self.0))
    }
}

/// The one border of the silo.
struct Plant;

/// Accepts every bearer token as `outsider`, who may bump every tally.
#[derive(Debug, Dispatch)]
struct Anyone;

impl Grain for Anyone {
    type Interface = AuthenticateApi<Plant>;
    type Error = Infallible;
}

impl Pinned for Anyone {}

impl<C> Query<Authenticate, C> for Anyone {
    fn query(
        &self,
        _: Authenticate,
        _: &mut C,
    ) -> impl Future<Output = Result<Result<Subject, Refused>, Infallible>> {
        ready(Ok(Ok(Subject {
            identity: Identity(b"outsider".to_vec()),
            attributes: Attributes::default(),
            grants: Some(vec![Grant::call::<TallyApi, Bump>(KeyRule::Any)]),
            revision: 0,
            renew_after: None,
        })))
    }
}

/// The call id the peer outside gives its call.
const OUTSIDE_ID: u64 = 0xdead_beef;
const BORDER: KitPeer = 1;
const MEMBER: KitPeer = 2;

enum Domain {}

impl Cluster for Domain {
    type Codec = Postcard;
    type Buffer = Vec<u8>;
    type Peer = KitPeer;
}

struct Node {
    binding: Tokio,
    config: SiloConfig,
    spawner: Host<SpawnApi<SendTask>, Self>,
    tallies: Host<TallyApi, Self>,
    store: Host<StoreApi<Tally>, Self>,
    claims: Host<KitClaimsApi, Self>,
    authenticate: Host<AuthenticateApi<Plant>, Self>,
    authorize: Host<AuthorizeApi<Plant>, Self>,
    sessions: Host<SessionsApi<TokioChannels, Plant>, Self>,
    network: Option<Network<Self>>,
}

impl Silo for Node {
    type Binding = Tokio;
    type Flavor = teatro_silo::binding::Shared;
    type Cluster = Domain;

    fn binding(&self) -> &Tokio {
        &self.binding
    }

    fn config(&self) -> &SiloConfig {
        &self.config
    }

    fn network(&self) -> Option<&Network<Self>> {
        self.network.as_ref()
    }
}

teatro_silo::routes!(Node {
    SpawnApi<SendTask> => spawner,
    TallyApi => tallies,
    StoreApi<Tally> => store,
    KitClaimsApi => claims,
    AuthenticateApi<Plant> => authenticate,
    AuthorizeApi<Plant> => authorize,
    SessionsApi<TokioChannels, Plant> => sessions,
});
teatro_silo::tasks!(Node {
    virtual Tally,
    pinned KitClaims,
    pinned KitLink<Tokio>,
    pinned KitDirectory,
    pinned Anyone,
    pinned GrantsFromSubject<Plant>,
});

type Frames = KitFrames<Tokio>;
type Inbox = <TokioChannels as Channels>::Receiver<(Receive<Vec<u8>, KitPeer>, KitReceipt<Tokio>)>;

/// A node of the domain; the border hosts the router and reaches tallies
/// on the member, which hosts them.
fn node(
    me: KitPeer,
    shared_with: Option<&Node>,
    peers: Vec<(KitPeer, Frames)>,
) -> (Node, Boot<Node>) {
    let mut boot = Boot::new();
    let config = HostConfig::default;
    let border = me == BORDER;
    let store = shared_with
        .and_then(|other| other.store.share())
        .unwrap_or_else(|| shared::pin_all(&mut boot, config(), MemoryStore::<Tally>::default()));
    let claims = shared_with
        .and_then(|other| other.claims.share())
        .unwrap_or_else(|| shared::pin_all(&mut boot, config(), KitClaims::default()));
    let links = shared::pin_all(&mut boot, config(), KitLink::<Tokio>::new(me, peers));
    let directory = shared::pin_all(&mut boot, config(), KitDirectory::new(me));
    let tallies = if border {
        shared::host_remote::<TallyApi, _>(&mut boot, config())
    } else {
        shared::host_virtual::<Tally, _>(&mut boot, config())
    };
    let router = RouterConfig::default();
    let exports = Arc::new(Exports::new().call::<TallyApi, Bump, _>(Postcard));
    let (authenticate, authorize, sessions) = if border {
        (
            shared::pin_all(&mut boot, config(), Anyone),
            shared::pin_all(&mut boot, config(), GrantsFromSubject::new()),
            pin_sessions::<Plant, _>(&mut boot, config(), router, &exports),
        )
    } else {
        (Host::nothing(), Host::nothing(), Host::nothing())
    };
    let joining = Joining {
        me,
        codec: Postcard,
        seed: teatro_tokio::seed().unwrap(),
        config: ClusterConfig::default(),
        links,
        directory,
    };
    let network = shared::network(&mut boot, joining);
    let silo = Node {
        binding: Tokio::new(tokio::runtime::Handle::current()),
        config: SiloConfig::builder()
            .response_timeout(Duration::from_secs(2))
            .build(),
        spawner: shared::spawner(&mut boot, config()),
        tallies,
        store,
        claims,
        authenticate,
        authorize,
        sessions,
        network: Some(network),
    };
    (silo, boot)
}

/// What reached a silo from a link: the sender, the frame's kind and the
/// peer it named.
type Tapped = (KitPeer, Kind, Option<KitPeer>);

/// Deliver every frame arriving on `frames` to `silo`, telling `tap` of
/// each.
fn read(silo: Client<Node>, mut frames: Inbox, tap: mpsc::UnboundedSender<Tapped>) {
    tokio::spawn(async move {
        while let Some((Receive { from, frame }, receipt)) =
            poll_fn(|cx| TokioChannels::poll_recv(&mut frames, cx)).await
        {
            let _test_gone = tap.send((from, frame.header.kind, frame.peer));
            let silo = silo.clone();
            tokio::spawn(async move {
                let taken = silo.receive(from, frame).await;
                let _sender_gone = TokioChannels::try_send(&receipt, taken.map(|()| None));
            });
        }
    });
}

/// Whether the directory learnt of the member hosting tallies in time.
async fn advertised(client: &Client<Node>) -> bool {
    let mut buf = [0; 8];
    let written = Encode::<u32>::encode(&Postcard, &0, &mut buf).unwrap();
    let key = buf[..written].to_vec();
    for _ in 0..200 {
        let locate = Locate::new(Fingerprint::interface::<TallyApi>(), 1, key.clone());
        let found = match client
            .request(&GrainId::<KitClaimsApi>::new(BORDER), locate)
            .await
        {
            Ok(awaiting) => awaiting.reply().await,
            Err(_) => Err(CallError::Refused(Refusal::Other)),
        };
        if matches!(found, Ok(Located::At(_))) {
            return true;
        }
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
    false
}

/// What a peer outside gets for its call to bump tally 7 through `border`.
async fn bumped_from_outside(border: &Client<Node>) -> Option<Answer> {
    let frame = Frame {
        header: Header {
            interface: Fingerprint::interface::<TallyApi>(),
            version: TallyApi::VERSION,
            message: Fingerprint::message::<Bump>(),
            kind: Kind::Call(OUTSIDE_ID),
            ttl: None,
            waits: None,
            leave: None,
            hops: 0,
            trace: None,
        },
        key: postcard::to_allocvec(&7_u32).unwrap(),
        payload: postcard::to_allocvec(&Bump { by: 2 }).unwrap(),
        continuation: None,
        peer: Some(b"a third silo".to_vec()),
        id: None,
    };
    let session = SessionKey(b"outsider".to_vec());
    let shard = shard_of(&session, RouterConfig::default().session_shards);
    let (answer, mut answered) = TokioChannels::channel(Capacity::ONE);
    let inbound = Inbound::<TokioChannels> {
        session,
        credentials: Some(Credentials::bearer(b"token".to_vec())),
        frame,
        interactive: false,
        answer,
    };
    let posted = border
        .post(
            &GrainId::<SessionsApi<TokioChannels, Plant>>::new(shard),
            inbound,
        )
        .await;
    assert!(posted.is_ok());
    TokioChannels::recv(&mut answered).await
}

/// How the member meets a call in
/// [`calls_other_members_refuse_are_told_apart_from_no_reply`].
#[derive(Debug, Clone, Copy)]
enum Meets {
    /// Its grain has no room for it.
    Refuses,
    /// It never tells whether it took it.
    Loses,
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn calls_other_members_refuse_are_told_apart_from_no_reply() {
    for (meets, expected) in [
        (Meets::Refuses, Answer::Undelivered),
        (Meets::Loses, Answer::NoReply),
    ] {
        let (to_border, border_frames) = TokioChannels::channel(Capacity::Unbounded);
        let (to_member, mut member_frames): (_, Inbox) =
            TokioChannels::channel(Capacity::Unbounded);
        let peers = || vec![(BORDER, to_border.clone()), (MEMBER, to_member.clone())];
        let (border, border_boot) = node(BORDER, None, peers());
        let (member, member_boot) = node(MEMBER, Some(&border), peers());
        let border_running = border_boot.start(border).unwrap();
        let _member_running = member_boot.start(member).unwrap();
        let (tap, _ignored) = mpsc::unbounded_channel();
        read(border_running.client(), border_frames, tap);
        tokio::spawn(async move {
            while let Some((_, receipt)) = TokioChannels::recv(&mut member_frames).await {
                if matches!(meets, Meets::Refuses) {
                    let _sender_gone = TokioChannels::try_send(&receipt, Err(Declined::Busy));
                }
            }
        });
        assert!(
            advertised(&border_running.client()).await,
            "the member never advertised tallies"
        );
        assert_eq!(
            bumped_from_outside(&border_running.client()).await,
            Some(expected),
            "{meets:?}"
        );
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn calls_from_outside_reach_other_members_as_calls_of_the_border() {
    let (to_border, border_frames) = TokioChannels::channel(Capacity::Unbounded);
    let (to_member, member_frames) = TokioChannels::channel(Capacity::Unbounded);
    let peers = || vec![(BORDER, to_border.clone()), (MEMBER, to_member.clone())];
    let (border, border_boot) = node(BORDER, None, peers());
    let (member, member_boot) = node(MEMBER, Some(&border), peers());
    let border_running = border_boot.start(border).unwrap();
    let member_running = member_boot.start(member).unwrap();
    let (tap, _ignored) = mpsc::unbounded_channel();
    read(border_running.client(), border_frames, tap);
    let (tap, mut tapped) = mpsc::unbounded_channel();
    read(member_running.client(), member_frames, tap);
    assert!(
        advertised(&border_running.client()).await,
        "the member never advertised tallies"
    );

    assert_eq!(
        bumped_from_outside(&border_running.client()).await,
        Some(Answer::Replied(postcard::to_allocvec(&2_u32).unwrap()))
    );
    let mut calls = Vec::new();
    while let Ok(seen) = tapped.try_recv() {
        if matches!(seen.1, Kind::Call(_)) {
            calls.push(seen);
        }
    }
    assert_eq!(calls.len(), 1, "the member saw {calls:?}");
    let (from, kind, peer) = calls[0];
    assert_eq!(
        (from, peer),
        (BORDER, None),
        "the call did not come from the border alone"
    );
    assert_ne!(
        kind,
        Kind::Call(OUTSIDE_ID),
        "the outside call id crossed the border"
    );
}

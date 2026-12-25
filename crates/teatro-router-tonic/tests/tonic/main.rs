//! The gRPC border binding, over real connections: silos outside the domain
//! reach counters inside it with the links silos use among themselves.

#![expect(clippy::unwrap_used, reason = "test fixtures fail loudly")]

extern crate alloc;

use alloc::rc::Rc;
use alloc::sync::Arc;
use core::pin::pin;
use core::time::Duration;

use bytes::Bytes;
use teatro::CallError;
use teatro::Message as _;
use teatro::system::Continuation;
use teatro::system::Frame;
use teatro::system::Kind;
use teatro::system::Loss;
use teatro::system::Wanted;
use teatro_fixtures::eventually;
use teatro_router::authenticate::AuthenticateApi;
use teatro_router::border::RouterConfig;
use teatro_router::front::Answer;
use teatro_router::front::Refusal;
use teatro_router_certificate::CertificateAuthenticator;
use teatro_router_fixtures::far::Authority;
use teatro_router_fixtures::far::DEADLINE;
use teatro_router_fixtures::far::Outsider;
use teatro_router_fixtures::far::authority;
use teatro_router_fixtures::far::certified;
use teatro_router_fixtures::far::settings;
use teatro_router_fixtures::peers;
use teatro_router_fixtures::peers::EIGHT;
use teatro_router_fixtures::peers::SEVEN;
use teatro_router_fixtures::peers::STRANGER;
use teatro_router_fixtures::peers::certificate;
use teatro_router_fixtures::peers::change;
use teatro_router_fixtures::peers::known;
use teatro_router_fixtures::peers::verified;
use teatro_router_fixtures::plugs::Challenging;
use teatro_router_fixtures::silo::Add;
use teatro_router_fixtures::silo::Edge;
use teatro_router_fixtures::silo::Get;
use teatro_router_fixtures::silo::Hold;
use teatro_router_fixtures::silo::Plant;
use teatro_router_fixtures::silo::Started;
use teatro_router_fixtures::silo::call;
use teatro_router_fixtures::silo::frame;
use teatro_router_fixtures::silo::recv;
use teatro_router_fixtures::silo::start;
use teatro_router_fixtures::silo::until_seen;
use teatro_router_tonic::serve;
use teatro_silo::Boot;
use teatro_silo::Capacity;
use teatro_silo::DrainConfig;
use teatro_silo::Host;
use teatro_silo::HostConfig;
use teatro_tonic::Listener;
use teatro_tonic::OutsideConfig;
use teatro_tonic::Peer;
use teatro_tonic::ServeError;
use tokio::sync::oneshot;
use tokio::task::JoinHandle;

/// Where a silo outside says it is reached: nowhere.
const NOWHERE: &str = "https://outside.test:1";

/// The authentication plug for the certificates that TLS verified.
fn by_certificate(boot: &mut Boot<Edge>) -> Host<AuthenticateApi<Plant>, Edge> {
    let plug = CertificateAuthenticator::default();
    teatro_router_fixtures::pin_plug!(boot, HostConfig::default(), plug)
}

/// A border of the domain, served over gRPC.
struct Gate {
    border: Started,
    me: Peer,
    trusted: Arc<Authority>,
    stop: oneshot::Sender<()>,
    served: JoinHandle<Result<(), ServeError>>,
}

impl Gate {
    fn open(router: RouterConfig) -> Self {
        Self::trusting(Arc::new(authority()), router)
    }

    fn trusting(trusted: Arc<Authority>, router: RouterConfig) -> Self {
        Self::serving(trusted, router, peers::border(router, by_certificate))
    }

    /// Listen in front of `border`, trusting `trusted`.
    fn serving(trusted: Arc<Authority>, router: RouterConfig, border: Started) -> Self {
        let listener =
            Listener::bind(&settings(&trusted, None), teatro_tokio::seed().unwrap()).unwrap();
        let me = listener.me().clone();
        let (stop, stopped) = oneshot::channel();
        let serving = serve::<Plant, _>(
            listener,
            border.silo.clone(),
            router,
            OutsideConfig::default(),
            async {
                let _stopped = stopped.await;
            },
        );
        Self {
            served: tokio::spawn(serving),
            border,
            me,
            trusted,
            stop,
        }
    }

    /// A silo outside, with a certificate of its own for `identity`.
    fn outsider(&self, identity: &str) -> Outsider {
        let identity = certified(&self.trusted, identity);
        let settings = settings(&self.trusted, Some(identity));
        Outsider::start(NOWHERE, &settings, vec![self.me.clone()])
    }
}

/// `frame` of the scenarios, as the links of a silo outside carry it.
fn linked<M: teatro::Message + serde::Serialize>(
    key: u32,
    kind: Kind,
    msg: &M,
) -> Frame<Bytes, Peer> {
    let frame = frame(key, kind, msg);
    Frame {
        header: frame.header,
        key: frame.key.into(),
        payload: frame.payload.into(),
        continuation: None,
        peer: None,
        id: None,
    }
}

#[test]
fn no_token_names_the_session_of_a_certificate() {
    let leaf = certificate(SEVEN);
    let by_token = teatro_router_axum::session_of(&leaf);
    let session = teatro_router_tonic::session_of(&leaf);
    assert_ne!(session.0.len(), by_token.0.len());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_silo_outside_calls_and_sends_what_its_rule_grants() {
    let mut gate = Gate::open(RouterConfig::default());
    let mut seven = gate.outsider(SEVEN);
    assert_eq!(seven.call(7, Add { n: 2 }).await, Ok(2));
    seven
        .transmit(&gate.me, linked(7, Kind::Send, &Add { n: 3 }))
        .await;
    until_seen(&mut gate.border, Add::NAME).await;
    assert!(eventually(|| async { seven.call(7, Get).await == Ok(5) }).await);
    assert!(seven.losses.try_recv().is_err());
}

/// A grain outside that waits for an outcome as a message hears it, also
/// when the border refuses what it asked.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_grain_outside_hears_the_outcome_of_what_it_asked() {
    let mut gate = Gate::open(RouterConfig::default());
    let mut seven = gate.outsider(SEVEN);
    assert_eq!(seven.call_into(7, 2).await, Ok(2));
    assert_eq!(
        seven.call_into(8, 2).await,
        Err(CallError::Refused(teatro::messaging::Refusal::Other))
    );
    let mut stranger = gate.outsider(STRANGER);
    assert_eq!(
        stranger.call_into(7, 2).await,
        Err(CallError::Refused(teatro::messaging::Refusal::Other))
    );
    assert_eq!(gate.border.seen(), [(7, Add::NAME)]);
    assert!(seven.losses.try_recv().is_err());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_key_outside_its_rule_is_refused_and_the_caller_hears_it_soon() {
    let mut gate = Gate::open(RouterConfig::default());
    let mut eight = gate.outsider(EIGHT);
    let stranger = gate.outsider(STRANGER);
    let refused = async {
        assert_eq!(
            eight.call(7, Add { n: 1 }).await,
            Err(CallError::Refused(teatro::messaging::Refusal::Other))
        );
        assert_eq!(
            stranger.call(7, Get).await,
            Err(CallError::Refused(teatro::messaging::Refusal::Other))
        );
        eight
            .transmit(&gate.me, linked(7, Kind::Send, &Add { n: 1 }))
            .await;
        assert_eq!(eight.lost().await.loss, Loss::Refused);
    };
    let soon = tokio::time::timeout(DEADLINE / 2, refused).await;
    assert!(soon.is_ok(), "they heard only at their timeout");
    assert_eq!(gate.border.seen(), []);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_challenged_peer_hears_that_its_message_was_refused() {
    let router = RouterConfig::default();
    for keyed in [false, true] {
        let border = start(router, |boot| {
            (
                teatro_router_fixtures::pin_plug!(
                    boot,
                    HostConfig::default(),
                    CertificateAuthenticator::default()
                ),
                teatro_router_fixtures::pin_plug!(
                    boot,
                    HostConfig::default(),
                    Challenging { keyed }
                ),
            )
        });
        let mut gate = Gate::serving(Arc::new(authority()), router, border);
        let mut seven = gate.outsider(SEVEN);
        assert_eq!(
            seven.call(7, Get).await,
            Err(CallError::Refused(teatro::messaging::Refusal::Other))
        );
        seven
            .transmit(&gate.me, linked(7, Kind::Send, &Add { n: 1 }))
            .await;
        assert_eq!(seven.lost().await.loss, Loss::Refused);
        assert_eq!(gate.border.seen(), []);
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn peers_without_a_certificate_of_the_borders_authority_are_refused() {
    let mut gate = Gate::open(RouterConfig::default());
    let to = || vec![gate.me.clone()];
    let nobody = Outsider::start(NOWHERE, &settings(&gate.trusted, None), to());
    assert!(nobody.call(7, Get).await.is_err());
    let elsewhere = certified(&authority(), SEVEN);
    let forger = Outsider::start(NOWHERE, &settings(&gate.trusted, Some(elsewhere)), to());
    assert!(forger.call(7, Get).await.is_err());
    assert_eq!(gate.border.seen(), []);
    assert_eq!(gate.outsider(SEVEN).call(7, Get).await, Ok(0));
}

/// A reply finds its way in the answer to the call, and nothing else a peer
/// writes makes the border connect anywhere.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_border_connects_to_no_address_a_peer_names() {
    let mut gate = Gate::open(RouterConfig::default());
    let trap = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    trap.set_nonblocking(true).unwrap();
    let endpoint = format!("https://{}", trap.local_addr().unwrap());
    let identity = certified(&gate.trusted, SEVEN);
    let settings = settings(&gate.trusted, Some(identity));
    let mut seven = Outsider::start(&endpoint, &settings, vec![gate.me.clone()]);
    assert_eq!(seven.call(7, Add { n: 1 }).await, Ok(1));
    assert_eq!(
        seven.call(8, Add { n: 1 }).await,
        Err(CallError::Refused(teatro::messaging::Refusal::Other))
    );
    let mut sent = linked(7, Kind::Send, &Add { n: 1 });
    sent.peer = Some(Peer {
        endpoint,
        incarnation: 2,
    });
    seven.transmit(&gate.me, sent.clone()).await;
    assert!(eventually(|| async { seven.call(7, Get).await == Ok(2) }).await);
    // One that is refused, and one with somewhere to send its outcome.
    sent.key = Bytes::from_static(&[8]);
    seven.transmit(&gate.me, sent.clone()).await;
    assert_eq!(seven.lost().await.loss, Loss::Refused);
    sent.continuation = Some(Continuation {
        interface: sent.header.interface,
        version: 1,
        key: Bytes::from_static(&[7]),
        message: sent.header.message,
        context: Bytes::new(),
        wanted: Wanted::Reply,
    });
    // Its failed outcome is for a counter, and the border refuses that too.
    seven.transmit(&gate.me, sent).await;
    assert_eq!(
        seven.lost().await.header.kind,
        Kind::NoOutcome(CallError::Refused(teatro::messaging::Refusal::Other))
    );
    let nobody = trap.accept().map(|(_, from)| from);
    let nobody = nobody.map_err(|error| error.kind());
    assert_eq!(nobody, Err(std::io::ErrorKind::WouldBlock));
    gate.border.seen();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_peer_that_renews_its_certificate_keeps_the_answers_it_waits_for() {
    let mut gate = Gate::open(RouterConfig::default());
    let (before, after) = (gate.outsider(SEVEN), gate.outsider(SEVEN));
    let old = tokio::spawn(before.call(7, Hold));
    until_seen(&mut gate.border, Hold::NAME).await;
    // Its first call opens the second session, while the first one waits.
    let new = tokio::spawn(after.call(7, Hold));
    gate.border.gate.send(1).unwrap();
    gate.border.gate.send(2).unwrap();
    assert_eq!(old.await.unwrap(), Ok(1));
    assert_eq!(new.await.unwrap(), Ok(2));
}

/// Two silos with one certificate are one peer, with one session.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_peer_that_disconnects_gives_its_place_back_once_its_call_ran() {
    let mut gate = Gate::open(
        RouterConfig::builder()
            .pending_per_session(Capacity::ONE)
            .build(),
    );
    let identity = certified(&gate.trusted, SEVEN);
    let settings = settings(&gate.trusted, Some(identity));
    let runtime = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(1)
        .enable_all()
        .build()
        .unwrap();
    let to = vec![gate.me.clone()];
    let gone = {
        let settings = settings.clone();
        let to = to.clone();
        runtime.spawn(async move {
            let gone = Outsider::start(NOWHERE, &settings, to);
            gone.call(7, Hold).await
        })
    };
    until_seen(&mut gate.border, Hold::NAME).await;
    let stays = Outsider::start(NOWHERE, &settings, to);
    assert_eq!(
        stays.call(7, Get).await,
        Err(CallError::Refused(teatro::messaging::Refusal::Other))
    );
    runtime.shutdown_background();
    assert!(gone.await.is_err(), "the silo is still there");
    // The call runs on, and holds the place, though nobody waits for it.
    assert_eq!(
        stays.call(7, Get).await,
        Err(CallError::Refused(teatro::messaging::Refusal::Other))
    );
    gate.border.gate.send(1).unwrap();
    assert!(
        eventually(|| async { stays.call(7, Get).await == Ok(0) }).await,
        "the place of the call never came back"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_draining_border_answers_what_it_took_and_leaves_the_rest_to_another() {
    let mut gate = Gate::open(RouterConfig::default());
    let seven = gate.outsider(SEVEN);
    let held = tokio::spawn(seven.call(7, Hold));
    until_seen(&mut gate.border, Hold::NAME).await;

    let mut other = Gate::trusting(Arc::clone(&gate.trusted), RouterConfig::default());
    let identity = certified(&gate.trusted, SEVEN);
    let mut moving = Outsider::start(
        NOWHERE,
        &settings(&gate.trusted, Some(identity)),
        vec![gate.me.clone(), other.me.clone()],
    );
    let running = Rc::clone(&gate.border.running);
    let mut drain = pin!(running.drain(DrainConfig::default()));
    let (probe, border) = (certificate(SEVEN), &gate.border);
    let refusing = eventually(|| async {
        let probed = border.post_as("probe", Some(verified(probe.clone())), call(7, &Get));
        recv(probed.await).await == Some(Answer::Refused(Refusal::Draining))
    });
    tokio::select! {
        _drained = &mut drain => panic!("the drain left a call unanswered"),
        refusing = refusing => assert!(refusing, "the border never refused"),
    }
    let (added, held) = tokio::join!(moving.call(7, Add { n: 4 }), async {
        // Asked twice, the directory was told by the first border.
        assert_eq!(moving.located.recv().await.as_ref(), Some(&gate.me));
        assert_eq!(moving.located.recv().await.as_ref(), Some(&other.me));
        gate.border.gate.send(9).unwrap();
        held.await.unwrap()
    });
    assert_eq!(added, Ok(4), "the other border did not serve the call");
    assert_eq!(held, Ok(9), "the drain lost a call it had taken");
    assert!(drain.await.is_clean());
    assert!(
        gate.border
            .seen()
            .iter()
            .all(|(_, name)| *name != Add::NAME)
    );
    assert_eq!(other.border.seen(), [(7, Add::NAME)]);
    gate.stop.send(()).unwrap();
    let served = tokio::time::timeout(DEADLINE, gate.served).await;
    assert!(served.unwrap().unwrap().is_ok());
}

/// Whatever a peer writes, the border refuses it or serves it, and serves
/// the next.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn malformed_and_extreme_frames_do_no_harm() {
    let mut gate = Gate::open(RouterConfig::default());
    let mut seven = gate.outsider(SEVEN);
    let plain = || linked(7, Kind::Send, &Get);
    let add = || linked(7, Kind::Send, &Add { n: 0 });
    let kinds = [
        Kind::Reply(0),
        Kind::Reply(u64::MAX),
        Kind::NoReply(0, CallError::NoReply),
        Kind::Outcome,
        Kind::NoOutcome(CallError::Refused(teatro::messaging::Refusal::Other)),
        Kind::Moved,
    ];
    let mut refused: Vec<_> = kinds
        .into_iter()
        .map(|kind| {
            let mut frame = add();
            frame.header.kind = kind;
            frame
        })
        .collect();
    let changes: [fn(&mut Frame<Bytes, Peer>); 6] = [
        |frame| frame.key = Bytes::new(),
        |frame| frame.key = vec![255; 1 << 20].into(),
        |frame| frame.header.interface = 0.into(),
        |frame| frame.header.message = u64::MAX.into(),
        |frame| frame.payload = Bytes::new(),
        |frame| {
            frame.header.hops = u8::MAX;
            frame.payload = Bytes::from_static(&[255; 32]);
        },
    ];
    for change in changes {
        let mut frame = add();
        change(&mut frame);
        refused.push(frame);
    }
    refused.push(plain());
    for frame in refused {
        let told = format!("{:?}", frame.header);
        seven.transmit(&gate.me, frame).await;
        let lost = seven.lost().await;
        assert_eq!(lost.loss, Loss::Refused, "{told}");
        assert_eq!(seven.call(7, Get).await, Ok(0), "after {told}");
    }
    for ttl in [Duration::from_nanos(u64::MAX), Duration::MAX] {
        let mut frame = linked(7, Kind::Send, &Add { n: 0 });
        frame.header.ttl = Some(ttl);
        frame.header.version = u16::MAX;
        gate.border.seen();
        seven.transmit(&gate.me, frame).await;
        until_seen(&mut gate.border, Add::NAME).await;
    }
    // It may arrive before the link notices that its time ran out.
    let mut late = add();
    late.header.ttl = Some(Duration::ZERO);
    seven.transmit(&gate.me, late).await;
    assert_eq!(seven.call(7, Get).await, Ok(0));
}

/// Its connection stays open: only the router stops serving it.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_revoked_silo_is_cut_off_over_its_open_connection() {
    let mut gate = Gate::open(RouterConfig::default());
    let (seven, eight) = (gate.outsider(SEVEN), gate.outsider(EIGHT));
    let admitted = tokio::spawn(seven.call(7, Hold));
    until_seen(&mut gate.border, Hold::NAME).await;
    change(&gate.border, known().revoke(SEVEN), SEVEN).await;
    assert_eq!(
        seven.call(7, Get).await,
        Err(CallError::Refused(teatro::messaging::Refusal::Other))
    );
    gate.border.gate.send(5).unwrap();
    assert_eq!(admitted.await.unwrap(), Ok(5));
    assert_eq!(gate.border.seen(), []);
    assert_eq!(eight.call(8, Get).await, Ok(0));
    change(&gate.border, known(), SEVEN).await;
    assert_eq!(seven.call(7, Get).await, Ok(0));
}

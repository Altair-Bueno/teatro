//! Silos that listen for grains by their names. The tests tell the link what
//! the engine would, and send as a silo would.

use core::fmt::Debug;
use core::future::Future;

use async_nats::Client as Nats;
use async_nats::HeaderMap;
use async_nats::Message as Delivered;
use async_nats::Request;
use async_nats::RequestErrorKind;
use bytes::Bytes;
use futures_util::StreamExt as _;
use rstest::rstest;
use teatro::Accepts;
use teatro::CallError;
use teatro::GrainId;
use teatro::GrainInterface;
use teatro::Message;
use teatro::runtime::Fingerprint;
use teatro::system::grain_link::Address;
use teatro::system::grain_link::Cease;
use teatro::system::grain_link::GrainLinkApi;
use teatro::system::grain_link::Listen;
use teatro::system::link::Frame;
use teatro::system::link::Header;
use teatro::system::link::Kind;
use teatro_nats::link::Peer;
use teatro_silo::Client;

use crate::counter::Add;
use crate::counter::CounterApi;
use crate::frames::body;
use crate::frames::headers;
use crate::frames::receipt;
use crate::frames::token;
use crate::link::pair;
use crate::server::Server;
use crate::server::nats;
use crate::silo::Node;
use crate::silo::Plan;
use crate::silo::Started;
use crate::silo::ask;
use crate::silo::encoded;
use crate::silo::eventually;
use crate::silo::start;
use crate::tally::Bump;
use crate::tally::Read;
use crate::tally::TallyApi;

type Links = GrainLinkApi<Bytes, Peer>;

/// The subject of what a sender that is no silo sends to grain `key` of `I`.
fn subject<I: GrainInterface>(key: u32) -> String {
    let interface = Fingerprint::interface::<I>().get();
    let key = hex::encode(encoded(key));
    let sender = Peer {
        name: "sender".into(),
        incarnation: 1,
    };
    format!("teatro.grain.{interface:016x}.k{key}.{}", token(&sender))
}

/// Tell the grain link of `silo` something it always takes.
async fn tell<M>(silo: &Started, msg: M)
where
    M: Message<Reply = ()> + Debug + Send,
    Links: Accepts<M>,
{
    let told = silo.client.request(&GrainId::<Links>::new(()), msg).await;
    assert_eq!(told.unwrap().reply().await, Ok(()));
}

/// Have `silo` listen for tally `key`.
async fn listen(silo: &Started, key: u32) {
    let listen = Listen {
        interface: Fingerprint::interface::<TallyApi>(),
        key: encoded(key),
    };
    tell(silo, listen).await;
}

/// What whoever listens for grain `key` of `I` answers a frame with `headers`
/// that carries a bump by one; `None` when nobody listens.
async fn send<I: GrainInterface>(nats: &Nats, key: u32, headers: HeaderMap) -> Option<Delivered> {
    let request = Request::new()
        .headers(headers)
        .payload(body(&Bump { by: 1, failures: 0 }));
    match nats.send_request(subject::<I>(key), request).await {
        Ok(answer) => Some(answer),
        Err(error) if error.kind() == RequestErrorKind::NoResponders => None,
        Err(error) => panic!("the frame is in doubt: {error}"),
    }
}

/// Whether a silo listens for grain `key` of `I`, asked with a frame it cannot
/// read.
async fn listened<I: GrainInterface>(nats: &Nats, key: u32) -> bool {
    send::<I>(nats, key, HeaderMap::new()).await.is_some()
}

#[rstest]
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn messages_addressed_by_name_reach_the_grain_on_another_silo(
    #[future(awt)] nats: Option<Server>,
) {
    let Some(server) = nats else { return };
    let (left, right) = pair(&server, false).await;
    listen(&right, 7).await;
    let spy = server.connect().await;
    assert!(eventually(|| listened::<TallyApi>(&spy, 7)).await);

    let frame = Frame {
        header: Header {
            interface: Fingerprint::interface::<TallyApi>(),
            version: TallyApi::VERSION,
            message: Fingerprint::message::<Bump>(),
            kind: Kind::Send,
            ttl: None,
            waits: None,
            leave: None,
            hops: 0,
            trace: None,
        },
        key: encoded(7),
        payload: body(&Bump { by: 3, failures: 0 }),
        continuation: None,
        peer: None,
        id: None,
    };
    let link = GrainId::<Links>::new(());
    let sent = left.client.request(&link, Address(frame)).await.unwrap();
    assert_eq!(sent.reply().await, Ok(Ok(())));
    assert!(eventually(|| async { ask(&right.client, 7, Read {}).await == Ok((3, 0)) }).await);
}

/// What `client` hears when it has counter `key` count one more.
async fn count(client: &Client<Node>, key: u32) -> Result<u32, CallError> {
    let counter = GrainId::<CounterApi>::new(key);
    let awaiting = client.request(&counter, Add { by: 1 }).await;
    awaiting
        .map_err(|undelivered| undelivered.error())?
        .reply()
        .await
}

/// What `calling` gives, and the subjects of the calls that silos sent
/// meanwhile, as `spy` overhears them. Something must listen for the grains
/// called by name, as the server takes the spy for a listener too.
async fn overhearing<T>(spy: &Nats, calling: impl Future<Output = T>) -> (T, Vec<String>) {
    const NOW: &str = "teatro.now";
    let mut overheard = spy.subscribe("teatro.>").await.unwrap();
    // The server knows of the subscription once it brought something.
    spy.publish(NOW, Bytes::new()).await.unwrap();
    while overheard.next().await.unwrap().subject.as_str() != NOW {}
    let given = calling.await;
    // Whatever led to a reply passed the server before this does.
    spy.publish(NOW, Bytes::new()).await.unwrap();
    let mut calls = Vec::new();
    loop {
        let heard = overheard.next().await.unwrap();
        if heard.subject.as_str() == NOW {
            overheard.unsubscribe().await.unwrap();
            return (given, calls);
        }
        let kind = heard.headers.as_ref().and_then(|it| it.get("Teatro-Kind"));
        if kind.is_some_and(|kind| kind.as_str() == "call") {
            calls.push(heard.subject.to_string());
        }
    }
}

/// A silo calls a grain by its name, which nobody told it the holder of. After
/// the grain moved, the next call finds it on its new silo the same way. No
/// call takes the link between two silos.
#[rstest]
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn calls_by_name_follow_a_grain_that_moved(#[future(awt)] nats: Option<Server>) {
    let Some(server) = nats else { return };
    let caller = Box::pin(start(&server, Plan::default())).await;
    let host = || Plan {
        counts: true,
        shared: Some(caller.silo.clone()),
        ..Plan::default()
    };
    let old = Box::pin(start(&server, host())).await;
    let spy = server.connect().await;
    let named = subject::<CounterApi>(5);
    let (grain, _) = named.split_once(".sender.").unwrap();
    let by_name = [format!("{grain}.{}", token(&caller.me))];

    assert_eq!(count(&old.client, 5).await, Ok(1));
    assert!(eventually(|| listened::<CounterApi>(&spy, 5)).await);
    let (counted, calls) = overhearing(&spy, count(&caller.client, 5)).await;
    assert_eq!((counted, calls.as_slice()), (Ok(2), by_name.as_slice()));
    // The server forgot the spy once this passed.
    assert!(listened::<CounterApi>(&spy, 5).await);

    let new = Box::pin(start(&server, host())).await;
    old.vanish().await;
    assert_eq!(count(&new.client, 5).await, Ok(3));
    assert!(eventually(|| listened::<CounterApi>(&spy, 5)).await);
    let (counted, calls) = overhearing(&spy, count(&caller.client, 5)).await;
    assert_eq!((counted, calls.as_slice()), (Ok(4), by_name.as_slice()));
}

/// The answer names the silo that took the frame. Once the silo ceased to
/// listen nobody answers, until it listens again.
#[rstest]
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn silos_answer_for_the_grains_they_listen_for(#[future(awt)] nats: Option<Server>) {
    let Some(server) = nats else { return };
    let right = Box::pin(start(
        &server,
        Plan {
            hosts: true,
            ..Plan::default()
        },
    ))
    .await;
    let spy = server.connect().await;
    assert!(!listened::<TallyApi>(&spy, 4).await);
    listen(&right, 4).await;
    assert!(eventually(|| listened::<TallyApi>(&spy, 4)).await);
    let bump = headers::<TallyApi, Bump>("send", 4);
    let answer = send::<TallyApi>(&spy, 4, bump).await.unwrap();
    assert_eq!(receipt(&answer), Some("accepted"));
    let by = answer.headers.as_ref().unwrap().get("Teatro-Peer").unwrap();
    assert_eq!(by.as_str(), token(&right.me));
    assert!(eventually(|| async { ask(&right.client, 4, Read {}).await == Ok((1, 0)) }).await);

    let cease = Cease {
        interface: Fingerprint::interface::<TallyApi>(),
        key: encoded(4),
    };
    tell(&right, cease).await;
    assert!(eventually(|| async { !listened::<TallyApi>(&spy, 4).await }).await);
    listen(&right, 4).await;
    assert!(eventually(|| listened::<TallyApi>(&spy, 4)).await);
}

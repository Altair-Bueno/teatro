//! The streams of a connection between two silos.

use core::num::NonZeroUsize;
use core::time::Duration;

use futures_util::future::join;
use futures_util::future::join_all;
use teatro::CallError;
use teatro::GrainId;
use teatro_silo::Capacity;
use teatro_silo::Client;
use teatro_silo::ClusterConfig;
use teatro_silo::HostConfig;
use tokio::sync::mpsc::unbounded_channel;
use tokio::time::timeout;

use super::cluster::Bump;
use super::cluster::LastReport;
use super::cluster::Node;
use super::cluster::Read;
use super::cluster::Relay;
use super::cluster::Setup;
use super::cluster::TallyApi;
use super::cluster::ask;
use super::cluster::build_as;
use super::cluster::listener;
use super::cluster::localhost;
use super::cluster::serve;

/// More than the 200 streams hyper gives a connection unless told otherwise.
const OFFERED: usize = 248;

/// A tally on the left silo, the full one on the right, and an idle one there.
const BACK: u32 = 1;
const FULL: u32 = 2;
const IDLE: u32 = 3;

/// Each request offered to a full grain stays unanswered until the grain has
/// room, which it gets only once a reply reached it over the same connection.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn replies_cross_past_offered_requests_however_many() {
    let (left_ear, right_ear) = (listener(), listener());
    let (gate, mut relays) = unbounded_channel();
    let response_timeout = Duration::from_secs(20);
    let mut joining = ClusterConfig::builder()
        .in_flight(Capacity::Unbounded)
        .build();
    joining.offers = NonZeroUsize::new(OFFERED).unwrap();
    let setup = Setup {
        cluster: joining,
        response_timeout,
        ..Setup::default()
    };
    let (left, left_boot) = build_as(left_ear.me().clone(), true, None, &localhost(), None, setup);
    let setup = Setup {
        tally_host: HostConfig::builder().mailbox(Capacity::ONE).build(),
        // Every place is taken once the right silo holds all the offers.
        cluster: ClusterConfig::builder()
            .ingress_requests(Capacity::from_const(OFFERED))
            .build(),
        response_timeout,
        gate: Some(gate),
    };
    let (right, right_boot) = build_as(
        right_ear.me().clone(),
        true,
        Some(&left),
        &localhost(),
        None,
        setup,
    );
    let left_running = serve(left, left_boot, left_ear);
    let right_running = serve(right, right_boot, right_ear);
    let (left, right) = (&left_running.client(), &right_running.client());
    let answered = timeout(Duration::from_secs(10), async {
        // Each grain lives where it is first called from.
        ask(left, BACK, Read).await.unwrap();
        ask(right, FULL, Read).await.unwrap();
        ask(right, IDLE, Read).await.unwrap();
        let full = GrainId::<TallyApi>::new(FULL);
        let relaying = right.post_local(&full, Relay { other: BACK });
        assert!(relaying.await.is_ok());
        let open = relays.recv().await.unwrap();
        // In the way of every other request from here on.
        assert!(right.post_local(&full, Bump { by: 1 }).await.is_ok());
        let asked = join_all((0..OFFERED).map(|_| bump(left)));
        let releasing = async {
            while !matches!(ask(left, IDLE, Read).await, Err(CallError::Refused(_))) {}
            open.send(()).unwrap();
        };
        let (asked, ()) = join(asked, releasing).await;
        (asked, ask(right, FULL, LastReport).await)
    })
    .await;
    let (asked, relayed) = answered.expect("the reply did not pass the offered requests");
    assert!(asked.iter().all(Result::is_ok), "{asked:?}");
    assert!(matches!(relayed, Ok(Some(Ok(_)))), "{relayed:?}");
}

/// Count one on [`FULL`], again if that was refused, as the question of
/// whether every place is taken may have had the last one.
async fn bump(client: &Client<Node>) -> Result<u32, CallError> {
    loop {
        match ask(client, FULL, Bump { by: 1 }).await {
            Err(CallError::Refused(_)) => {}
            answered => return answered,
        }
    }
}

//! Grains that a draining silo claimed too late to start them, which it hands
//! on at once.

use alloc::vec::Vec;
use core::time::Duration;

use duplicate::duplicate;
use futures_util::future::join;
use teatro::Grain;
use teatro::Handle;
use teatro::NoReply;
use teatro::Pinned;
use teatro::Query;
use teatro::system::Advertise;
use teatro::system::Claim;
use teatro::system::Claimed;
use teatro::system::DirectoryApi;
use teatro::system::Leave;
use teatro::system::Locate;
use teatro::system::Located;
use teatro::system::Release;
use teatro::system::Renew;
use teatro::system::Superseded;
use teatro::system::Term;
use teatro_silo::Binding;
use teatro_silo::Client;
use teatro_silo::ClusterConfig;
use teatro_silo::Cx;
use teatro_silo::Silo as _;

use crate::Add;
use crate::CounterApi;
use crate::Harness;
use crate::Kit;
use crate::KitDirectory;
use crate::KitPeer;
use crate::RESPONSE_TIMEOUT;
use crate::Role;
use crate::Tuning;
use crate::advertised;
use crate::ask;
use crate::drain_fully;
use crate::tuned_cluster;

/// A silo's view of the suite's directory that serves its requests side by
/// side, as one that asks a store over the network may: the answer to a claim
/// comes `late`, and a release is served `late`, while others overtake it.
#[derive(Debug, teatro::Dispatch)]
#[dispatch(reads(
    Claim<Vec<u8>, KitPeer>,
    Release<Vec<u8>>,
    Locate<Vec<u8>, KitPeer>,
    Leave,
    Renew,
    Advertise<Vec<u8>>,
))]
pub(crate) struct SlowDirectory {
    me: KitPeer,
    late: Duration,
}

impl SlowDirectory {
    /// The view of silo `me`.
    pub(crate) const fn new(me: KitPeer, late: Duration) -> Self {
        Self { me, late }
    }
}

impl Grain for SlowDirectory {
    type Interface = DirectoryApi<Vec<u8>, KitPeer>;
    type Error = NoReply;
}

impl Pinned for SlowDirectory {}

type Asking<B> = Cx<Kit<B>, DirectoryApi<Vec<u8>, KitPeer>>;

duplicate! {
    [
        message                     answer                          before                  after;
        [Claim<Vec<u8>, KitPeer>]   [Result<(), Claimed<KitPeer>>]  [Duration::ZERO]        [self.late];
        [Release<Vec<u8>>]          [()]                            [self.late]             [Duration::ZERO];
        [Locate<Vec<u8>, KitPeer>]  [Located<KitPeer>]              [Duration::ZERO]        [Duration::ZERO];
        [Leave]                     [()]                            [Duration::ZERO]        [Duration::ZERO];
    ]
    impl<B: Binding> Query<message, Asking<B>> for SlowDirectory {
        async fn query(&self, msg: message, cx: &mut Asking<B>) -> Result<answer, NoReply> {
            let silo = cx.silo_handle();
            let binding = silo.binding();
            binding.sleep(before).await;
            let answered = Handle::handle(&mut KitDirectory::new(self.me), msg, cx).await;
            binding.sleep(after).await;
            answered
        }
    }
}

duplicate! {
    [
        message                 answer;
        [Renew]                 [Result<Term, Superseded>];
        [Advertise<Vec<u8>>]    [()];
    ]
    impl<B: Binding> Query<message, Asking<B>> for SlowDirectory {
        async fn query(&self, msg: message, cx: &mut Asking<B>) -> Result<answer, NoReply> {
            Query::query(&KitDirectory::new(self.me), msg, cx).await
        }
    }
}

/// A call from a silo whose drain begins while it claims the grain is
/// answered by the grain on another silo, also when the directory serves a
/// question sent after the release of that claim before it: the silo asks
/// where the grain lives once its release was answered. Asked before, the
/// directory still names the draining silo, and the caller is told to ask
/// again only after it stopped waiting.
pub async fn calls_that_claimed_as_a_drain_began_are_answered_elsewhere<H: Harness>(
    binding: H::Binding,
) {
    let config = ClusterConfig::default();
    assert!(config.fenced_retry >= RESPONSE_TIMEOUT, "a second attempt");
    let tuning = Tuning {
        slow_directory: Some(RESPONSE_TIMEOUT / 10),
        ..Tuning::LOOSE
    };
    let (left, right, running) = tuned_cluster::<H>(
        binding.clone(),
        (Role::Host, Role::Host),
        None,
        config,
        tuning,
        None,
        None,
    );
    let (left, right) = (&Client::new(&left), &Client::new(&right));
    advertised(&binding, left).await;
    let key = 44;
    let (called, ()) = join(
        ask::<_, CounterApi, _>(right, key, Add(4)),
        drain_fully(&running),
    )
    .await;
    assert_eq!(called, Ok(4), "a call that claimed the grain in vain");
    assert_eq!(ask::<_, CounterApi, _>(left, key, Add(1)).await, Ok(5));
}

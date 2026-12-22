//! Scenarios for a [`DirectoryApi`] backend.
//!
//! A backend implements [`DirectoryHarness`] for a cluster of its own, and
//! has each scenario run on a fresh one. The scenario list lives in
//! [`directory_scenarios!`](crate::directory_scenarios), which hands it to
//! a macro of the backend's that wraps each scenario in a test:
//!
//! ```ignore
//! macro_rules! contract {
//!     ($($scenario:ident),*) => {$(
//!         #[tokio::test]
//!         async fn $scenario() {
//!             let Some(cluster) = MyCluster::start().await else { return };
//!             teatro_conformance::directory::$scenario(cluster).await;
//!         }
//!     )*};
//! }
//!
//! teatro_conformance::directory_scenarios!(contract);
//! ```
//!
//! The scenarios ask each silo's directory directly, with no silo around
//! it, and only assert what [`DirectoryApi`] promises: which silo a lookup
//! picks among those it may is the backend's policy, and so is when a
//! lease no longer renewed expires, once it held as long as it must.
//!
//! [`DirectoryApi`]: teatro::system::DirectoryApi

use alloc::vec::Vec;
use core::fmt;
use core::future::Future;
use core::time::Duration;

use teatro::NoReply;
use teatro::runtime::Fingerprint;
use teatro::system::ClaimToken;
use teatro::system::Claimed;
use teatro::system::Eligible;
use teatro::system::Lapsed;
use teatro_silo::Binding;

/// What renewals and advertisements of the scenarios last: long enough
/// that nothing they hold expires during a scenario.
pub const LEASE: Duration = Duration::from_secs(60);

/// A cluster of silos sharing one directory backend, fresh for each
/// scenario.
pub trait DirectoryHarness {
    /// How the backend names a silo.
    type Peer: fmt::Debug + Clone + PartialEq;
    /// One silo's directory.
    type Member: DirectoryMember<Peer = Self::Peer>;
    /// The clock the scenarios read and wait on.
    type Binding: Binding;

    /// The clock the scenarios read and wait on.
    fn binding(&self) -> &Self::Binding;

    /// Open the directory as silo `silo` would, starting it under that
    /// name, as [`ClusterConfig::name`](teatro_silo::ClusterConfig::name) gives
    /// it: an earlier incarnation of the same name is superseded, and
    /// everything it held goes with it.
    fn open(&mut self, silo: u8) -> impl Future<Output = Self::Member>;

    /// Open the directory as [`open`](Self::open) does, for a silo whose
    /// [`ClusterConfig`](teatro_silo::ClusterConfig) sets `lease` and
    /// `renew_every`, with any margin the backend keeps claims for past
    /// them as small as it can be configured.
    fn open_renewing(
        &mut self,
        silo: u8,
        lease: Duration,
        renew_every: Duration,
    ) -> impl Future<Output = Self::Member>;

    /// Open the directory again as the silo last opened under `silo`, with
    /// its identity and its seed, as a second process started from the same
    /// seed would, while the first still runs: `None` when the backend
    /// refuses it, as it must while the first holds its lease.
    fn reopen(&mut self, silo: u8) -> impl Future<Output = Option<Self::Member>>;

    /// End the lease of every silo of the cluster behind their backs, as an
    /// operator would, returning once the backend has dropped them.
    fn lapse(&mut self) -> impl Future<Output = ()>;

    /// How many leases the backend holds: one for each silo opened and
    /// not left, nor lapsed. A backend that keeps no record of leases
    /// answers `None`.
    fn leases(&mut self) -> impl Future<Output = Option<usize>>;
}

/// One silo's directory, asked directly.
pub trait DirectoryMember {
    /// How the backend names a silo.
    type Peer: fmt::Debug + Clone + PartialEq;

    /// How other silos see this one.
    fn peer(&self) -> Self::Peer;

    /// Ask [`Renew`](teatro::system::Renew) for `lease`.
    fn renew(
        &mut self,
        lease: Duration,
    ) -> impl Future<Output = Result<Result<(), Lapsed>, NoReply>>;

    /// Ask [`Leave`](teatro::system::Leave).
    fn leave(&mut self) -> impl Future<Output = Result<(), NoReply>>;

    /// Ask [`Advertise`](teatro::system::Advertise) for `eligible` grains
    /// of `interface` at `version`, for `lease`.
    fn advertise(
        &mut self,
        interface: Fingerprint,
        version: u16,
        eligible: Eligible<Vec<u8>>,
        lease: Duration,
    ) -> impl Future<Output = Result<Result<(), Lapsed>, NoReply>>;

    /// Ask [`Claim`](teatro::system::Claim) for grain `key` of `interface`.
    fn claim(
        &mut self,
        interface: Fingerprint,
        key: &[u8],
    ) -> impl Future<Output = Result<Result<ClaimToken, Claimed<Self::Peer>>, NoReply>>;

    /// Ask [`Release`](teatro::system::Release) of the claim of grain `key`
    /// of `interface` that `claim` names.
    fn release(
        &mut self,
        interface: Fingerprint,
        key: &[u8],
        claim: ClaimToken,
    ) -> impl Future<Output = Result<(), NoReply>>;

    /// Ask [`Locate`](teatro::system::Locate) for grain `key` of
    /// `interface`, as a caller built against `version`.
    fn locate(
        &mut self,
        interface: Fingerprint,
        version: u16,
        key: &[u8],
    ) -> impl Future<Output = Result<Option<Self::Peer>, NoReply>>;
}

fn tallies() -> Fingerprint {
    Fingerprint::from(7)
}

fn meters() -> Fingerprint {
    Fingerprint::from(8)
}

/// Claim grain `key` of `interface` as `member`, which nothing prevents.
async fn granted<M: DirectoryMember>(
    member: &mut M,
    interface: Fingerprint,
    key: &[u8],
) -> ClaimToken {
    let claimed = member.claim(interface, key).await;
    let Ok(Ok(claim)) = claimed else {
        unreachable!("the grain could not be claimed: {claimed:?}");
    };
    claim
}

/// A claim holds until its silo releases it; releasing what another silo
/// holds changes nothing, and claiming what one holds already succeeds.
pub async fn claims_are_exclusive_until_released<H: DirectoryHarness>(mut cluster: H) {
    let mut left = cluster.open(1).await;
    let mut right = cluster.open(2).await;
    let key = b"a.b\0*/";
    granted(&mut left, tallies(), key).await;
    assert_eq!(
        right.claim(tallies(), key).await,
        Ok(Err(Claimed(left.peer())))
    );
    let held = granted(&mut left, tallies(), key).await;
    let other = granted(&mut right, tallies(), b"other").await;
    assert_eq!(right.release(tallies(), key, other).await, Ok(()));
    assert_eq!(
        right.claim(tallies(), key).await,
        Ok(Err(Claimed(left.peer())))
    );
    assert_eq!(left.release(tallies(), key, held).await, Ok(()));
    granted(&mut right, tallies(), key).await;
    assert_eq!(left.locate(tallies(), 1, key).await, Ok(Some(right.peer())));
    granted(&mut left, tallies(), b"").await;
}

/// Claiming a grain the silo holds already makes a new claim, which a release
/// of the former one, however late, leaves alone. A release that names no
/// current claim is answered like any other.
pub async fn releases_give_back_only_the_claim_they_name<H: DirectoryHarness>(mut cluster: H) {
    let mut left = cluster.open(1).await;
    let mut right = cluster.open(2).await;
    let former = granted(&mut left, tallies(), b"k").await;
    let held = granted(&mut left, tallies(), b"k").await;
    assert!(held > former, "{held:?} was granted after {former:?}");
    assert_eq!(left.release(tallies(), b"k", former).await, Ok(()));
    assert_eq!(
        right.claim(tallies(), b"k").await,
        Ok(Err(Claimed(left.peer())))
    );
    let located = right.locate(tallies(), 1, b"k").await;
    assert_eq!(located, Ok(Some(left.peer())));
    assert_eq!(left.release(tallies(), b"k", held).await, Ok(()));
    granted(&mut right, tallies(), b"k").await;
    assert_eq!(left.release(tallies(), b"k", held).await, Ok(()));
    let located = left.locate(tallies(), 1, b"k").await;
    assert_eq!(located, Ok(Some(right.peer())));
}

/// Equal keys of different interfaces are different grains.
pub async fn claims_of_other_interfaces_do_not_collide<H: DirectoryHarness>(mut cluster: H) {
    let mut left = cluster.open(1).await;
    let mut right = cluster.open(2).await;
    granted(&mut left, tallies(), b"k").await;
    granted(&mut right, meters(), b"k").await;
    assert_eq!(
        right.locate(tallies(), 1, b"k").await,
        Ok(Some(left.peer()))
    );
    assert_eq!(left.locate(meters(), 1, b"k").await, Ok(Some(right.peer())));
}

/// A lookup answers the silo holding the grain; else one advertising it
/// at the caller's version or above; else any advertising it; else none.
pub async fn lookups_prefer_holders_then_current_versions<H: DirectoryHarness>(mut cluster: H) {
    let mut left = cluster.open(1).await;
    let mut right = cluster.open(2).await;
    assert_eq!(left.locate(tallies(), 1, b"k").await, Ok(None));
    let any = Eligible::AnyKey;
    assert_eq!(
        left.advertise(tallies(), 2, any.clone(), LEASE).await,
        Ok(Ok(()))
    );
    assert_eq!(right.advertise(tallies(), 1, any, LEASE).await, Ok(Ok(())));
    for _ in 0..16 {
        assert_eq!(
            right.locate(tallies(), 2, b"k").await,
            Ok(Some(left.peer()))
        );
        assert!(matches!(left.locate(tallies(), 3, b"k").await, Ok(Some(_))));
        let anyone = left.locate(tallies(), 1, b"k").await;
        assert!(
            anyone == Ok(Some(left.peer())) || anyone == Ok(Some(right.peer())),
            "{anyone:?}"
        );
    }
    granted(&mut right, tallies(), b"k").await;
    for _ in 0..16 {
        assert_eq!(
            left.locate(tallies(), 2, b"k").await,
            Ok(Some(right.peer()))
        );
    }
}

/// An advertisement for one key covers that key only, and a zero lease
/// withdraws it.
pub async fn advertisements_honour_keys_and_withdrawals<H: DirectoryHarness>(mut cluster: H) {
    let mut left = cluster.open(1).await;
    let only = Eligible::Key(b"mine".to_vec());
    assert_eq!(
        left.advertise(tallies(), 1, only.clone(), LEASE).await,
        Ok(Ok(()))
    );
    assert_eq!(
        left.locate(tallies(), 1, b"mine").await,
        Ok(Some(left.peer()))
    );
    assert_eq!(left.locate(tallies(), 1, b"yours").await, Ok(None));
    assert_eq!(left.locate(meters(), 1, b"mine").await, Ok(None));
    assert_eq!(
        left.advertise(tallies(), 1, only, Duration::ZERO).await,
        Ok(Ok(()))
    );
    assert_eq!(left.locate(tallies(), 1, b"mine").await, Ok(None));
}

/// Once a silo's lease ended behind its back, its claims fail until a
/// renewal reports [`Lapsed`]; what it claimed before is gone, so another
/// silo may take it.
pub async fn claims_fail_until_a_lapsed_lease_is_reported<H: DirectoryHarness>(mut cluster: H) {
    let mut left = cluster.open(1).await;
    let mut right = cluster.open(2).await;
    granted(&mut left, tallies(), b"k").await;
    cluster.lapse().await;
    assert_eq!(left.claim(tallies(), b"j").await, Err(NoReply));
    assert_eq!(left.renew(LEASE).await, Ok(Err(Lapsed)));
    assert_eq!(left.renew(LEASE).await, Ok(Ok(())));
    granted(&mut left, tallies(), b"j").await;
    assert_eq!(right.renew(LEASE).await, Ok(Err(Lapsed)));
    granted(&mut right, tallies(), b"k").await;
    assert_eq!(
        left.claim(tallies(), b"k").await,
        Ok(Err(Claimed(right.peer())))
    );
}

/// Once a silo's lease lapsed, its advertisements get no reply, and start
/// no new lease: only a renewal reports [`Lapsed`] and grants another.
pub async fn advertisements_are_not_taken_under_a_lapsed_lease<H: DirectoryHarness>(
    mut cluster: H,
) {
    let mut left = cluster.open(1).await;
    let any = Eligible::AnyKey;
    assert_eq!(
        left.advertise(tallies(), 1, any.clone(), LEASE).await,
        Ok(Ok(()))
    );
    cluster.lapse().await;
    assert_eq!(
        left.advertise(tallies(), 1, any.clone(), LEASE).await,
        Err(NoReply)
    );
    assert_eq!(left.renew(LEASE).await, Ok(Err(Lapsed)));
    assert_eq!(left.advertise(tallies(), 1, any, LEASE).await, Ok(Ok(())));
}

/// What a silo claimed before its lease lapsed belongs to nobody, itself
/// included: it cannot claim it again until a renewal reports [`Lapsed`].
pub async fn lapsed_silos_cannot_reclaim_what_they_held<H: DirectoryHarness>(mut cluster: H) {
    let mut left = cluster.open(1).await;
    granted(&mut left, tallies(), b"k").await;
    cluster.lapse().await;
    assert_eq!(left.claim(tallies(), b"k").await, Err(NoReply));
    assert_eq!(left.renew(LEASE).await, Ok(Err(Lapsed)));
    granted(&mut left, tallies(), b"k").await;
}

async fn assert_leases<H: DirectoryHarness>(cluster: &mut H, expected: usize) {
    if let Some(held) = cluster.leases().await {
        assert_eq!(held, expected);
    }
}

/// Ending a lease leaves nothing of it behind, however often it is ended.
pub async fn ended_leases_leave_nothing_behind<H: DirectoryHarness>(mut cluster: H) {
    let mut left = cluster.open(1).await;
    let mut right = cluster.open(2).await;
    assert_leases(&mut cluster, 2).await;
    assert_eq!(left.leave().await, Ok(()));
    assert_leases(&mut cluster, 1).await;
    assert_eq!(left.leave().await, Ok(()));
    assert_leases(&mut cluster, 1).await;
    assert_eq!(right.leave().await, Ok(()));
    assert_leases(&mut cluster, 0).await;
}

/// Renewals of a lease that holds succeed, and say nothing lapsed.
pub async fn renewals_of_a_held_lease_succeed<H: DirectoryHarness>(mut cluster: H) {
    let mut left = cluster.open(1).await;
    for _ in 0..3 {
        assert_eq!(left.renew(LEASE).await, Ok(Ok(())));
    }
}

/// A silo that ends its lease, as a drained one does, lets go of what it
/// claimed and advertised.
pub async fn ended_leases_free_their_grains<H: DirectoryHarness>(mut cluster: H) {
    let mut left = cluster.open(1).await;
    let mut right = cluster.open(2).await;
    assert_eq!(
        left.advertise(tallies(), 1, Eligible::AnyKey, LEASE).await,
        Ok(Ok(()))
    );
    granted(&mut left, tallies(), b"k").await;
    assert_eq!(left.leave().await, Ok(()));
    granted(&mut right, tallies(), b"k").await;
    assert_eq!(right.locate(tallies(), 1, b"other").await, Ok(None));
}

/// A silo that left is gone for good: renewing, advertising and claiming
/// fail, rather than bringing it back.
pub async fn left_silos_are_refused<H: DirectoryHarness>(mut cluster: H) {
    let mut left = cluster.open(1).await;
    assert_eq!(left.leave().await, Ok(()));
    assert_eq!(left.renew(LEASE).await, Err(NoReply));
    let advertised = left.advertise(tallies(), 1, Eligible::AnyKey, LEASE).await;
    assert_eq!(advertised, Err(NoReply));
    assert_eq!(left.claim(tallies(), b"k").await, Err(NoReply));
    assert_eq!(left.renew(LEASE).await, Err(NoReply));
    let mut other = cluster.open(2).await;
    assert_eq!(other.locate(tallies(), 1, b"k").await, Ok(None));
}

/// A silo that left stays gone when its identity comes back: whether the
/// backend refuses or admits the silo that brings it, the first is still
/// refused.
pub async fn left_silos_stay_gone_when_their_identity_returns<H: DirectoryHarness>(mut cluster: H) {
    let mut first = cluster.open(1).await;
    assert_eq!(first.leave().await, Ok(()));
    let _second = cluster.reopen(1).await;
    assert_eq!(first.renew(LEASE).await, Err(NoReply));
    let advertised = first.advertise(tallies(), 1, Eligible::AnyKey, LEASE).await;
    assert_eq!(advertised, Err(NoReply));
    assert_eq!(first.claim(tallies(), b"k").await, Err(NoReply));
}

/// A silo that left may still release and look grains up, but advertises
/// nothing again, not even a withdrawal: its advertisements went with it.
pub async fn left_silos_only_release_and_look_up<H: DirectoryHarness>(mut cluster: H) {
    let mut left = cluster.open(1).await;
    let mut other = cluster.open(2).await;
    for member in [&mut left, &mut other] {
        let advertised = member
            .advertise(tallies(), 1, Eligible::AnyKey, LEASE)
            .await;
        assert_eq!(advertised, Ok(Ok(())));
    }
    let held = granted(&mut left, tallies(), b"k").await;
    assert_eq!(left.leave().await, Ok(()));
    let withdrawn = left
        .advertise(tallies(), 1, Eligible::AnyKey, Duration::ZERO)
        .await;
    assert_eq!(withdrawn, Err(NoReply));
    assert_eq!(left.release(tallies(), b"k", held).await, Ok(()));
    assert_eq!(
        left.locate(tallies(), 1, b"k").await,
        Ok(Some(other.peer()))
    );
}

/// A silo whose lease lapsed behind its back may still release and look
/// grains up, but its withdrawals, advertisements and claims get no reply,
/// withdrawals included: its advertisements went with the lease. Its first
/// renewal reports [`Lapsed`], and grants another lease.
pub async fn lapsed_silos_only_release_and_look_up<H: DirectoryHarness>(mut cluster: H) {
    let mut lapsed = cluster.open(1).await;
    let mut other = cluster.open(2).await;
    let any = Eligible::AnyKey;
    assert_eq!(
        lapsed.advertise(tallies(), 1, any.clone(), LEASE).await,
        Ok(Ok(()))
    );
    let held = granted(&mut lapsed, tallies(), b"j").await;
    cluster.lapse().await;
    assert_eq!(other.renew(LEASE).await, Ok(Err(Lapsed)));
    granted(&mut other, tallies(), b"k").await;
    let withdrawn = lapsed
        .advertise(tallies(), 1, any.clone(), Duration::ZERO)
        .await;
    assert_eq!(withdrawn, Err(NoReply));
    assert_eq!(lapsed.claim(tallies(), b"j").await, Err(NoReply));
    assert_eq!(lapsed.release(tallies(), b"k", held).await, Ok(()));
    assert_eq!(
        lapsed.locate(tallies(), 1, b"k").await,
        Ok(Some(other.peer()))
    );
    assert_eq!(lapsed.locate(tallies(), 1, b"j").await, Ok(None));
    assert_eq!(
        lapsed.advertise(tallies(), 1, any, LEASE).await,
        Err(NoReply)
    );
    assert_eq!(lapsed.renew(LEASE).await, Ok(Err(Lapsed)));
    assert_eq!(lapsed.renew(LEASE).await, Ok(Ok(())));
}

/// Ending a lease that already ended, as a drained silo does after an
/// operator revoked it, succeeds.
pub async fn ending_a_lease_already_gone_succeeds<H: DirectoryHarness>(mut cluster: H) {
    let mut left = cluster.open(1).await;
    cluster.lapse().await;
    assert_eq!(left.leave().await, Ok(()));
    assert_eq!(left.leave().await, Ok(()));
}

/// A silo started again under its name supersedes its earlier
/// incarnation: what that one held is free, and it can claim nothing more.
pub async fn restarted_silos_supersede_their_earlier_incarnation<H: DirectoryHarness>(
    mut cluster: H,
) {
    let mut earlier = cluster.open(1).await;
    assert_eq!(
        earlier
            .advertise(tallies(), 1, Eligible::AnyKey, LEASE)
            .await,
        Ok(Ok(()))
    );
    granted(&mut earlier, tallies(), b"k").await;
    let later = cluster.open(1).await;
    let mut other = cluster.open(2).await;
    granted(&mut other, tallies(), b"k").await;
    assert_eq!(earlier.claim(tallies(), b"j").await, Err(NoReply));
    assert_eq!(other.locate(tallies(), 1, b"other").await, Ok(None));
    assert_ne!(
        earlier.peer(),
        later.peer(),
        "incarnations must be told apart"
    );
}

/// A silo keeps its claims for its lease and renewal period, at least,
/// from when it asked for its last renewal that the directory confirmed:
/// a silo fenced for want of renewals counts on them until then. When the
/// directory lets them go later is its own.
pub async fn claims_outlive_the_last_renewal<H: DirectoryHarness>(mut cluster: H) {
    let lease = Duration::from_secs(2);
    let renew_every = Duration::from_secs(1);
    let mut left = cluster.open_renewing(1, lease, renew_every).await;
    let mut right = cluster.open(2).await;
    granted(&mut left, tallies(), b"k").await;
    let clock = cluster.binding();
    clock.sleep(renew_every).await;
    let asked = clock.now();
    assert_eq!(left.renew(lease).await, Ok(Ok(())));
    let lapse = asked + lease + renew_every;
    while clock.now() < lapse {
        let taken = right.claim(tallies(), b"k").await;
        if matches!(taken, Ok(Ok(_))) {
            let early = lapse.saturating_sub(clock.now());
            assert!(early.is_zero(), "the claims lapsed {early:?} early");
            return;
        }
        assert_eq!(taken, Ok(Err(Claimed(left.peer()))));
        clock.sleep(renew_every / 20).await;
    }
}

/// A second silo with the identity and seed of one that runs is refused:
/// two silos never share a lease, and the first keeps what it holds.
pub async fn silos_with_an_identity_already_present_are_refused<H: DirectoryHarness>(
    mut cluster: H,
) {
    let mut first = cluster.open(1).await;
    granted(&mut first, tallies(), b"k").await;
    assert!(
        cluster.reopen(1).await.is_none(),
        "a second silo joined with the identity of the first"
    );
    assert_eq!(first.renew(LEASE).await, Ok(Ok(())));
    let mut other = cluster.open(2).await;
    assert_eq!(
        other.claim(tallies(), b"k").await,
        Ok(Err(Claimed(first.peer())))
    );
    let leases = cluster.leases().await;
    assert!(leases.is_none_or(|leases| leases == 2), "{leases:?} leases");
}

/// Expands `$tests!` with the scenarios of
/// [`directory`](crate::directory) that every
/// directory runs, for a backend to wrap each in a test.
#[macro_export]
macro_rules! directory_scenarios {
    ($tests:ident) => {
        $tests!(
            claims_are_exclusive_until_released,
            releases_give_back_only_the_claim_they_name,
            claims_of_other_interfaces_do_not_collide,
            lookups_prefer_holders_then_current_versions,
            advertisements_honour_keys_and_withdrawals,
            claims_fail_until_a_lapsed_lease_is_reported,
            advertisements_are_not_taken_under_a_lapsed_lease,
            lapsed_silos_cannot_reclaim_what_they_held,
            ended_leases_leave_nothing_behind,
            renewals_of_a_held_lease_succeed,
            ended_leases_free_their_grains,
            ending_a_lease_already_gone_succeeds,
            left_silos_are_refused,
            left_silos_only_release_and_look_up,
            left_silos_stay_gone_when_their_identity_returns,
            lapsed_silos_only_release_and_look_up,
            restarted_silos_supersede_their_earlier_incarnation,
            claims_outlive_the_last_renewal,
            silos_with_an_identity_already_present_are_refused
        );
    };
}

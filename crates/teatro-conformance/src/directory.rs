//! Scenarios for a [`DirectoryApi`] backend.
//!
//! A backend implements [`DirectoryHarness`] for a cluster of its own, and
//! has each scenario run on a fresh one. The scenarios are listed in
//! [`directory_scenarios!`](crate::directory_scenarios) and
//! [`directory_sharing_scenarios!`](crate::directory_sharing_scenarios), which
//! hand them to a macro of the backend's that wraps each in a test:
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
//! teatro_conformance::directory_sharing_scenarios!(contract);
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

use futures_util::future::join;
use teatro::NoReply;
use teatro::runtime::Fingerprint;
use teatro::system::ClaimNumber;
use teatro::system::Claimed;
use teatro::system::Eligible;
use teatro::system::Hosting;
use teatro::system::Located;
use teatro::system::Sharing;
use teatro::system::Superseded;
use teatro::system::Term;
use teatro_silo::Binding;

/// What renewals of the scenarios last: long enough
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
    ) -> impl Future<Output = Result<Result<Term, Superseded>, NoReply>>;

    /// Ask [`Leave`](teatro::system::Leave).
    fn leave(&mut self) -> impl Future<Output = Result<(), NoReply>>;

    /// Ask [`Advertise`](teatro::system::Advertise) for `eligible` grains
    /// of `interface` at `version`, as `hosting`, saying `sharing`.
    fn advertise_sharing(
        &mut self,
        interface: Fingerprint,
        version: u16,
        eligible: Eligible<Vec<u8>>,
        hosting: Hosting,
        sharing: Sharing,
    ) -> impl Future<Output = Result<(), NoReply>>;

    /// [Advertise](Self::advertise_sharing) as a silo does grains that one
    /// silo at a time serves ([`Sharing::One`]).
    fn advertise(
        &mut self,
        interface: Fingerprint,
        version: u16,
        eligible: Eligible<Vec<u8>>,
        hosting: Hosting,
    ) -> impl Future<Output = Result<(), NoReply>> {
        self.advertise_sharing(interface, version, eligible, hosting, Sharing::One)
    }

    /// [Advertise](Self::advertise_sharing) as a silo does grains that each
    /// of several serves by itself ([`Sharing::Each`]).
    fn advertise_each(
        &mut self,
        interface: Fingerprint,
        version: u16,
        eligible: Eligible<Vec<u8>>,
        hosting: Hosting,
    ) -> impl Future<Output = Result<(), NoReply>> {
        self.advertise_sharing(interface, version, eligible, hosting, Sharing::Each)
    }

    /// Ask [`Claim`](teatro::system::Claim) for grain `key` of `interface`,
    /// as the silo's claim `number`.
    fn claim(
        &mut self,
        interface: Fingerprint,
        key: &[u8],
        number: ClaimNumber,
    ) -> impl Future<Output = Result<Result<(), Claimed<Self::Peer>>, NoReply>>;

    /// Ask [`Release`](teatro::system::Release) of grain `key` of
    /// `interface`, up to claim `number`.
    fn release(
        &mut self,
        interface: Fingerprint,
        key: &[u8],
        number: ClaimNumber,
    ) -> impl Future<Output = Result<(), NoReply>>;

    /// Ask [`Locate`](teatro::system::Locate) for grain `key` of
    /// `interface`, as a caller built against `version`.
    fn locate(
        &mut self,
        interface: Fingerprint,
        version: u16,
        key: &[u8],
    ) -> impl Future<Output = Result<Located<Self::Peer>, NoReply>>;
}

/// The number of a silo's first claim, and of those after it.
const FIRST: ClaimNumber = ClaimNumber(1);
const SECOND: ClaimNumber = ClaimNumber(2);
const THIRD: ClaimNumber = ClaimNumber(3);

fn tallies() -> Fingerprint {
    Fingerprint::from(7)
}

fn meters() -> Fingerprint {
    Fingerprint::from(8)
}

/// A claim holds until its silo releases it; releasing what another silo
/// holds changes nothing, and claiming what one holds already succeeds.
pub async fn claims_are_exclusive_until_released<H: DirectoryHarness>(mut cluster: H) {
    let mut left = cluster.open(1).await;
    let mut right = cluster.open(2).await;
    let key = b"a.b\0*/";
    assert_eq!(left.claim(tallies(), key, FIRST).await, Ok(Ok(())));
    assert_eq!(
        right.claim(tallies(), key, FIRST).await,
        Ok(Err(Claimed(left.peer())))
    );
    assert_eq!(left.claim(tallies(), key, FIRST).await, Ok(Ok(())));
    assert_eq!(right.release(tallies(), key, FIRST).await, Ok(()));
    assert_eq!(
        right.claim(tallies(), key, FIRST).await,
        Ok(Err(Claimed(left.peer())))
    );
    assert_eq!(left.release(tallies(), key, FIRST).await, Ok(()));
    assert_eq!(right.claim(tallies(), key, FIRST).await, Ok(Ok(())));
    assert_eq!(
        left.locate(tallies(), 1, key).await,
        Ok(Located::At(right.peer()))
    );
    assert_eq!(left.claim(tallies(), b"", FIRST).await, Ok(Ok(())));
}

/// A release gives back the claims of its silo up to the number it names, so
/// one that comes late leaves a later claim alone, and one covers every claim
/// asked for before it, whatever became of their answers. It is answered
/// either way.
pub async fn releases_give_back_the_claims_up_to_theirs<H: DirectoryHarness>(mut cluster: H) {
    let mut left = cluster.open(1).await;
    let mut right = cluster.open(2).await;
    let refused = Ok(Err(Claimed(left.peer())));
    for (key, released) in [(b"j", SECOND), (b"k", THIRD)] {
        assert_eq!(left.claim(tallies(), key, FIRST).await, Ok(Ok(())));
        assert_eq!(left.claim(tallies(), key, SECOND).await, Ok(Ok(())));
        assert_eq!(left.release(tallies(), key, FIRST).await, Ok(()));
        assert_eq!(right.claim(tallies(), key, FIRST).await, refused);
        let located = right.locate(tallies(), 1, key).await;
        assert_eq!(located, Ok(Located::At(left.peer())));
        assert_eq!(left.release(tallies(), key, released).await, Ok(()));
        assert_eq!(right.claim(tallies(), key, FIRST).await, Ok(Ok(())));
        assert_eq!(left.release(tallies(), key, THIRD).await, Ok(()));
        let located = left.locate(tallies(), 1, key).await;
        assert_eq!(located, Ok(Located::At(right.peer())));
    }
}

/// A claim that arrives after a later one of the same silo is granted, and
/// leaves the later one in place.
pub async fn claims_that_arrive_late_leave_later_ones<H: DirectoryHarness>(mut cluster: H) {
    let mut left = cluster.open(1).await;
    let mut right = cluster.open(2).await;
    assert_eq!(left.claim(tallies(), b"k", SECOND).await, Ok(Ok(())));
    assert_eq!(left.claim(tallies(), b"k", FIRST).await, Ok(Ok(())));
    assert_eq!(left.release(tallies(), b"k", FIRST).await, Ok(()));
    assert_eq!(
        right.claim(tallies(), b"k", FIRST).await,
        Ok(Err(Claimed(left.peer())))
    );
    assert_eq!(left.release(tallies(), b"k", SECOND).await, Ok(()));
    assert_eq!(right.claim(tallies(), b"k", FIRST).await, Ok(Ok(())));
}

/// A silo that starts again counts its claims from the beginning, so a
/// release of its former run, however high its number, leaves them alone.
pub async fn releases_of_a_former_run_change_nothing<H: DirectoryHarness>(mut cluster: H) {
    let mut former = cluster.open(1).await;
    assert_eq!(former.claim(tallies(), b"k", THIRD).await, Ok(Ok(())));
    let mut later = cluster.open(1).await;
    let mut other = cluster.open(2).await;
    assert_eq!(later.claim(tallies(), b"k", FIRST).await, Ok(Ok(())));
    assert_eq!(former.release(tallies(), b"k", THIRD).await, Ok(()));
    assert_eq!(
        other.claim(tallies(), b"k", FIRST).await,
        Ok(Err(Claimed(later.peer())))
    );
}

/// Equal keys of different interfaces are different grains.
pub async fn claims_of_other_interfaces_do_not_collide<H: DirectoryHarness>(mut cluster: H) {
    let mut left = cluster.open(1).await;
    let mut right = cluster.open(2).await;
    assert_eq!(left.claim(tallies(), b"k", FIRST).await, Ok(Ok(())));
    assert_eq!(right.claim(meters(), b"k", FIRST).await, Ok(Ok(())));
    assert_eq!(
        right.locate(tallies(), 1, b"k").await,
        Ok(Located::At(left.peer()))
    );
    assert_eq!(
        left.locate(meters(), 1, b"k").await,
        Ok(Located::At(right.peer()))
    );
}

/// A lookup answers the silo holding the grain; else one advertising it
/// at the caller's version or above; else any advertising it; else none.
pub async fn lookups_prefer_holders_then_current_versions<H: DirectoryHarness>(mut cluster: H) {
    let mut left = cluster.open(1).await;
    let mut right = cluster.open(2).await;
    assert_eq!(left.locate(tallies(), 1, b"k").await, Ok(Located::Nowhere));
    let any = Eligible::AnyKey;
    assert_eq!(
        left.advertise(tallies(), 2, any.clone(), Hosting::Open)
            .await,
        Ok(())
    );
    assert_eq!(
        right.advertise(tallies(), 1, any, Hosting::Open).await,
        Ok(())
    );
    for _ in 0..16 {
        assert_eq!(
            right.locate(tallies(), 2, b"k").await,
            Ok(Located::At(left.peer()))
        );
        assert!(matches!(
            left.locate(tallies(), 3, b"k").await,
            Ok(Located::At(_))
        ));
        let anyone = left.locate(tallies(), 1, b"k").await;
        assert!(
            anyone == Ok(Located::At(left.peer())) || anyone == Ok(Located::At(right.peer())),
            "{anyone:?}"
        );
    }
    assert_eq!(right.claim(tallies(), b"k", FIRST).await, Ok(Ok(())));
    for _ in 0..16 {
        assert_eq!(
            left.locate(tallies(), 2, b"k").await,
            Ok(Located::At(right.peer()))
        );
    }
}

/// An advertisement for one key covers that key only, until the silo
/// withdraws it.
pub async fn advertisements_honour_keys_and_withdrawals<H: DirectoryHarness>(mut cluster: H) {
    let mut left = cluster.open(1).await;
    let only = Eligible::Key(b"mine".to_vec());
    assert_eq!(
        left.advertise(tallies(), 1, only.clone(), Hosting::Open)
            .await,
        Ok(())
    );
    assert_eq!(
        left.locate(tallies(), 1, b"mine").await,
        Ok(Located::At(left.peer()))
    );
    assert_eq!(
        left.locate(tallies(), 1, b"yours").await,
        Ok(Located::Nowhere)
    );
    assert_eq!(
        left.locate(meters(), 1, b"mine").await,
        Ok(Located::Nowhere)
    );
    assert_eq!(
        left.advertise(tallies(), 1, only, Hosting::Withdrawn).await,
        Ok(())
    );
    assert_eq!(
        left.locate(tallies(), 1, b"mine").await,
        Ok(Located::Nowhere)
    );
}

/// A silo that drains is told of from the answer to its advertisement on, in
/// place of being named, until it withdraws that or leaves.
pub async fn draining_silos_are_told_of_until_they_are_gone<H: DirectoryHarness>(mut cluster: H) {
    let mut left = cluster.open(1).await;
    let mut right = cluster.open(2).await;
    let any = Eligible::AnyKey;
    for hosting in [Hosting::Open, Hosting::Draining] {
        let advertised = left.advertise(tallies(), 1, any.clone(), hosting).await;
        assert_eq!(advertised, Ok(()));
    }
    let drains = right.advertise(tallies(), 1, any.clone(), Hosting::Draining);
    assert_eq!(drains.await, Ok(()));
    for version in [1, 2] {
        let located = right.locate(tallies(), version, b"k").await;
        assert_eq!(located, Ok(Located::Draining));
    }
    let located = right.locate(meters(), 1, b"k").await;
    assert_eq!(located, Ok(Located::Nowhere));
    let withdrawn = right.advertise(tallies(), 1, any, Hosting::Withdrawn).await;
    assert_eq!(withdrawn, Ok(()));
    let located = right.locate(tallies(), 1, b"k").await;
    assert_eq!(located, Ok(Located::Draining));
    assert_eq!(left.leave().await, Ok(()));
    let located = right.locate(tallies(), 1, b"k").await;
    assert_eq!(located, Ok(Located::Nowhere));
}

/// A lookup made while a silo turns from hosting to draining finds it as one
/// or the other, however the two meet, and never finds nothing.
pub async fn lookups_never_miss_a_silo_that_starts_to_drain<H: DirectoryHarness>(mut cluster: H) {
    let mut left = cluster.open(1).await;
    let mut right = cluster.open(2).await;
    let any = Eligible::AnyKey;
    let opened = left
        .advertise(tallies(), 1, any.clone(), Hosting::Open)
        .await;
    assert_eq!(opened, Ok(()));
    for hosting in [Hosting::Draining, Hosting::Open].repeat(32) {
        let turning = left.advertise(tallies(), 1, any.clone(), hosting);
        let looking = async {
            let mut found = Vec::new();
            for _ in 0..4 {
                found.push(right.locate(tallies(), 1, b"k").await);
            }
            found
        };
        let (turned, found) = join(turning, looking).await;
        assert_eq!(turned, Ok(()));
        assert!(!found.contains(&Ok(Located::Nowhere)), "{found:?}");
    }
}

/// A silo that holds the grain, or else one that may host it, whatever its
/// version, is named over those that drain, and a silo that drains may hold
/// the grain still.
pub async fn lookups_name_any_host_over_draining_silos<H: DirectoryHarness>(mut cluster: H) {
    let mut left = cluster.open(1).await;
    let mut right = cluster.open(2).await;
    let any = Eligible::AnyKey;
    let drains = left.advertise(tallies(), 2, any.clone(), Hosting::Draining);
    assert_eq!(drains.await, Ok(()));
    assert_eq!(left.claim(tallies(), b"k", FIRST).await, Ok(Ok(())));
    let located = right.locate(tallies(), 1, b"k").await;
    assert_eq!(located, Ok(Located::At(left.peer())));
    let located = right.locate(tallies(), 1, b"j").await;
    assert_eq!(located, Ok(Located::Draining));
    assert_eq!(right.claim(tallies(), b"j", FIRST).await, Ok(Ok(())));
    let located = left.locate(tallies(), 1, b"j").await;
    assert_eq!(located, Ok(Located::At(right.peer())));
    let open = right.advertise(tallies(), 1, any, Hosting::Open).await;
    assert_eq!(open, Ok(()));
    for _ in 0..16 {
        let located = left.locate(tallies(), 2, b"i").await;
        assert_eq!(located, Ok(Located::At(right.peer())));
    }
    let located = right.locate(tallies(), 1, b"k").await;
    assert_eq!(located, Ok(Located::At(left.peer())));
}

/// A silo that drains one key of an interface says nothing of the others, nor
/// of what else it advertises.
pub async fn draining_one_key_leaves_the_others<H: DirectoryHarness>(mut cluster: H) {
    let mut left = cluster.open(1).await;
    let keys = [b"mine", b"kept"];
    for key in keys {
        let only = Eligible::Key(key.to_vec());
        let opened = left.advertise(tallies(), 1, only, Hosting::Open).await;
        assert_eq!(opened, Ok(()));
    }
    let only = Eligible::Key(b"mine".to_vec());
    let drains = left.advertise(tallies(), 1, only, Hosting::Draining).await;
    assert_eq!(drains, Ok(()));
    let named = Located::At(left.peer());
    for (key, expected) in [
        (&b"mine"[..], Located::Draining),
        (b"kept", named),
        (b"yours", Located::Nowhere),
    ] {
        assert_eq!(left.locate(tallies(), 1, key).await, Ok(expected));
    }
}

/// Once a silo's lease ended behind its back, its claims fail until a
/// renewal answers another [`Term`]; what it claimed before is gone, so another
/// silo may take it.
pub async fn claims_fail_until_a_lapsed_lease_is_reported<H: DirectoryHarness>(mut cluster: H) {
    let mut left = cluster.open(1).await;
    let mut right = cluster.open(2).await;
    assert_eq!(left.claim(tallies(), b"k", FIRST).await, Ok(Ok(())));
    cluster.lapse().await;
    assert_eq!(left.claim(tallies(), b"j", FIRST).await, Err(NoReply));
    relapsed(&mut left, Term::OPENING).await;
    assert_eq!(left.claim(tallies(), b"j", FIRST).await, Ok(Ok(())));
    relapsed(&mut right, Term::OPENING).await;
    assert_eq!(right.claim(tallies(), b"k", FIRST).await, Ok(Ok(())));
    assert_eq!(
        left.claim(tallies(), b"k", FIRST).await,
        Ok(Err(Claimed(right.peer())))
    );
}

/// Once a silo's lease lapsed, its advertisements get no reply, and start
/// no new lease: only a renewal grants another.
pub async fn advertisements_are_not_taken_under_a_lapsed_lease<H: DirectoryHarness>(
    mut cluster: H,
) {
    let mut left = cluster.open(1).await;
    let any = Eligible::AnyKey;
    assert_eq!(
        left.advertise(tallies(), 1, any.clone(), Hosting::Open)
            .await,
        Ok(())
    );
    cluster.lapse().await;
    assert_eq!(
        left.advertise(tallies(), 1, any.clone(), Hosting::Open)
            .await,
        Err(NoReply)
    );
    relapsed(&mut left, Term::OPENING).await;
    assert_eq!(
        left.advertise(tallies(), 1, any, Hosting::Open).await,
        Ok(())
    );
}

/// What a silo claimed before its lease lapsed belongs to nobody, itself
/// included: it cannot claim it again until a renewal answers another
/// [`Term`].
pub async fn lapsed_silos_cannot_reclaim_what_they_held<H: DirectoryHarness>(mut cluster: H) {
    let mut left = cluster.open(1).await;
    assert_eq!(left.claim(tallies(), b"k", FIRST).await, Ok(Ok(())));
    cluster.lapse().await;
    assert_eq!(left.claim(tallies(), b"k", FIRST).await, Err(NoReply));
    relapsed(&mut left, Term::OPENING).await;
    assert_eq!(left.claim(tallies(), b"k", FIRST).await, Ok(Ok(())));
}

/// Every renewal after a lapse names the lease granted since, not only the
/// first one, whose answer the silo may have missed; and each lapse brings a
/// term of its own, one before any renewal included.
pub async fn each_lapse_brings_a_term_that_renewals_repeat<H: DirectoryHarness>(mut cluster: H) {
    let mut left = cluster.open(1).await;
    let mut right = cluster.open(2).await;
    assert_eq!(left.renew(LEASE).await, Ok(Ok(Term::OPENING)));
    cluster.lapse().await;
    let first = relapsed(&mut left, Term::OPENING).await;
    relapsed(&mut right, Term::OPENING).await;
    assert_eq!(left.claim(tallies(), b"k", FIRST).await, Ok(Ok(())));
    assert_eq!(left.renew(LEASE).await, Ok(Ok(first)));
    cluster.lapse().await;
    let second = relapsed(&mut left, first).await;
    assert_ne!(second, Term::OPENING, "the opening lease came back");
    assert_eq!(left.claim(tallies(), b"k", FIRST).await, Ok(Ok(())));
}

/// Renew `silo`, whose lease of term `before` lapsed, twice: both answers
/// name the same other lease, handed back.
async fn relapsed(silo: &mut impl DirectoryMember, before: Term) -> Term {
    let renewed = silo.renew(LEASE).await;
    assert_ne!(renewed, Err(NoReply), "the silo got no other lease");
    assert_ne!(renewed, Ok(Err(Superseded)), "no other silo has its name");
    assert_ne!(renewed, Ok(Ok(before)), "the lapse went untold");
    assert_eq!(silo.renew(LEASE).await, renewed);
    renewed.ok().and_then(Result::ok).unwrap_or(before)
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

/// Renewals of the lease a silo opened the directory with say it is that one.
pub async fn renewals_of_a_held_lease_succeed<H: DirectoryHarness>(mut cluster: H) {
    let mut left = cluster.open(1).await;
    for _ in 0..3 {
        assert_eq!(left.renew(LEASE).await, Ok(Ok(Term::OPENING)));
    }
}

/// A silo that ends its lease, as a drained one does, lets go of what it
/// claimed and advertised.
pub async fn ended_leases_free_their_grains<H: DirectoryHarness>(mut cluster: H) {
    let mut left = cluster.open(1).await;
    let mut right = cluster.open(2).await;
    assert_eq!(
        left.advertise(tallies(), 1, Eligible::AnyKey, Hosting::Open)
            .await,
        Ok(())
    );
    assert_eq!(left.claim(tallies(), b"k", FIRST).await, Ok(Ok(())));
    assert_eq!(left.leave().await, Ok(()));
    assert_eq!(right.claim(tallies(), b"k", FIRST).await, Ok(Ok(())));
    assert_eq!(
        right.locate(tallies(), 1, b"other").await,
        Ok(Located::Nowhere)
    );
}

/// A silo that left is gone for good: renewing, advertising and claiming
/// fail, rather than bringing it back.
pub async fn left_silos_are_refused<H: DirectoryHarness>(mut cluster: H) {
    let mut left = cluster.open(1).await;
    assert_eq!(left.leave().await, Ok(()));
    assert_eq!(left.renew(LEASE).await, Err(NoReply));
    let advertised = left
        .advertise(tallies(), 1, Eligible::AnyKey, Hosting::Open)
        .await;
    assert_eq!(advertised, Err(NoReply));
    assert_eq!(left.claim(tallies(), b"k", FIRST).await, Err(NoReply));
    assert_eq!(left.renew(LEASE).await, Err(NoReply));
    let mut other = cluster.open(2).await;
    assert_eq!(other.locate(tallies(), 1, b"k").await, Ok(Located::Nowhere));
}

/// A silo that left stays gone when its identity comes back: whether the
/// backend refuses or admits the silo that brings it, the first is still
/// refused.
pub async fn left_silos_stay_gone_when_their_identity_returns<H: DirectoryHarness>(mut cluster: H) {
    let mut first = cluster.open(1).await;
    assert_eq!(first.leave().await, Ok(()));
    let _second = cluster.reopen(1).await;
    assert_eq!(first.renew(LEASE).await, Err(NoReply));
    let advertised = first
        .advertise(tallies(), 1, Eligible::AnyKey, Hosting::Open)
        .await;
    assert_eq!(advertised, Err(NoReply));
    assert_eq!(first.claim(tallies(), b"k", FIRST).await, Err(NoReply));
}

/// A silo that left may still release and look grains up, but advertises
/// nothing again, not even a withdrawal: its advertisements went with it.
pub async fn left_silos_only_release_and_look_up<H: DirectoryHarness>(mut cluster: H) {
    let mut left = cluster.open(1).await;
    let mut other = cluster.open(2).await;
    for member in [&mut left, &mut other] {
        let advertised = member
            .advertise(tallies(), 1, Eligible::AnyKey, Hosting::Open)
            .await;
        assert_eq!(advertised, Ok(()));
    }
    assert_eq!(left.claim(tallies(), b"k", FIRST).await, Ok(Ok(())));
    assert_eq!(left.leave().await, Ok(()));
    let withdrawn = left
        .advertise(tallies(), 1, Eligible::AnyKey, Hosting::Withdrawn)
        .await;
    assert_eq!(withdrawn, Err(NoReply));
    assert_eq!(left.release(tallies(), b"k", FIRST).await, Ok(()));
    assert_eq!(
        left.locate(tallies(), 1, b"k").await,
        Ok(Located::At(other.peer()))
    );
}

/// A silo whose lease lapsed behind its back may still release and look
/// grains up, but its advertisements and claims get no reply,
/// withdrawals included: its advertisements went with the lease. Its first
/// renewal grants another lease.
pub async fn lapsed_silos_only_release_and_look_up<H: DirectoryHarness>(mut cluster: H) {
    let mut lapsed = cluster.open(1).await;
    let mut other = cluster.open(2).await;
    let any = Eligible::AnyKey;
    assert_eq!(
        lapsed
            .advertise(tallies(), 1, any.clone(), Hosting::Open)
            .await,
        Ok(())
    );
    assert_eq!(lapsed.claim(tallies(), b"j", FIRST).await, Ok(Ok(())));
    cluster.lapse().await;
    relapsed(&mut other, Term::OPENING).await;
    assert_eq!(other.claim(tallies(), b"k", FIRST).await, Ok(Ok(())));
    let withdrawn = lapsed
        .advertise(tallies(), 1, any.clone(), Hosting::Withdrawn)
        .await;
    assert_eq!(withdrawn, Err(NoReply));
    assert_eq!(lapsed.claim(tallies(), b"j", FIRST).await, Err(NoReply));
    assert_eq!(lapsed.release(tallies(), b"k", FIRST).await, Ok(()));
    assert_eq!(
        lapsed.locate(tallies(), 1, b"k").await,
        Ok(Located::At(other.peer()))
    );
    assert_eq!(
        lapsed.locate(tallies(), 1, b"j").await,
        Ok(Located::Nowhere)
    );
    assert_eq!(
        lapsed.advertise(tallies(), 1, any, Hosting::Open).await,
        Err(NoReply)
    );
    relapsed(&mut lapsed, Term::OPENING).await;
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
            .advertise(tallies(), 1, Eligible::AnyKey, Hosting::Open)
            .await,
        Ok(())
    );
    assert_eq!(earlier.claim(tallies(), b"k", FIRST).await, Ok(Ok(())));
    let later = cluster.open(1).await;
    let mut other = cluster.open(2).await;
    assert_eq!(other.claim(tallies(), b"k", FIRST).await, Ok(Ok(())));
    assert_eq!(earlier.claim(tallies(), b"j", FIRST).await, Err(NoReply));
    assert_eq!(
        other.locate(tallies(), 1, b"other").await,
        Ok(Located::Nowhere)
    );
    assert_ne!(
        earlier.peer(),
        later.peer(),
        "incarnations must be told apart"
    );
}

/// A run of a silo that a later one superseded is told so by every renewal,
/// and takes nothing from the later one. It may come back once that left.
pub async fn superseded_silos_are_told_until_the_later_run_left<H: DirectoryHarness>(
    mut cluster: H,
) {
    let mut earlier = cluster.open(1).await;
    let mut later = cluster.open(1).await;
    let mut other = cluster.open(2).await;
    assert_eq!(later.claim(tallies(), b"k", FIRST).await, Ok(Ok(())));
    for _ in 0..2 {
        assert_eq!(earlier.renew(LEASE).await, Ok(Err(Superseded)));
        assert_eq!(earlier.claim(tallies(), b"j", FIRST).await, Err(NoReply));
        assert_leases(&mut cluster, 2).await;
        assert_eq!(later.renew(LEASE).await, Ok(Ok(Term::OPENING)));
        assert_eq!(
            other.claim(tallies(), b"k", FIRST).await,
            Ok(Err(Claimed(later.peer())))
        );
    }
    assert_eq!(later.leave().await, Ok(()));
    relapsed(&mut earlier, Term::OPENING).await;
    assert_eq!(earlier.claim(tallies(), b"k", FIRST).await, Ok(Ok(())));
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
    assert_eq!(left.claim(tallies(), b"k", FIRST).await, Ok(Ok(())));
    let clock = cluster.binding();
    clock.sleep(renew_every).await;
    let asked = clock.now();
    assert_eq!(left.renew(lease).await, Ok(Ok(Term::OPENING)));
    let lapse = asked + lease + renew_every;
    while clock.now() < lapse {
        let taken = right.claim(tallies(), b"k", FIRST).await;
        if taken == Ok(Ok(())) {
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
    assert_eq!(first.claim(tallies(), b"k", FIRST).await, Ok(Ok(())));
    assert!(
        cluster.reopen(1).await.is_none(),
        "a second silo joined with the identity of the first"
    );
    assert_eq!(first.renew(LEASE).await, Ok(Ok(Term::OPENING)));
    let mut other = cluster.open(2).await;
    assert_eq!(
        other.claim(tallies(), b"k", FIRST).await,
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
            releases_give_back_the_claims_up_to_theirs,
            claims_that_arrive_late_leave_later_ones,
            releases_of_a_former_run_change_nothing,
            claims_of_other_interfaces_do_not_collide,
            lookups_prefer_holders_then_current_versions,
            advertisements_honour_keys_and_withdrawals,
            draining_silos_are_told_of_until_they_are_gone,
            lookups_never_miss_a_silo_that_starts_to_drain,
            lookups_name_any_host_over_draining_silos,
            draining_one_key_leaves_the_others,
            claims_fail_until_a_lapsed_lease_is_reported,
            advertisements_are_not_taken_under_a_lapsed_lease,
            lapsed_silos_cannot_reclaim_what_they_held,
            each_lapse_brings_a_term_that_renewals_repeat,
            ended_leases_leave_nothing_behind,
            renewals_of_a_held_lease_succeed,
            ended_leases_free_their_grains,
            ending_a_lease_already_gone_succeeds,
            left_silos_are_refused,
            left_silos_only_release_and_look_up,
            left_silos_stay_gone_when_their_identity_returns,
            lapsed_silos_only_release_and_look_up,
            restarted_silos_supersede_their_earlier_incarnation,
            superseded_silos_are_told_until_the_later_run_left,
            claims_outlive_the_last_renewal,
            silos_with_an_identity_already_present_are_refused
        );
    };
}

/// Whether `located` names exactly `silos`, each once, in any order.
fn assert_among<P: fmt::Debug + PartialEq>(located: &Result<Located<P>, NoReply>, silos: &[P]) {
    let among = matches!(
        located,
        Ok(Located::Among(named))
            if named.len() == silos.len() && silos.iter().all(|silo| named.contains(silo))
    );
    assert!(among, "{located:?} is not the set of {silos:?}");
}

/// Every silo that advertises a key as [`Sharing::Each`] is named, each once,
/// also one that advertises both the key and any key.
///
/// Fails when a directory draws one of them, names a silo once for each of
/// its advertisements, or keeps only those of one kind.
pub async fn lookups_name_every_silo_that_serves_a_key_by_itself<H: DirectoryHarness>(
    mut cluster: H,
) {
    let mut left = cluster.open(1).await;
    let mut right = cluster.open(2).await;
    let mut third = cluster.open(3).await;
    let key = || Eligible::Key(b"k".to_vec());
    let advertised = left.advertise_each(tallies(), 1, Eligible::AnyKey, Hosting::Open);
    assert_eq!(advertised.await, Ok(()));
    for (silo, eligible) in [
        (&mut left, key()),
        (&mut right, key()),
        (&mut third, Eligible::AnyKey),
    ] {
        let advertised = silo.advertise_each(tallies(), 1, eligible, Hosting::Open);
        assert_eq!(advertised.await, Ok(()));
    }
    let all = [left.peer(), right.peer(), third.peer()];
    assert_among(&left.locate(tallies(), 1, b"k").await, &all);
    let any = [left.peer(), third.peer()];
    assert_among(&left.locate(tallies(), 1, b"other").await, &any);
    assert_eq!(
        left.locate(meters(), 1, b"k").await,
        Ok(Located::Nowhere),
        "an advertisement of one interface served another"
    );
}

/// A silo that drains or withdraws is no longer in the set, nor is one that
/// left, and a set of which all drain is told as draining.
///
/// Fails when a directory keeps any of these in the set, or answers an empty
/// set instead of [`Located::Draining`] or [`Located::Nowhere`].
pub async fn silos_that_stop_serving_a_key_leave_its_set<H: DirectoryHarness>(mut cluster: H) {
    let mut left = cluster.open(1).await;
    let mut right = cluster.open(2).await;
    let both = [left.peer(), right.peer()];
    let only = [left.peer()];
    for silo in [&mut left, &mut right] {
        let advertised = silo.advertise_each(tallies(), 1, Eligible::AnyKey, Hosting::Open);
        assert_eq!(advertised.await, Ok(()));
    }
    for stopping in [Hosting::Draining, Hosting::Withdrawn] {
        assert_among(&left.locate(tallies(), 1, b"k").await, &both);
        let stopped = right.advertise_each(tallies(), 1, Eligible::AnyKey, stopping);
        assert_eq!(stopped.await, Ok(()));
        assert_among(&left.locate(tallies(), 1, b"k").await, &only);
        let back = right.advertise_each(tallies(), 1, Eligible::AnyKey, Hosting::Open);
        assert_eq!(back.await, Ok(()));
    }
    assert_eq!(right.leave().await, Ok(()));
    assert_among(&left.locate(tallies(), 1, b"k").await, &only);
    let draining = left.advertise_each(tallies(), 1, Eligible::AnyKey, Hosting::Draining);
    assert_eq!(draining.await, Ok(()));
    assert_eq!(
        left.locate(tallies(), 1, b"k").await,
        Ok(Located::Draining),
        "a set of draining silos"
    );
    let withdrawn = left.advertise_each(tallies(), 1, Eligible::AnyKey, Hosting::Withdrawn);
    assert_eq!(withdrawn.await, Ok(()));
    assert_eq!(
        left.locate(tallies(), 1, b"k").await,
        Ok(Located::Nowhere),
        "an empty set"
    );
}

/// When advertisers disagree on the sharing, one that says [`Sharing::One`] is
/// named, and so is the holder of a claim, whatever it advertises.
///
/// Fails when a directory answers a set as long as any silo, or every silo
/// but the last, says [`Sharing::Each`], draws among all of them, or names the
/// advertisers of a claimed grain rather than its holder.
pub async fn lookups_name_one_silo_where_not_each_may_serve<H: DirectoryHarness>(mut cluster: H) {
    let mut left = cluster.open(1).await;
    let mut right = cluster.open(2).await;
    let advertised = left.advertise_each(tallies(), 1, Eligible::AnyKey, Hosting::Open);
    assert_eq!(advertised.await, Ok(()));
    let advertised = right.advertise(tallies(), 1, Eligible::AnyKey, Hosting::Open);
    assert_eq!(advertised.await, Ok(()));
    // Backends draw anew for each lookup.
    for _ in 0..16 {
        assert_eq!(
            left.locate(tallies(), 1, b"k").await,
            Ok(Located::At(right.peer()))
        );
    }

    let agreed = right.advertise_each(tallies(), 1, Eligible::AnyKey, Hosting::Open);
    assert_eq!(agreed.await, Ok(()));
    let both = [left.peer(), right.peer()];
    assert_among(&left.locate(tallies(), 1, b"k").await, &both);
    assert_eq!(right.claim(tallies(), b"k", FIRST).await, Ok(Ok(())));
    assert_eq!(
        left.locate(tallies(), 1, b"k").await,
        Ok(Located::At(right.peer()))
    );
    assert_eq!(right.release(tallies(), b"k", FIRST).await, Ok(()));
    assert_among(&left.locate(tallies(), 1, b"k").await, &both);
}

/// The set holds the silos that advertise the caller's version or above, or
/// the older ones when none does, and only those say whether it is a set.
///
/// Fails when a directory puts older silos into a set with newer ones, answers
/// nobody when all are older, or lets the sharing of silos it does not choose
/// decide.
pub async fn sets_of_silos_prefer_current_versions<H: DirectoryHarness>(mut cluster: H) {
    let mut left = cluster.open(1).await;
    let mut right = cluster.open(2).await;
    let mut third = cluster.open(3).await;
    for (silo, version) in [(&mut left, 2), (&mut right, 1), (&mut third, 2)] {
        let advertised = silo.advertise_each(tallies(), version, Eligible::AnyKey, Hosting::Open);
        assert_eq!(advertised.await, Ok(()));
    }
    let all = [left.peer(), right.peer(), third.peer()];
    let newer = [left.peer(), third.peer()];
    assert_among(&left.locate(tallies(), 1, b"k").await, &all);
    assert_among(&left.locate(tallies(), 2, b"k").await, &newer);
    assert_among(&left.locate(tallies(), 3, b"k").await, &all);
    let older = right.advertise(tallies(), 1, Eligible::AnyKey, Hosting::Open);
    assert_eq!(older.await, Ok(()));
    assert_among(&left.locate(tallies(), 2, b"k").await, &newer);
}

/// Expands `$tests!` with the scenarios of [`directory`](crate::directory)
/// about silos that each serve a key, for a backend to wrap each in a test.
#[macro_export]
macro_rules! directory_sharing_scenarios {
    ($tests:ident) => {
        $tests!(
            lookups_name_every_silo_that_serves_a_key_by_itself,
            silos_that_stop_serving_a_key_leave_its_set,
            lookups_name_one_silo_where_not_each_may_serve,
            sets_of_silos_prefer_current_versions
        );
    };
}

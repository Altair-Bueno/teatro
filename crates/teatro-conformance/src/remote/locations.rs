//! Locations a silo remembers, claims and outcomes across silos.

use alloc::vec::Vec;
use core::pin::pin;
use core::time::Duration;

use futures_util::future::Either;
use futures_util::future::join;
use futures_util::future::select;
use teatro::Accepts;
use teatro::CallError;
use teatro::CallInto;
use teatro::GrainId;
use teatro::Message;
use teatro::Refusal;
use teatro::runtime::Fingerprint;
use teatro::system::Claim;
use teatro::system::ClaimNumber;
use teatro::system::Claimed;
use teatro::system::Kind;
use teatro::system::Receive;
use teatro_silo::Binding;
use teatro_silo::Channels as _;
use teatro_silo::Client;
use teatro_silo::ClusterConfig;

use crate::Activations;
use crate::Add;
use crate::CounterApi;
use crate::Get;
use crate::Harness;
use crate::Kit;
use crate::KitClaimsApi;
use crate::KitPeer;
use crate::LEFT;
use crate::LOST;
use crate::Lapse;
use crate::LastReport;
use crate::RIGHT;
use crate::Reported;
use crate::Role;
use crate::Survey;
use crate::Tuning;
use crate::UNREADABLE;
use crate::advertised;
use crate::ask;
use crate::cluster;
use crate::count;
use crate::draining_cluster;
use crate::eventually;
use crate::from_right;
use crate::raw;
use crate::watched_as;

/// Ask the suite's directory, as [`LEFT`], with `msg`.
pub(crate) async fn directory<B, M>(client: &Client<Kit<B>>, msg: M) -> Result<M::Reply, CallError>
where
    B: Binding,
    M: Message<Reply: Send>,
    KitClaimsApi: Accepts<M>,
{
    directory_as(client, LEFT, msg).await
}

/// Ask the suite's directory, as `silo`, with `msg`.
pub(crate) async fn directory_as<B, M>(
    client: &Client<Kit<B>>,
    silo: KitPeer,
    msg: M,
) -> Result<M::Reply, CallError>
where
    B: Binding,
    M: Message<Reply: Send>,
    KitClaimsApi: Accepts<M>,
{
    match client
        .request_local(&GrainId::<KitClaimsApi>::new(silo), msg)
        .await
    {
        Ok(awaiting) => awaiting.reply().await,
        Err(_) => Err(CallError::Refused(Refusal::Other)),
    }
}

/// The key of counter `key`, as the directory knows it.
pub(crate) fn counter_key(key: u32) -> Vec<u8> {
    key.to_le_bytes().to_vec()
}

/// A silo that remembers a grain on a silo no longer holding it sends the
/// request there anyway; that silo forwards it to the holder, which
/// answers the caller directly.
pub async fn stale_locations_are_forwarded<H: Harness>(binding: H::Binding) {
    let idle = Duration::from_millis(20);
    let (left, right) = cluster::<H>(binding.clone(), Role::Host, Role::Host, Some(idle));
    let (left, right) = (&Client::new(&left), &Client::new(&right));
    assert_eq!(ask::<_, CounterApi, _>(right, 11, Add(4)).await, Ok(4));
    assert_eq!(ask::<_, CounterApi, _>(left, 11, Add(1)).await, Ok(5));
    binding.sleep(idle * 10).await;
    let interface = Fingerprint::interface::<CounterApi>();
    let claim = Claim::new(interface, counter_key(11), ClaimNumber(1));
    assert_eq!(directory(left, claim).await, Ok(Ok(())));
    assert_eq!(ask::<_, CounterApi, _>(left, 11, Add(1)).await, Ok(6));
    assert_eq!(count(right, 11).await, Ok(6));
}

/// A silo goes on asking the holder it remembers, although that one hangs
/// and its lease ended, only until the location is too old to be trusted:
/// a later call is answered by a new activation while an earlier one still
/// waits.
pub async fn calls_leave_a_hung_holder_once_its_location_lapsed<H: Harness>(binding: H::Binding) {
    let ttl = Duration::from_millis(200);
    let tuning = Tuning {
        short_location_ttl: Some(ttl),
        ..Tuning::LOOSE
    };
    let (silo, mut to_right, _to_third) = watched_as::<H>(
        binding.clone(),
        Role::Host,
        ClusterConfig::default(),
        tuning,
        (None, None, None, None, None),
    );
    let left = &Client::new(&silo);
    advertised(&binding, left).await;
    let key = 83;
    claim_as(left, RIGHT, key).await;
    let knowing = async {
        let Some((Receive { frame, .. }, receipt)) =
            <H::Binding as Binding>::Channels::recv(&mut to_right).await
        else {
            unreachable!("the silo outlives the scenario");
        };
        let Kind::Call(id) = frame.header.kind else {
            unreachable!("only the call was sent");
        };
        let _sender_gone = <H::Binding as Binding>::Channels::try_send(&receipt, Ok(None));
        let add = Fingerprint::message::<Add>();
        let answer = raw::<CounterApi>(key, add, Kind::Reply(id), 4_u32.to_le_bytes().to_vec());
        from_right(&silo, answer).await;
    };
    let (known, ()) = join(ask::<_, CounterApi, _>(left, key, Add(1)), knowing).await;
    assert_eq!(known, Ok(4));

    // From here on `RIGHT` hangs: the wire takes its frames, and nothing
    // confirms or answers them.
    assert_eq!(directory(left, Lapse(RIGHT)).await, Ok(()));
    let first = pin!(ask::<_, CounterApi, _>(left, key, Add(1)));
    let second = async {
        // Kept, as a receipt dropped would tell the silo the frame is lost.
        let hung = <H::Binding as Binding>::Channels::recv(&mut to_right).await;
        assert!(hung.is_some(), "the first call was not sent to the holder");
        binding.sleep(ttl).await;
        (ask::<_, CounterApi, _>(left, key, Add(1)).await, hung)
    };
    let Either::Right(((added, _hung), first)) = select(first, pin!(second)).await else {
        unreachable!("the first call ended before a later one was answered");
    };
    assert_eq!(added, Ok(1));
    assert_eq!(first.await, Err(CallError::NoReply));
}

/// A silo that is not to forward requests any further drops one whose
/// grain moved on, and tells its hooks.
pub async fn frames_forwarded_too_often_are_reported<H: Harness>(binding: H::Binding) {
    let idle = Duration::from_millis(20);
    let config = ClusterConfig::builder().max_forwards(0).build();
    let (left, right, _running) =
        draining_cluster::<H>(binding.clone(), Role::Host, Role::Host, Some(idle), config);
    let (left, right) = (&Client::new(&left), &Client::new(&right));
    assert_eq!(ask::<_, CounterApi, _>(right, 11, Add(4)).await, Ok(4));
    assert_eq!(ask::<_, CounterApi, _>(left, 11, Add(1)).await, Ok(5));
    binding.sleep(idle * 10).await;
    let interface = Fingerprint::interface::<CounterApi>();
    let claim = Claim::new(interface, counter_key(11), ClaimNumber(1));
    assert_eq!(directory(left, claim).await, Ok(Ok(())));
    assert_eq!(
        ask::<_, CounterApi, _>(left, 11, Add(1)).await,
        Err(CallError::Refused(Refusal::Other))
    );
    assert!(eventually(&binding, || async { count(right, LOST).await == Ok(1) }).await);
}

/// What the suite's directory answers a claim of counter `key` made as
/// `holder`.
pub(crate) async fn claims_as<B: Binding>(
    client: &Client<Kit<B>>,
    holder: KitPeer,
    key: u32,
) -> Result<Result<(), Claimed<KitPeer>>, CallError> {
    claims_of(client, holder, Fingerprint::interface::<CounterApi>(), key).await
}

/// [`claims_as`], of the grain of `interface` with `key`.
pub(crate) async fn claims_of<B: Binding>(
    client: &Client<Kit<B>>,
    holder: KitPeer,
    interface: Fingerprint,
    key: u32,
) -> Result<Result<(), Claimed<KitPeer>>, CallError> {
    let claim = Claim::new(interface, counter_key(key), ClaimNumber(1));
    match client
        .request_local(&GrainId::<KitClaimsApi>::new(holder), claim)
        .await
    {
        Ok(awaiting) => awaiting.reply().await,
        Err(_) => Err(CallError::Refused(Refusal::Other)),
    }
}

/// Claim counter `key` in the suite's directory as `holder`.
pub(crate) async fn claim_as<B: Binding>(client: &Client<Kit<B>>, holder: KitPeer, key: u32) {
    assert_eq!(claims_as(client, holder, key).await, Ok(Ok(())));
}

/// The outcome of a call made with `call_into` to a grain on another silo
/// comes back as a message to the caller.
pub async fn outcomes_cross_silos<H: Harness>(binding: H::Binding) {
    let (left, right) = cluster::<H>(binding.clone(), Role::Host, Role::Host, None);
    let (left, right) = (&Client::new(&left), &Client::new(&right));
    assert_eq!(ask::<_, CounterApi, _>(left, 21, Add(1)).await, Ok(1));
    assert_eq!(ask::<_, CounterApi, _>(right, 22, Add(5)).await, Ok(5));
    assert_eq!(
        ask::<_, CounterApi, _>(left, 21, Survey { other: 22 }).await,
        Ok(())
    );
    assert!(
        eventually(&binding, || async {
            ask::<_, CounterApi, _>(left, 21, LastReport).await == Ok(Some(Ok(5)))
        })
        .await
    );
    assert_eq!(ask::<_, CounterApi, _>(right, 22, Activations).await, Ok(1));
}

/// A call made with `call_into` to a grain that cannot be loaded, on another
/// silo, comes back to the caller as refused: no turn of it ran.
pub async fn calls_into_grains_that_cannot_start_elsewhere_are_refused<H: Harness>(
    binding: H::Binding,
) {
    let (left, right) = cluster::<H>(binding.clone(), Role::Host, Role::Host, None);
    let (left, right) = (&Client::new(&left), &Client::new(&right));
    assert_eq!(ask::<_, CounterApi, _>(left, 23, Add(1)).await, Ok(1));
    claim_as(right, RIGHT, UNREADABLE).await;
    assert_eq!(
        ask::<_, CounterApi, _>(left, 23, Survey { other: UNREADABLE }).await,
        Ok(())
    );
    assert!(
        eventually(&binding, || async {
            ask::<_, CounterApi, _>(left, 23, LastReport).await
                == Ok(Some(Err(CallError::Refused(Refusal::Other))))
        })
        .await
    );
}

/// The outcome of a call made with `call_into` to a grain on the caller's
/// silo reaches the grain it is for on another silo.
pub async fn outcomes_reach_grains_on_other_silos<H: Harness>(binding: H::Binding) {
    let (left, right) = cluster::<H>(binding.clone(), Role::Host, Role::Host, None);
    let (mut left, right) = (Client::new(&left), &Client::new(&right));
    assert_eq!(ask::<_, CounterApi, _>(&left, 25, Add(3)).await, Ok(3));
    assert_eq!(ask::<_, CounterApi, _>(right, 26, Add(1)).await, Ok(1));
    let called = CallInto::<CounterApi, Get, CounterApi, Reported>::call_into(
        &mut left,
        &GrainId::new(25),
        Get,
        &GrainId::new(26),
        25,
    )
    .await;
    assert!(called.is_ok(), "the call was refused");
    assert!(
        eventually(&binding, || async {
            ask::<_, CounterApi, _>(right, 26, LastReport).await == Ok(Some(Ok(3)))
        })
        .await,
        "{:?}",
        ask::<_, CounterApi, _>(right, 26, LastReport).await
    );
    assert_eq!(ask::<_, CounterApi, _>(&left, 26, Activations).await, Ok(1));
}

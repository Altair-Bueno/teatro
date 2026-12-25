//! The directory: which silo each grain lives on.
//!
//! Read this to write a directory: a static table on a microcontroller, MQTT
//! retained messages with last will on an edge, etcd or a SQL table in the
//! cloud. A silo asks its directory, a pinned grain serving [`DirectoryApi`],
//! which silos may host which grains, which silo holds each activation, and
//! which silos are alive. Peers have address type `P`; keys are encoded in
//! buffers of type `B`.
//!
//! A silo takes a lease with [`Renew`], says what it can host with
//! [`Advertise`], takes a grain with [`Claim`], gives it back with
//! [`Release`], finds one with [`Locate`] and ends its lease with [`Leave`]. A
//! silo whose lease lapses is gone, and the directory then publishes
//! [`Presence::Left`] on the topic [`Silos`].
//!
//! What a silo sends, here as a function over any context that reaches the
//! directory:
//!
//! ```
//! use teatro::messaging::CallError;
//! use teatro::placement::LocalOnSilo;
//! use teatro::runtime::Fingerprint;
//! use teatro::system::directory::{Claim, ClaimNumber, Claimed, DirectoryApi};
//!
//! /// Takes a grain for this silo, or names the silo that holds it.
//! pub async fn take<C>(
//!     cx: &mut C,
//!     interface: Fingerprint,
//!     key: Vec<u8>,
//!     number: ClaimNumber,
//! ) -> Result<Option<u32>, CallError>
//! where
//!     C: LocalOnSilo<DirectoryApi<Vec<u8>, u32>, Claim<Vec<u8>, u32>>,
//! {
//!     let claim = Claim::new(interface, key, number);
//!     let mut directory = cx.grain::<DirectoryApi<Vec<u8>, u32>>(());
//!     let holder = directory.claim(claim).await?.err();
//!     Ok(holder.map(|Claimed(peer)| peer))
//! }
//! ```
//!
//! The conformance tests have a directory kept in memory, in
//! `teatro-conformance/src/kit/directory.rs` and `claims.rs`.
//!
//! # Leases
//!
//! A [`Renew`] keeps what the silo claimed and advertised its own for the
//! length of the lease. The silo renews before its lease ends, whether it
//! advertises anything or not, and fences its activations once it could not for
//! a whole lease.
//!
//! The directory answers only once the lease can hold claims and the cluster
//! knows the silo again. Until then it gives no reply.
//!
//! It keeps what the silo claimed for at least the silo's renewal period past
//! the lease, counted from when it renewed it. A silo fenced once its lease
//! went unconfirmed lets its activations serve what they queued until shortly
//! before then, so letting the claims go sooner would let another silo activate
//! a grain the fenced one still serves.
//!
//! # Terms
//!
//! The directory answers the [`Term`] of the lease the silo now holds. When it
//! finds that the lease ended, it grants another one and answers its term. A
//! term other than the last one the silo heard, which is [`Term::OPENING`]
//! before the first answer, tells the silo that its claims are void: it fences
//! its activations at once.
//!
//! The lease a directory was opened with has the term [`Term::OPENING`].
//!
//! - Answer the same term for as long as the same lease holds, and another one
//!   after each lapse, however often a renewal is repeated and whatever became
//!   of the answers before. A silo that missed one then learns of the lapse
//!   from the next.
//! - Take the term from the lease itself, or from what changes along with it. A
//!   renewal that is granted a lease and fails after that leaves nobody to
//!   remember that it did.
//! - Never use one term for two leases while the directory is open. Terms are
//!   only compared for equality. A silo that starts again opens a directory of
//!   its own, whose terms have nothing to do with those before.
//!
//! # A later run of the same name
//!
//! A silo may keep a name across restarts. A silo starting under the name of an
//! earlier one supersedes it: everything the earlier one held is free at once,
//! instead of when its lease runs out, and its claims fail.
//!
//! To the superseded silo, answer [`Superseded`] for as long as the later run
//! holds a lease, and leave that one's place, claims and advertisements alone.
//! No reply would leave the old silo serving until its own lease ran out,
//! though its claims are gone. The silo then fences its activations at once,
//! stays fenced, and goes on renewing until it is answered a term. Once the
//! later run's lease ended, the superseded silo may be granted one again, with
//! another term.
//!
//! # Leaving
//!
//! A [`Leave`] ends the silo's lease for good, as a silo that finished draining
//! does: what it claimed and advertised is free at once. Leaving a lease that
//! already ended succeeds. A silo that left is gone for good: refuse its
//! renewals, advertisements and claims with
//! [`NoReply`](teatro_core::messaging::NoReply). To come back, a silo starts
//! again as a new incarnation, under its name if it has one.
//!
//! # Advertisements
//!
//! An [`Advertise`] replaces the one the silo made before for the same
//! interface and the same [`eligible`](Advertise::eligible) keys, and the silo
//! makes it again with every [`Renew`]. Keep it while the silo renews its lease
//! and advertises again, and drop it once that lease ended.
//!
//! A silo that drains says in one write that it takes no more of these grains
//! and that their senders should wait for the next host
//! ([`Hosting::Draining`]). No [`Locate`] may find neither the advertisement
//! replaced nor the one replacing it, as its sender would give up in mid-drain.
//!
//! A silo whose lease lapsed gets no reply to an advertisement, whatever it
//! says and whichever directory it asks: only a [`Renew`] grants it another
//! lease, and so only its answer tells of one.
//!
//! # Claims
//!
//! [`Claim`] is what guarantees a single activation per virtual grain: it is
//! granted unless another silo already holds the grain.
//!
//! - Keep the claim's [number](ClaimNumber) beside its holder. When the silo
//!   holds the grain already, grant the claim: a higher number replaces the one
//!   kept, and a lower one, as of a claim that arrives late, leaves it.
//! - A former run of the silo, though it had the same address, is another
//!   holder.
//! - Once the silo's lease ended, fail its claims with
//!   [`NoReply`](teatro_core::messaging::NoReply) until a [`Renew`] was granted
//!   another: a claim made meanwhile would hang from a lease that no longer
//!   holds it, so another silo could take the grain while this one believes it
//!   holds it.
//!
//! # Releases
//!
//! A [`Release`] removes the claim of this run of the silo if its number is at
//! most the number it names. Otherwise, as when the silo claimed the grain
//! again since, another silo holds it, or a later run of this one does, it
//! changes nothing and is answered all the same. So a release may be served
//! beside a later claim of the grain, or long after it.
//!
//! A claim that arrives only after the release that names its number is
//! granted, and stands though nothing runs. The silo releases it once more on
//! hearing the answer. If the answer is lost too, or the release itself, the
//! claim stands until the silo was asked for the grain again and released it,
//! as a draining silo does without running the grain, or its lease ends.
//!
//! # Locating
//!
//! [`Locate`] is answered with [`Located::At`] the silo holding the activation.
//! Without one, it depends on the silos advertising the grain as
//! [`Hosting::Open`]: those at the caller's version or above, or the older ones
//! when there are none.
//!
//! - If all of these advertise it as [`Sharing::Each`], answer
//!   [`Located::Among`] with all of them, even when there is only one. A silo
//!   may advertise both one key and any key of an interface: name it once all
//!   the same.
//! - If any says [`Sharing::One`], as all do for most grains and some do during
//!   a rolling update that changes the kind of grain, answer [`Located::At`]
//!   one of those that do, and never one that says [`Sharing::Each`]. How to
//!   choose is the directory's policy: random, hashed, closest to the caller or
//!   least loaded.
//! - When there are none, the answer tells whether a silo advertises the grain
//!   as [`Hosting::Draining`].
//!
//! Answer from one snapshot of the claims and the advertisements, or a silo
//! that starts to drain meanwhile may be seen neither as a host nor as
//! draining.
//!
//! # Presence
//!
//! Each [`Presence`] event carries the revision of the cluster's presence
//! history it came from. Revisions grow with every change, and an event
//! published again (after its publisher failed over, say) keeps its revision.
//!
//! Like the items of any [`Topic`], events may arrive in another order than
//! they were published in. To keep the latest state of each silo, a subscriber
//! remembers, for each silo, the highest revision it handled and drops every
//! event of that silo at or below it. It
//! keeps the revision of silos that left too, or a late
//! [`Joined`](Presence::Joined) would bring them back. It does not compare
//! revisions of different silos, which would drop changes that merely arrived
//! late.

use alloc::vec::Vec;
use core::fmt;
use core::marker::PhantomData;
use core::time::Duration;

use derive_where::derive_where;
use teatro_core::Message;
use teatro_core::SiloOnly;
use teatro_core::runtime::Fingerprint;

use crate::topic::Topic;

/// The cluster as seen from one silo, with peers of address type `P` and keys
/// encoded in buffers of type `B`.
///
/// See [the module](crate::directory) for what a directory must do.
#[teatro_macros::interface(
    crate = ::teatro_core,
    name = "_teatro.directory",
    version = 1,
    key = (),
    placement = SiloOnly,
)]
pub trait DirectoryApi<B: 'static, P: 'static> {
    #[accepts]
    #[silo_only]
    fn renew(_: Renew);
    #[accepts]
    #[silo_only]
    fn leave(_: Leave);
    #[accepts]
    #[silo_only]
    fn advertise(_: Advertise<B>);
    #[accepts]
    #[silo_only]
    #[query]
    fn claim(_: Claim<B, P>);
    #[accepts]
    #[silo_only]
    #[query]
    fn release(_: Release<B>);
    #[accepts]
    #[silo_only]
    #[query]
    fn locate(_: Locate<B, P>);
}

/// Which grains of an interface a silo may host, as its
/// [`Placement`](teatro_core::placement::Placement) decided when it registered
/// them.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub enum Eligible<B> {
    /// Any key: interfaces placed
    /// [`Anywhere`](teatro_core::placement::Anywhere) or
    /// [`Worker`](teatro_core::placement::Worker).
    AnyKey,
    /// One encoded key: an interface placed
    /// [`NextTo`](teatro_core::placement::NextTo) a capability the silo hosts
    /// for that key, or [`SameAs`](teatro_core::placement::SameAs) one that is,
    /// or a grain of a client connected to the silo.
    Key(B),
}

/// Renew this silo's lease for `lease`.
///
/// See [leases](crate::directory#leases) and [terms](crate::directory#terms).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct Renew {
    /// How long the lease holds without renewal.
    pub lease: Duration,
}

impl Message for Renew {
    const NAME: &'static str = "_teatro.directory.renew";
    type Reply = Result<Term, Superseded>;
}

/// Which of a silo's leases a [`Renew`] renewed: what the silo claimed under
/// any other lease is void.
///
/// See [terms](crate::directory#terms).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
pub struct Term(pub u64);

impl Term {
    /// The lease the directory was opened with.
    pub const OPENING: Self = Self(0);
}

/// A later run of this silo's name holds its place: this silo has no lease,
/// and everything it claimed is gone.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
pub struct Superseded;

/// End this silo's lease for good: see [leaving](crate::directory#leaving).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct Leave;

impl Message for Leave {
    const NAME: &'static str = "_teatro.directory.leave";
    type Reply = ();
}

/// Announce how this silo stands to some grains of an interface.
///
/// See [advertisements](crate::directory#advertisements).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Advertise<B> {
    /// Interface the silo registered.
    pub interface: Fingerprint,
    /// Version of that interface the silo was built with.
    pub version: u16,
    /// Which keys the advertisement covers.
    pub eligible: Eligible<B>,
    /// Whether the silo takes these grains.
    pub hosting: Hosting,
    /// Whether other silos that advertise the same grain serve it as well as
    /// this one, whichever a message goes to.
    pub sharing: Sharing,
}

/// Whether every silo that [advertises](Advertise) a grain serves it by
/// itself, which decides whether its senders may change between them.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
pub enum Sharing {
    /// A sender stays with the silo it was told until it asks the directory
    /// again, as for virtual grains, which one silo holds at a time, and
    /// pinned ones: two silos that pin the same key each keep a state of their
    /// own, and a later answer may name the other. Of the silos
    /// that [`Locate`] chooses among, those that say this go before those that
    /// say [`Each`](Self::Each), as only they may claim the grain.
    One,
    /// Every advertiser serves the grain by itself, so a sender may use any of
    /// them for each message, as for pools and stateless grains.
    Each,
}

/// Whether a silo takes the grains it [advertises](Advertise).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
pub enum Hosting {
    /// It may host them.
    Open,
    /// It drains: it may have hosted them, and takes them no more. Until it
    /// left the directory, senders of a grain that no other silo hosts wait
    /// for one.
    Draining,
    /// It has nothing to do with them any more: the advertisement goes.
    Withdrawn,
}

impl<B: 'static> Message for Advertise<B> {
    const NAME: &'static str = "_teatro.directory.advertise";
    type Reply = ();
}

/// The activation is held by another silo, which callers should use instead.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct Claimed<P>(pub P);

/// Which [`Claim`] of a grain this is: each claim of a silo has a higher number
/// than those before.
///
/// Numbers compare only within one run of a silo, as a silo that starts again
/// counts from the beginning.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct ClaimNumber(pub u64);

/// Record that this silo activates grain `key` of `interface`, unless another
/// silo already holds the activation.
///
/// See [claims](crate::directory#claims).
pub struct Claim<B, P> {
    /// Interface of the grain.
    pub interface: Fingerprint,
    /// Encoded key of the grain.
    pub key: B,
    /// Which claim of the silo's this is.
    pub number: ClaimNumber,
    peer: PhantomData<fn() -> P>,
}

impl<B: fmt::Debug, P> fmt::Debug for Claim<B, P> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Claim")
            .field("interface", &self.interface)
            .field("key", &self.key)
            .field("number", &self.number)
            .finish()
    }
}

impl<B, P> Claim<B, P> {
    /// Claim grain `key` of `interface` as the silo's claim `number`.
    pub const fn new(interface: Fingerprint, key: B, number: ClaimNumber) -> Self {
        Self {
            interface,
            key,
            number,
            peer: PhantomData,
        }
    }
}

impl<B: 'static, P: 'static> Message for Claim<B, P> {
    const NAME: &'static str = "_teatro.directory.claim";
    type Reply = Result<(), Claimed<P>>;
}

/// This silo no longer activates grain `key` of `interface` under any claim up
/// to `number`.
///
/// See [releases](crate::directory#releases).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Release<B> {
    /// Interface of the grain.
    pub interface: Fingerprint,
    /// Encoded key of the grain.
    pub key: B,
    /// The highest claim given back.
    pub number: ClaimNumber,
}

impl<B: 'static> Message for Release<B> {
    const NAME: &'static str = "_teatro.directory.release";
    type Reply = ();
}

/// Where should a message to grain `key` of `interface` go?
///
/// See [locating](crate::directory#locating).
pub struct Locate<B, P> {
    /// Interface of the grain.
    pub interface: Fingerprint,
    /// Version of that interface the caller was built against.
    pub version: u16,
    /// Encoded key of the grain.
    pub key: B,
    peer: PhantomData<fn() -> P>,
}

impl<B: fmt::Debug, P> fmt::Debug for Locate<B, P> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Locate")
            .field("interface", &self.interface)
            .field("version", &self.version)
            .field("key", &self.key)
            .finish()
    }
}

impl<B, P> Locate<B, P> {
    /// Look up grain `key` of `interface` for a caller built against
    /// `version`.
    pub const fn new(interface: Fingerprint, version: u16, key: B) -> Self {
        Self {
            interface,
            version,
            key,
            peer: PhantomData,
        }
    }
}

impl<B: 'static, P: 'static> Message for Locate<B, P> {
    const NAME: &'static str = "_teatro.directory.locate";
    type Reply = Located<P>;
}

/// Where a grain lives, as a directory answers a [`Locate`].
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
pub enum Located<P> {
    /// The silo `P` holds it, or may host it as [`Sharing::One`]. Its sender
    /// stays with that silo until it asks again.
    At(P),
    /// No silo holds it, and each of these [serves it by itself](Sharing::Each),
    /// so its sender may use any of them for each message. Never empty, each
    /// silo once, in no particular order, and without those that drain.
    Among(Vec<P>),
    /// No silo holds it or may host it, but one that may have hosted it
    /// drains, and did not leave the directory yet.
    Draining,
    /// No silo holds it, may host it, or drains after it may have.
    Nowhere,
}

/// A silo joining or leaving the cluster.
///
/// See [presence](crate::directory#presence).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
pub enum Presence<P> {
    /// The silo advertised for the first time, or again after leaving.
    Joined {
        /// The silo.
        silo: P,
        /// Where the change sits in the cluster's presence history.
        revision: u64,
    },
    /// The silo's leases lapsed or were withdrawn.
    Left {
        /// The silo.
        silo: P,
        /// Where the change sits in the cluster's presence history.
        revision: u64,
    },
}

impl<P> Presence<P> {
    /// The silo that joined or left.
    pub const fn silo(&self) -> &P {
        match self {
            Self::Joined { silo, .. } | Self::Left { silo, .. } => silo,
        }
    }

    /// Where the change sits in the cluster's presence history.
    pub const fn revision(&self) -> u64 {
        match self {
            Self::Joined { revision, .. } | Self::Left { revision, .. } => *revision,
        }
    }
}

/// The well-known topic of silo presence for peers of address type `P`, so
/// that grains can react when, for example, an edge silo comes back.
#[derive_where(Debug)]
#[derive_where(skip_inner)]
pub struct Silos<P>(PhantomData<fn() -> P>);

impl<P: 'static> Topic for Silos<P> {
    const NAMESPACE: &'static str = "_teatro.silos";
    type Key = ();
    type Item = Presence<P>;
}

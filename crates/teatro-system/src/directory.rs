use core::fmt;
use core::marker::PhantomData;
use core::time::Duration;

use teatro_core::Accepts;
use teatro_core::GrainInterface;
use teatro_core::Message;
use teatro_core::SiloOnly;
use teatro_core::runtime::Fingerprint;

use crate::Topic;

/// The cluster as seen from one silo: which silos may host which grains,
/// which silo holds each activation, and which silos are alive. Peers have
/// address type `P`; keys are encoded in buffers of type `B`.
///
/// The client is a pinned grain; the backend behind it may be a static
/// table on a microcontroller, MQTT retained messages with last will on an
/// edge, or etcd or a SQL table in the cloud. Silos announce themselves with
/// leases, so a silo whose lease lapses is gone; the backend then publishes
/// [`Presence::Left`] on [`Silos`].
pub struct DirectoryApi<B, P>(PhantomData<fn(B, P)>);

impl<B, P> fmt::Debug for DirectoryApi<B, P> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("DirectoryApi")
    }
}

impl<B: 'static, P: 'static> GrainInterface for DirectoryApi<B, P> {
    const NAME: &'static str = "teatro.directory";
    const VERSION: u16 = 1;
    type Key = ();
    type Request = DirectoryRequest<B, P>;
    type Placement = SiloOnly;
}

/// Mailbox of [`DirectoryApi`].
pub enum DirectoryRequest<B, P> {
    /// See [`Renew`].
    Renew(Renew),
    /// See [`Advertise`].
    Advertise(Advertise<B>),
    /// See [`Claim`].
    Claim(Claim<B, P>),
    /// See [`Release`].
    Release(Release<B>),
    /// See [`Locate`].
    Locate(Locate<B, P>),
}

impl<B, P> fmt::Debug for DirectoryRequest<B, P> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(match self {
            Self::Renew(_) => "Renew",
            Self::Advertise(_) => "Advertise",
            Self::Claim(_) => "Claim",
            Self::Release(_) => "Release",
            Self::Locate(_) => "Locate",
        })
    }
}

/// Which grains of an interface a silo may host, as its own
/// [`Placement`](teatro_core::Placement) decided when it registered them.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub enum Eligible<B> {
    /// Any key: interfaces placed [`Anywhere`](teatro_core::Anywhere) or
    /// [`Worker`](teatro_core::Worker).
    AnyKey,
    /// One encoded key: an interface placed
    /// [`NextTo`](teatro_core::NextTo) a capability the silo hosts for that
    /// key, or a grain of a client connected to the silo.
    Key(B),
}

/// Renew this silo's lease for `lease`: what it claimed and advertised
/// stays its own for that long. The silo renews before its lease ends,
/// whether it advertises anything or not, and fences its activations once
/// it could not for a whole lease. A zero lease ends the lease for good, as
/// a silo that finished draining does, when the directory supports it.
///
/// The directory answers [`Lapsed`] when it finds that the lease ended
/// since the last renewal, and grants another one, so the silo fences its
/// activations at once.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct Renew {
    /// How long the lease holds without renewal.
    pub lease: Duration,
}

impl Message for Renew {
    const NAME: &'static str = "teatro.directory.renew";
    type Reply = Result<(), Lapsed>;
}

impl<B, P> From<Renew> for DirectoryRequest<B, P> {
    fn from(msg: Renew) -> Self {
        Self::Renew(msg)
    }
}

impl<B: 'static, P: 'static> Accepts<Renew> for DirectoryApi<B, P> {}

/// Announce that this silo may host `eligible` grains of `interface` at
/// `version`, for `lease`. The silo advertises again with every [`Renew`];
/// a zero lease withdraws the advertisement.
///
/// The directory may answer [`Lapsed`] too, when it finds that the silo's
/// lease ended since the last renewal, so the silo fences its activations
/// at once.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Advertise<B> {
    /// Interface the silo registered.
    pub interface: Fingerprint,
    /// Version of that interface the silo was built with.
    pub version: u16,
    /// Which keys the silo may host.
    pub eligible: Eligible<B>,
    /// How long the advertisement holds without renewal.
    pub lease: Duration,
}

impl<B: 'static> Message for Advertise<B> {
    const NAME: &'static str = "teatro.directory.advertise";
    type Reply = Result<(), Lapsed>;
}

/// The silo's lease ended before it was renewed: everything the silo
/// claimed is gone, and other silos may already hold its grains. The
/// directory granted the silo another lease.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
pub struct Lapsed;

impl<B, P> From<Advertise<B>> for DirectoryRequest<B, P> {
    fn from(msg: Advertise<B>) -> Self {
        Self::Advertise(msg)
    }
}

impl<B: 'static, P: 'static> Accepts<Advertise<B>> for DirectoryApi<B, P> {}

/// The activation is held by another silo, which callers should use instead.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct Claimed<P>(pub P);

/// Record that this silo activates grain `key` of `interface`, unless
/// another silo already holds the activation. This is what guarantees a
/// single activation per virtual grain.
pub struct Claim<B, P> {
    /// Interface of the grain.
    pub interface: Fingerprint,
    /// Encoded key of the grain.
    pub key: B,
    peer: PhantomData<fn() -> P>,
}

impl<B, P> Claim<B, P> {
    /// Claim grain `key` of `interface`.
    pub const fn new(interface: Fingerprint, key: B) -> Self {
        Self {
            interface,
            key,
            peer: PhantomData,
        }
    }
}

impl<B: fmt::Debug, P> fmt::Debug for Claim<B, P> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Claim")
            .field("interface", &self.interface)
            .field("key", &self.key)
            .finish()
    }
}

impl<B: 'static, P: 'static> Message for Claim<B, P> {
    const NAME: &'static str = "teatro.directory.claim";
    type Reply = Result<(), Claimed<P>>;
}

impl<B, P> From<Claim<B, P>> for DirectoryRequest<B, P> {
    fn from(msg: Claim<B, P>) -> Self {
        Self::Claim(msg)
    }
}

impl<B: 'static, P: 'static> Accepts<Claim<B, P>> for DirectoryApi<B, P> {}

/// This silo no longer activates grain `key` of `interface`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Release<B> {
    /// Interface of the grain.
    pub interface: Fingerprint,
    /// Encoded key of the grain.
    pub key: B,
}

impl<B: 'static> Message for Release<B> {
    const NAME: &'static str = "teatro.directory.release";
    type Reply = ();
}

impl<B, P> From<Release<B>> for DirectoryRequest<B, P> {
    fn from(msg: Release<B>) -> Self {
        Self::Release(msg)
    }
}

impl<B: 'static, P: 'static> Accepts<Release<B>> for DirectoryApi<B, P> {}

/// Where should a message to grain `key` of `interface` go? The reply is
/// the silo holding its activation, or else one chosen among the silos
/// advertising it, preferring those at `version` or above; `None` when no
/// silo may host it. How to choose is the backend's policy: random,
/// hashed, closest to the caller or least loaded.
pub struct Locate<B, P> {
    /// Interface of the grain.
    pub interface: Fingerprint,
    /// Version of that interface the caller was built against.
    pub version: u16,
    /// Encoded key of the grain.
    pub key: B,
    peer: PhantomData<fn() -> P>,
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

impl<B: fmt::Debug, P> fmt::Debug for Locate<B, P> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Locate")
            .field("interface", &self.interface)
            .field("version", &self.version)
            .field("key", &self.key)
            .finish()
    }
}

impl<B: 'static, P: 'static> Message for Locate<B, P> {
    const NAME: &'static str = "teatro.directory.locate";
    type Reply = Option<P>;
}

impl<B, P> From<Locate<B, P>> for DirectoryRequest<B, P> {
    fn from(msg: Locate<B, P>) -> Self {
        Self::Locate(msg)
    }
}

impl<B: 'static, P: 'static> Accepts<Locate<B, P>> for DirectoryApi<B, P> {}

/// A silo joining or leaving the cluster.
///
/// Each event carries the `revision` of the cluster's presence history it
/// came from: revisions grow with every change, and an event published
/// again (after its publisher failed over, say) keeps its revision.
///
/// Like the items of any [`Topic`], events may arrive in another order than
/// they were published in. A subscriber that remembers, for each silo, the
/// highest revision it handled and drops every event of that silo at or
/// below it ends up knowing the silo's latest state. It keeps the revision
/// of silos that left too, or a late [`Joined`](Self::Joined) would bring
/// them back. Comparing revisions of different silos would instead drop
/// changes that merely arrived late.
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
pub struct Silos<P>(PhantomData<fn() -> P>);

impl<P> fmt::Debug for Silos<P> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("Silos")
    }
}

impl<P: 'static> Topic for Silos<P> {
    const NAMESPACE: &'static str = "teatro.silos";
    type Key = ();
    type Item = Presence<P>;
}

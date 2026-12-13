//! What a silo needs to take part in a cluster: the types its frames carry,
//! the encodings of the messages it sends, and the grains that move frames
//! between it and its peers.

mod calls;
mod ingress;

use alloc::boxed::Box;
use alloc::vec;
use alloc::vec::Vec;
use core::convert::Infallible;
use core::fmt;
use core::hash::Hash;

use teatro::runtime::{Codec, Decode, Encode};
use teatro::system::{DirectoryApi, Header, IngressApi, LinkApi};
use teatro::{Anywhere, GrainInterface, Message, NextTo, SiloOnly, Worker};

pub use calls::{Answer, Calls, CallsApi, CallsRequest, Expect, Forget};
pub use ingress::{Exposed, Ingress};
pub(crate) use ingress::{local, shared};

use crate::binding::{Capacity, Silo};
use crate::config::ClusterSettings;
use crate::host::{Host, Reply};

/// The types a silo's frames carry across its links.
///
/// A silo that never leaves its process uses [`Standalone`].
pub trait Cluster: 'static {
    /// Encoding of keys, messages and replies on the wire. A clustered
    /// silo can only register grains whose messages to grains on other
    /// silos it can encode.
    type Codec: Codec + Send + Sync + 'static;
    /// Owned bytes of a frame: a `Vec<u8>`, or shared bytes.
    type Buffer: AsRef<[u8]> + From<Vec<u8>> + Clone + fmt::Debug + Send + Sync + 'static;
    /// Address of a peer silo.
    type Peer: Clone + Eq + Hash + fmt::Debug + Send + Sync + 'static;
}

/// The cluster of a silo that has no peers.
///
/// Its codec claims every type and encodes none, so a standalone silo never
/// asks its grains' messages for an encoding, and never needs one.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Hash)]
pub struct Standalone;

/// A [`Standalone`] silo was asked to encode or decode a value.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct Unencodable;

impl fmt::Display for Unencodable {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("a standalone silo encodes nothing")
    }
}

impl core::error::Error for Unencodable {}

impl Codec for Standalone {
    type Error = Unencodable;
}

impl<T: ?Sized> Encode<T> for Standalone {
    fn encode(&self, _: &T, _: &mut [u8]) -> Result<usize, Unencodable> {
        Err(Unencodable)
    }
}

impl<T> Decode<T> for Standalone {
    fn decode(&self, _: &[u8]) -> Result<T, Unencodable> {
        Err(Unencodable)
    }
}

impl Cluster for Standalone {
    type Codec = Self;
    type Buffer = Vec<u8>;
    type Peer = Infallible;
}

/// Codec of silo `S`.
pub type CodecOf<S> = <<S as Silo>::Cluster as Cluster>::Codec;

/// Frame buffer of silo `S`.
pub type BufferOf<S> = <<S as Silo>::Cluster as Cluster>::Buffer;

/// Peer address of silo `S`.
pub type PeerOf<S> = <<S as Silo>::Cluster as Cluster>::Peer;

/// Why a silo's network dropped a frame.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum Loss {
    /// No grain the silo serves to other silos is of the frame's
    /// interface, and the directory knows no other silo for it.
    Unserved,
    /// The frame's key, message or continuation could not be decoded.
    Undecodable,
    /// The grain could not take it: its silo may not host it, no
    /// activation could start, or its mailbox stayed full.
    Refused,
    /// It was forwarded as often as the silo allows, chasing a grain that
    /// kept moving.
    Forwarded,
    /// No link would carry it on to the silo holding the grain.
    Unreachable,
}

/// A frame a silo's network dropped, as reported to the hooks registered
/// with [`Boot::on_undelivered`](crate::Boot::on_undelivered).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Undeliverable<P> {
    /// Routing information of the frame.
    pub header: Header,
    /// The silo that sent the frame first.
    pub origin: P,
    /// Why it was dropped.
    pub loss: Loss,
}

/// Hears of every frame the network of silo `S` drops.
pub type OnUndelivered<S> = fn(&'static S, &Undeliverable<PeerOf<S>>);

/// The host of a silo's links to its peers.
pub type Links<S> = Host<LinkApi<BufferOf<S>, PeerOf<S>>, S>;

/// The host of a silo's view of the directory.
pub type Directory<S> = Host<DirectoryApi<BufferOf<S>, PeerOf<S>>, S>;

/// The host of a silo's ingress grain.
pub type Ingresses<S> = Host<IngressApi<BufferOf<S>, PeerOf<S>>, S>;

/// The first buffer [`encode`] tries, doubled until the value fits.
const FIRST_GUESS: usize = 64;

/// Encode `value` with `codec` into a buffer of at most `limit` bytes,
/// trying small buffers first so small values stay cheap.
pub(crate) fn encode<B, D, T>(codec: &D, value: &T, limit: usize) -> Option<B>
where
    B: From<Vec<u8>>,
    D: Encode<T>,
    T: ?Sized,
{
    let mut size = FIRST_GUESS.min(limit);
    loop {
        let mut bytes = vec![0; size];
        if let Ok(written) = codec.encode(value, &mut bytes) {
            bytes.truncate(written);
            return Some(B::from(bytes));
        }
        if size >= limit {
            return None;
        }
        size = size.saturating_mul(2).min(limit);
    }
}

/// How a caller on silo `S` sends message `M` to grains of interface `I`
/// on another silo, decided by the interface's placement.
///
/// Placements whose grains other silos reach require the codec of `S` to
/// encode the key and the message; [`SiloOnly`] capabilities never leave
/// their silo and require nothing. A standalone silo's codec satisfies
/// every requirement.
pub trait Sends<S: Silo, I: GrainInterface, M: Message> {
    /// The encoded key and message, or `None` when they cannot cross a
    /// link.
    fn request(
        codec: &CodecOf<S>,
        key: &I::Key,
        msg: &M,
        limit: usize,
    ) -> Option<(BufferOf<S>, BufferOf<S>)>;
}

/// How a caller on silo `S` reads the reply to message `M` from grains of
/// interface `I` on another silo.
pub trait Awaits<S: Silo, I: GrainInterface, M: Message> {
    /// The reply read back from `bytes`, or `None` when it cannot be read.
    fn decode_reply(codec: &CodecOf<S>, bytes: &[u8]) -> Option<M::Reply>;
}

/// How a grain of interface `I` on silo `S` answers message `M` from a
/// caller on another silo.
pub trait Replies<S: Silo, I: GrainInterface, M: Message> {
    /// The encoded reply, or `None` when it cannot cross a link.
    fn reply(codec: &CodecOf<S>, reply: &M::Reply, limit: usize) -> Option<BufferOf<S>>;
}

impl<S: Silo, I: GrainInterface, M: Message> Sends<S, I, M> for SiloOnly {
    fn request(_: &CodecOf<S>, _: &I::Key, _: &M, _: usize) -> Option<(BufferOf<S>, BufferOf<S>)> {
        None
    }
}

impl<S: Silo, I: GrainInterface, M: Message> Awaits<S, I, M> for SiloOnly {
    fn decode_reply(_: &CodecOf<S>, _: &[u8]) -> Option<M::Reply> {
        None
    }
}

impl<S: Silo, I: GrainInterface, M: Message> Replies<S, I, M> for SiloOnly {
    fn reply(_: &CodecOf<S>, _: &M::Reply, _: usize) -> Option<BufferOf<S>> {
        None
    }
}

macro_rules! remote_wire {
    ($placement:ty $(, $param:ident)?) => {
        impl<S, I, M $(, $param)?> Sends<S, I, M> for $placement
        where
            S: Silo,
            I: GrainInterface,
            M: Message,
            CodecOf<S>: Encode<I::Key> + Encode<M>,
        {
            fn request(
                codec: &CodecOf<S>,
                key: &I::Key,
                msg: &M,
                limit: usize,
            ) -> Option<(BufferOf<S>, BufferOf<S>)> {
                Some((encode(codec, key, limit)?, encode(codec, msg, limit)?))
            }
        }

        impl<S, I, M $(, $param)?> Awaits<S, I, M> for $placement
        where
            S: Silo,
            I: GrainInterface,
            M: Message,
            CodecOf<S>: Decode<M::Reply>,
        {
            fn decode_reply(codec: &CodecOf<S>, bytes: &[u8]) -> Option<M::Reply> {
                codec.decode(bytes).ok()
            }
        }

        impl<S, I, M $(, $param)?> Replies<S, I, M> for $placement
        where
            S: Silo,
            I: GrainInterface,
            M: Message,
            CodecOf<S>: Encode<M::Reply>,
        {
            fn reply(codec: &CodecOf<S>, reply: &M::Reply, limit: usize) -> Option<BufferOf<S>> {
                encode(codec, reply, limit)
            }
        }
    };
}

remote_wire!(Anywhere);
remote_wire!(Worker);
remote_wire!(NextTo<C>, C);

/// A reply encoded for the wire, travelling in a [`Reply`] back to the
/// sink that sends it to the caller's silo.
pub(crate) struct Encoded<B>(pub(crate) B);

/// Decodes the reply of one awaited call.
pub type Decoder<S> = fn(&CodecOf<S>, &[u8]) -> Option<Reply>;

/// The [`Decoder`] for replies to message `M` sent to grains of `I`.
pub(crate) fn decoder<S, I, M>() -> Decoder<S>
where
    S: Silo,
    I: GrainInterface<Placement: Awaits<S, I, M>>,
    M: Message<Reply: Send>,
{
    |codec, bytes| {
        <I::Placement as Awaits<S, I, M>>::decode_reply(codec, bytes)
            .map(|reply| Reply(Box::new(reply)))
    }
}

/// A silo's part in its cluster: who it is, how it encodes, and the grains
/// that reach its peers. Built by [`local::network`](crate::local::network)
/// or [`shared::network`](crate::shared::network) and returned by
/// [`Silo::network`].
pub struct Network<S: Silo> {
    pub(crate) me: PeerOf<S>,
    pub(crate) codec: CodecOf<S>,
    pub(crate) entropy: fn() -> u64,
    pub(crate) frame_limit: usize,
    pub(crate) max_forwards: u8,
    pub(crate) links: Links<S>,
    pub(crate) directory: Directory<S>,
    pub(crate) calls: Host<CallsApi<S>, S>,
    pub(crate) ingress: Ingresses<S>,
}

impl<S: Silo> fmt::Debug for Network<S> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Network")
            .field("me", &self.me)
            .field("frame_limit", &self.frame_limit)
            .finish_non_exhaustive()
    }
}

impl<S: Silo> Network<S> {
    /// The address of this silo among its peers.
    pub const fn me(&self) -> &PeerOf<S> {
        &self.me
    }

    /// The host of the silo's ingress grain, where links deliver the frames
    /// they read.
    pub const fn ingress(&self) -> &Ingresses<S> {
        &self.ingress
    }
}

/// Finds the host of `J` on silo `S`, if the silo has one, so futures that
/// move between threads hold a function rather than a reference.
pub(crate) type Reach<J, S> = fn(&'static S) -> Option<&'static Host<J, S>>;

/// The host the silo routes `J` to.
#[expect(
    clippy::unnecessary_wraps,
    reason = "it is a `Reach`, whose other implementations may find no host"
)]
pub(crate) fn routed<J: GrainInterface, S: crate::binding::Route<J>>(
    silo: &'static S,
) -> Option<&'static Host<J, S>> {
    Some(crate::binding::Route::<J>::host(silo))
}

/// The silo's links.
pub(crate) fn links<S: Silo>(silo: &'static S) -> Option<&'static Links<S>> {
    silo.network().map(|network| &network.links)
}

/// The silo's view of the directory.
pub(crate) fn directory<S: Silo>(silo: &'static S) -> Option<&'static Directory<S>> {
    silo.network().map(|network| &network.directory)
}

/// The silo's ingress grain.
pub(crate) fn ingress<S: Silo>(silo: &'static S) -> Option<&'static Ingresses<S>> {
    silo.network().map(|network| &network.ingress)
}

/// The silo's calls grain.
pub(crate) fn calls<S: Silo>(silo: &'static S) -> Option<&'static Host<CallsApi<S>, S>> {
    silo.network().map(|network| &network.calls)
}

/// What a silo needs to join a cluster, given to
/// [`local::network`](crate::local::network) or
/// [`shared::network`](crate::shared::network).
pub struct Joining<S: Silo, C: ClusterSettings> {
    /// The address of this silo among its peers.
    pub me: PeerOf<S>,
    /// The codec of its frames.
    pub codec: CodecOf<S>,
    /// A source of random correlation ids for calls to other silos, such as
    /// the operating system's or a hardware random number generator.
    pub entropy: fn() -> u64,
    /// Settings of the silo's part in the cluster.
    pub config: C,
    /// Links to its peers, keyed by peer.
    pub links: Links<S>,
    /// The silo's view of the cluster's directory.
    pub directory: Directory<S>,
}

impl<S: Silo, C: ClusterSettings> fmt::Debug for Joining<S, C> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Joining")
            .field("me", &self.me)
            .finish_non_exhaustive()
    }
}

/// Which grains of an interface a silo advertises it may host, given the
/// capabilities it hosts.
pub(crate) type Eligibility<S> =
    fn(&'static S, &CodecOf<S>, usize) -> Vec<teatro::system::Eligible<BufferOf<S>>>;

/// The capacity of the table of awaited calls, as a bound on its length.
pub(crate) const fn bound(capacity: Capacity) -> Option<usize> {
    match capacity {
        Capacity::Bounded(n) => Some(n.get()),
        Capacity::Unbounded => None,
    }
}

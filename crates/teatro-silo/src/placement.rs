use alloc::vec;
use alloc::vec::Vec;
use core::hash::Hash;

use teatro::Anywhere;
use teatro::Capability;
use teatro::GrainInterface;
use teatro::NextTo;
use teatro::Worker;
use teatro::runtime::Encode;
use teatro::system::Eligible;

use crate::binding::Route;
use crate::binding::Silo;
use crate::cluster::BufferOf;
use crate::cluster::CodecOf;
use crate::cluster::FrameSize;
use crate::cluster::encode;

/// A [`Placement`](teatro::Placement) the engine can evaluate on silo `S`
/// for grains of interface `I`, before it activates one.
pub trait Placed<S: Silo, I: GrainInterface> {
    /// Whether `silo` may host the grain `key`.
    fn allows(silo: &'static S, key: &I::Key) -> bool;

    /// Which grains of `I` `silo` advertises it may host, with keys encoded
    /// by `codec` in at most `size.limit` bytes.
    fn eligible(
        silo: &'static S,
        codec: &CodecOf<S>,
        size: FrameSize,
    ) -> Vec<Eligible<BufferOf<S>>>;
}

impl<S: Silo, I: GrainInterface> Placed<S, I> for Anywhere {
    fn allows(_: &'static S, _: &I::Key) -> bool {
        true
    }

    fn eligible(_: &'static S, _: &CodecOf<S>, _: FrameSize) -> Vec<Eligible<BufferOf<S>>> {
        vec![Eligible::AnyKey]
    }
}

impl<S: Silo, I: GrainInterface> Placed<S, I> for Worker {
    fn allows(_: &'static S, _: &I::Key) -> bool {
        true
    }

    fn eligible(_: &'static S, _: &CodecOf<S>, _: FrameSize) -> Vec<Eligible<BufferOf<S>>> {
        vec![Eligible::AnyKey]
    }
}

impl<S, I, C> Placed<S, I> for NextTo<C>
where
    S: Route<C>,
    I: GrainInterface,
    C: Capability<Key = I::Key>,
    C::Key: Hash,
    CodecOf<S>: Encode<C::Key>,
{
    fn allows(silo: &'static S, key: &I::Key) -> bool {
        Route::<C>::host(silo).pins(key)
    }

    fn eligible(
        silo: &'static S,
        codec: &CodecOf<S>,
        size: FrameSize,
    ) -> Vec<Eligible<BufferOf<S>>> {
        let (keys, any) = Route::<C>::host(silo).pinned_keys();
        if any {
            return vec![Eligible::AnyKey];
        }
        keys.filter_map(|key| encode(codec, key, size))
            .map(Eligible::Key)
            .collect()
    }
}

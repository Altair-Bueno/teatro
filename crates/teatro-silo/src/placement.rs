use alloc::vec;
use alloc::vec::Vec;
use core::hash::Hash;

use teatro::Anywhere;
use teatro::Capability;
use teatro::GrainInterface;
use teatro::NextTo;
use teatro::SameAs;
use teatro::Worker;
use teatro::runtime::Encode;
use teatro::system::Eligible;

use crate::binding::Route;
use crate::binding::Silo;
use crate::cluster::BufferOf;
use crate::cluster::CodecOf;
use crate::cluster::FrameSize;
use crate::handle::SiloHandle;

/// A [`Placement`](teatro::Placement) the engine can evaluate on silo `S`
/// for grains of interface `I`, before it activates one.
pub trait Placed<S: Silo, I: GrainInterface> {
    /// Whether `silo` may host the grain `key`.
    fn allows(silo: &SiloHandle<S>, key: &I::Key) -> bool;

    /// Which grains of `I` `silo` advertises it may host, with keys encoded
    /// by `codec` in at most `size.limit` bytes.
    fn eligible(
        silo: &SiloHandle<S>,
        codec: &CodecOf<S>,
        size: FrameSize,
    ) -> Vec<Eligible<BufferOf<S>>>;
}

impl<S: Silo, I: GrainInterface> Placed<S, I> for Anywhere {
    fn allows(_: &SiloHandle<S>, _: &I::Key) -> bool {
        true
    }

    fn eligible(_: &SiloHandle<S>, _: &CodecOf<S>, _: FrameSize) -> Vec<Eligible<BufferOf<S>>> {
        vec![Eligible::AnyKey]
    }
}

impl<S: Silo, I: GrainInterface> Placed<S, I> for Worker {
    fn allows(_: &SiloHandle<S>, _: &I::Key) -> bool {
        true
    }

    fn eligible(_: &SiloHandle<S>, _: &CodecOf<S>, _: FrameSize) -> Vec<Eligible<BufferOf<S>>> {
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
    fn allows(silo: &SiloHandle<S>, key: &I::Key) -> bool {
        <S as Route<C>>::host(silo).may_host(silo, key)
    }

    fn eligible(
        silo: &SiloHandle<S>,
        codec: &CodecOf<S>,
        size: FrameSize,
    ) -> Vec<Eligible<BufferOf<S>>> {
        <S as Route<C>>::host(silo).eligible(silo, codec, size)
    }
}

impl<S, I, J> Placed<S, I> for SameAs<J>
where
    S: Route<J>,
    I: GrainInterface,
    J: GrainInterface<Key = I::Key>,
    J::Key: Hash,
    CodecOf<S>: Encode<J::Key>,
{
    fn allows(silo: &SiloHandle<S>, key: &I::Key) -> bool {
        <S as Route<J>>::host(silo).may_host(silo, key)
    }

    fn eligible(
        silo: &SiloHandle<S>,
        codec: &CodecOf<S>,
        size: FrameSize,
    ) -> Vec<Eligible<BufferOf<S>>> {
        <S as Route<J>>::host(silo).eligible(silo, codec, size)
    }
}

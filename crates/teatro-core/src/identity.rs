use xxhash_rust::const_xxh64::xxh64;

use crate::GrainInterface;
use crate::Message;

/// Stable identity of a grain interface, including the interfaces it is
/// generic over, built at compile time.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct InterfaceId {
    name: &'static str,
    version: u16,
    params: &'static [Self],
}

impl InterfaceId {
    /// The identity of interface `I`.
    #[must_use]
    pub const fn of<I: GrainInterface>() -> Self {
        Self {
            name: I::NAME,
            version: I::VERSION,
            params: I::PARAMS,
        }
    }

    /// [`GrainInterface::NAME`].
    #[must_use]
    pub const fn name(&self) -> &'static str {
        self.name
    }

    /// [`GrainInterface::VERSION`].
    #[must_use]
    pub const fn version(&self) -> u16 {
        self.version
    }

    /// [`GrainInterface::PARAMS`].
    #[must_use]
    pub const fn params(&self) -> &'static [Self] {
        self.params
    }
}

/// Compact identity of an interface or a message on the wire: a 64-bit
/// xxHash computed at compile time.
///
/// An interface fingerprint covers its name and the interfaces it is generic
/// over, but not its version, so that silos running different versions of
/// the same interface still recognise each other's messages; frames carry
/// the version separately.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct Fingerprint(u64);

/// Hash `id` into `seed`, closing every parameter list so that `X<A, B>`
/// and `X<A<B>>` differ.
const fn fold(seed: u64, id: &InterfaceId) -> u64 {
    let mut hash = xxh64(id.name().as_bytes(), seed);
    let params = id.params();
    let mut i = 0;
    while i < params.len() {
        hash = xxh64(b">", fold(xxh64(b"<", hash), &params[i]));
        i += 1;
    }
    hash
}

impl Fingerprint {
    /// The fingerprint of interface `I`.
    #[must_use]
    pub const fn interface<I: GrainInterface>() -> Self {
        Self(fold(0, &InterfaceId::of::<I>()))
    }

    /// The fingerprint of message `M`.
    #[must_use]
    pub const fn message<M: Message>() -> Self {
        Self(xxh64(M::NAME.as_bytes(), 0))
    }

    /// The name of message `M`, if this is its fingerprint.
    #[must_use]
    pub fn name_of<M: Message>(self) -> Option<&'static str> {
        (self == Self::message::<M>()).then_some(M::NAME)
    }

    /// The raw hash, as written on the wire.
    #[must_use]
    pub const fn get(self) -> u64 {
        self.0
    }
}

impl From<u64> for Fingerprint {
    fn from(hash: u64) -> Self {
        Self(hash)
    }
}

#[cfg(test)]
mod tests {
    use core::marker::PhantomData;

    use super::Fingerprint;
    use super::InterfaceId;
    use crate::Anywhere;
    use crate::GrainInterface;

    macro_rules! leaf {
        ($name:ident, $wire:literal, $version:literal) => {
            enum $name {}
            impl GrainInterface for $name {
                const NAME: &'static str = $wire;
                const VERSION: u16 = $version;
                type Key = ();
                type Request = ();
                type Placement = Anywhere;
            }
        };
    }

    leaf!(A, "a", 1);
    leaf!(B, "b", 1);
    leaf!(ANewer, "a", 2);

    struct One<X>(PhantomData<X>);
    impl<X: GrainInterface> GrainInterface for One<X> {
        const NAME: &'static str = "x";
        const VERSION: u16 = 1;
        const PARAMS: &'static [InterfaceId] = &[InterfaceId::of::<X>()];
        type Key = ();
        type Request = ();
        type Placement = Anywhere;
    }

    struct Two<X, Y>(PhantomData<(X, Y)>);
    impl<X: GrainInterface, Y: GrainInterface> GrainInterface for Two<X, Y> {
        const NAME: &'static str = "x";
        const VERSION: u16 = 1;
        const PARAMS: &'static [InterfaceId] = &[InterfaceId::of::<X>(), InterfaceId::of::<Y>()];
        type Key = ();
        type Request = ();
        type Placement = Anywhere;
    }

    struct Nested<X>(PhantomData<X>);
    impl<X: GrainInterface> GrainInterface for Nested<X> {
        const NAME: &'static str = "a";
        const VERSION: u16 = 1;
        const PARAMS: &'static [InterfaceId] = &[InterfaceId::of::<X>()];
        type Key = ();
        type Request = ();
        type Placement = Anywhere;
    }

    #[test]
    fn versions_of_one_interface_share_a_fingerprint() {
        assert_eq!(
            Fingerprint::interface::<A>(),
            Fingerprint::interface::<ANewer>()
        );
    }

    #[test]
    fn sibling_and_nested_parameters_differ() {
        assert_ne!(
            Fingerprint::interface::<Two<A, B>>(),
            Fingerprint::interface::<One<Nested<B>>>()
        );
    }

    /// Fingerprints are identities on the wire: changing how they are
    /// computed breaks every silo built before the change.
    #[test]
    fn fingerprints_are_stable_across_releases() {
        assert_eq!(
            Fingerprint::interface::<One<A>>().get(),
            5_332_146_458_868_301_883
        );
    }
}

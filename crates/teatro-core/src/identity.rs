//! What names interfaces and messages, shown in [`wire`](crate::wire).

use core::any::TypeId;

use xxhash_rust::const_xxh64::xxh64;

use crate::GrainInterface;
use crate::Message;

/// The name, version and parameters of an interface.
///
/// An interface that is generic over others lists the identity of each in
/// [`GrainInterface::PARAMS`], so that `X<A>` and `X<B>` differ on the wire.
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

/// What names an interface or a message on the wire: a 64-bit xxHash of its
/// name.
///
/// That of an interface covers the interfaces it is generic over, and not its
/// version, which frames carry separately. See
/// [what names a message](crate::wire#what-names-a-message).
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

/// How a message reaches a grain from another silo.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum Reach {
    /// A caller on any silo sends it in a request frame.
    Request,
    /// The runtime delivers it as the outcome of a call a grain made.
    Outcome,
    /// It never leaves the silo of the grain.
    SiloOnly,
}

/// What an interface declares about one of its messages, and silos with another
/// version of it must agree on.
#[derive(Debug, Clone, Copy)]
pub struct MessageInfo {
    fingerprint: Fingerprint,
    name: &'static str,
    reach: Reach,
    read: bool,
    reply: fn() -> TypeId,
}

impl MessageInfo {
    /// The declaration of message `M`, taken as a query turn when `read`.
    #[must_use]
    pub const fn of<M: Message>(reach: Reach, read: bool) -> Self {
        Self {
            fingerprint: Fingerprint::message::<M>(),
            name: M::NAME,
            reach,
            read,
            reply: TypeId::of::<M::Reply>,
        }
    }

    /// [`Fingerprint::message`] of the message.
    #[must_use]
    pub const fn fingerprint(&self) -> Fingerprint {
        self.fingerprint
    }

    /// [`Message::NAME`].
    #[must_use]
    pub const fn name(&self) -> &'static str {
        self.name
    }

    /// How the message reaches its grains from another silo.
    #[must_use]
    pub const fn reach(&self) -> Reach {
        self.reach
    }

    /// Whether the message is a `#[query]`, which leaves its grain unchanged.
    #[must_use]
    pub const fn read(&self) -> bool {
        self.read
    }

    /// Whether the message has a reply: its [`Message::Reply`] is not `()`.
    #[must_use]
    pub fn replies(&self) -> bool {
        (self.reply)() != TypeId::of::<()>()
    }
}

/// The messages of an interface, for a test that pins the wire.
///
/// `#[teatro::interface]` implements it. See
/// [what names a message](crate::wire#what-names-a-message).
pub trait Catalog: GrainInterface {
    /// Every message of the interface, in the order it declares them.
    const MESSAGES: &'static [MessageInfo];
}

#[cfg(test)]
mod tests {
    use super::Fingerprint;
    use super::InterfaceId;
    use crate::Anywhere;
    use crate::GrainInterface;

    #[teatro_macros::interface(crate = crate, name = "a", version = 1, key = (), placement = Anywhere)]
    trait A {}

    #[teatro_macros::interface(crate = crate, name = "b", version = 1, key = (), placement = Anywhere)]
    trait B {}

    #[teatro_macros::interface(crate = crate, name = "a", version = 2, key = (), placement = Anywhere)]
    trait ANewer {}

    #[teatro_macros::interface(
        crate = crate,
        name = "x",
        version = 1,
        key = (),
        placement = Anywhere,
        params = &[InterfaceId::of::<X>()],
    )]
    trait One<X: GrainInterface> {}

    #[teatro_macros::interface(
        crate = crate,
        name = "x",
        version = 1,
        key = (),
        placement = Anywhere,
        params = &[InterfaceId::of::<X>(), InterfaceId::of::<Y>()],
    )]
    trait Two<X: GrainInterface, Y: GrainInterface> {}

    #[teatro_macros::interface(
        crate = crate,
        name = "a",
        version = 1,
        key = (),
        placement = Anywhere,
        params = &[InterfaceId::of::<X>()],
    )]
    trait Nested<X: GrainInterface> {}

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

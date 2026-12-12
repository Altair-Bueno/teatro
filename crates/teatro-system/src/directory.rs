use core::fmt;
use core::marker::PhantomData;

use teatro_core::runtime::Fingerprint;
use teatro_core::{Accepts, GrainInterface, Message, SiloOnly};

/// The grain directory as seen from one silo: which peer of address type `P`
/// hosts the activation of a grain, keyed by encoded keys of type `B`.
///
/// Routers ask it before handing a frame to a link. The client is a pinned
/// grain; the directory behind it may be local, replicated or a cluster
/// service. Registering activations arrives with cluster membership.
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
    type Request = Locate<B, P>;
    type Placement = SiloOnly;
}

/// Where is the activation of grain `key` of `interface`? The reply is
/// `None` when no silo is known to host it.
pub struct Locate<B, P> {
    /// Interface of the grain.
    pub interface: Fingerprint,
    /// Encoded key of the grain.
    pub key: B,
    peer: PhantomData<fn() -> P>,
}

impl<B, P> Locate<B, P> {
    /// Look up grain `key` of `interface`.
    pub const fn new(interface: Fingerprint, key: B) -> Self {
        Self {
            interface,
            key,
            peer: PhantomData,
        }
    }
}

impl<B: fmt::Debug, P> fmt::Debug for Locate<B, P> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Locate")
            .field("interface", &self.interface)
            .field("key", &self.key)
            .finish()
    }
}

impl<B: 'static, P: 'static> Message for Locate<B, P> {
    const NAME: &'static str = "teatro.directory.locate";
    type Reply = Option<P>;
}

impl<B: 'static, P: 'static> Accepts<Locate<B, P>> for DirectoryApi<B, P> {}

//! Which other silos serve a grain, and which of them a message goes to.

use alloc::vec::Vec;

use teatro::GrainInterface;
use teatro::runtime::Fingerprint;

use super::Asking;
use crate::binding::Silo;
use crate::cluster::PeerOf;
use crate::host::Resolved;
use crate::seed::Domain;
use crate::seed::Draws;

/// The other silos that serve a grain.
pub(super) enum Whereabouts<P> {
    /// The grain lives on this one.
    One(P),
    /// Each of these serves the grain, none of them this silo, and there is at
    /// least one. Each message goes to one of them, drawn for it.
    Among(Vec<P>),
}

impl<P: PartialEq> Whereabouts<P> {
    /// Leave `gone` out, if it is among them. Tells whether no silo is left.
    pub(super) fn leave_out(&mut self, gone: &P) -> bool {
        match self {
            Self::One(peer) => peer == gone,
            Self::Among(peers) => {
                peers.retain(|peer| peer != gone);
                peers.is_empty()
            }
        }
    }

    /// The silo that the next message goes to, chosen by `draw`, a random
    /// number that only a choice takes.
    fn pick(&self, draw: impl FnOnce() -> u64) -> Option<&P> {
        match self {
            Self::One(peer) => Some(peer),
            Self::Among(peers) => {
                let at = draw().checked_rem(u64::try_from(peers.len()).ok()?)?;
                peers.get(usize::try_from(at).ok()?)
            }
        }
    }
}

/// Which silo each message goes to when several serve its grain, drawn from
/// the silo's seed for each interface on its own.
pub(super) struct Choices(Option<Draws>);

impl Choices {
    pub(super) const fn new() -> Self {
        Self(None)
    }

    /// Send the message of `reply` to one of the silos `at`.
    pub(super) fn send<I: GrainInterface, S: Silo, Q: 'static>(
        &mut self,
        silo: &'static S,
        at: &Whereabouts<PeerOf<S>>,
        reply: &Asking<I, S, Q>,
    ) {
        let Some(network) = silo.network() else {
            return;
        };
        let interface = Fingerprint::interface::<I>().get();
        let draws = &mut self.0;
        let peer = at.pick(|| {
            draws
                .get_or_insert_with(|| network.seed.child(interface).draws(Domain::Locate))
                .draw()
        });
        if let Some(peer) = peer {
            reply.answer(Resolved::Remote(peer.clone()));
        }
    }
}

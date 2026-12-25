//! Which other silos serve a grain, and which of them a message goes to.

use alloc::vec::Vec;

use teatro::GrainInterface;
use teatro::runtime::Fingerprint;

use super::Asking;
use crate::binding::Silo;
use crate::cluster::PeerOf;
use crate::handle::SiloHandle;
use crate::host::Resolved;
use crate::seed::Domain;
use crate::seed::Draws;

/// The other silos that serve a grain.
pub(super) enum Whereabouts<P> {
    /// The grain lives on this one.
    One(P),
    /// Each of these serves the grain, none of them this silo, and there is at
    /// least one. Each message goes to one of them, drawn for it, and not back
    /// to the silo it came from while there is another.
    Among(Vec<P>),
}

impl<P> Whereabouts<P> {
    /// Where a grain lives that each of `peers` serves, if there is any.
    pub(super) fn of(mut peers: Vec<P>) -> Option<Self> {
        match peers.len() {
            0 | 1 => peers.pop().map(Self::One),
            _ => Some(Self::Among(peers)),
        }
    }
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
    /// number that only a choice takes: `from`, the silo that sent it here,
    /// only if no other one serves the grain.
    fn pick(&self, from: Option<&P>, draw: impl FnOnce() -> u64) -> Option<&P> {
        match self {
            Self::One(peer) => Some(peer),
            Self::Among(peers) => {
                let mut others = peers.iter().filter(|peer| Some(*peer) != from);
                let count = u64::try_from(others.clone().count()).ok()?;
                match draw().checked_rem(count) {
                    Some(at) => others.nth(usize::try_from(at).ok()?),
                    None => peers.first(),
                }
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

    /// Send the message of `reply` to one of the silos `at`, another one than
    /// it came from if there is any.
    pub(super) fn send<I: GrainInterface, S: Silo, Q: 'static>(
        &mut self,
        silo: &SiloHandle<S>,
        at: &Whereabouts<PeerOf<S>>,
        reply: &Asking<I, S, Q>,
    ) {
        let Some(network) = silo.network() else {
            return;
        };
        let interface = Fingerprint::interface::<I>().get();
        let draws = &mut self.0;
        let peer = at.pick(reply.from.as_ref(), || {
            draws
                .get_or_insert_with(|| network.seed.child(interface).draws(Domain::Locate))
                .draw()
        });
        if let Some(peer) = peer {
            reply.answer(Resolved::Remote(peer.clone()));
        }
    }
}

#[cfg(test)]
mod tests {
    use alloc::vec;
    use alloc::vec::Vec;

    use rstest::rstest;

    use super::Whereabouts;

    /// Consecutive draws reach each silo as often as the others.
    #[rstest]
    #[case::sent_here(None, &['a', 'b', 'c', 'a', 'b', 'c'])]
    #[case::by_the_first(Some('a'), &['b', 'c', 'b', 'c', 'b', 'c'])]
    #[case::by_one_between(Some('b'), &['a', 'c', 'a', 'c', 'a', 'c'])]
    #[case::by_the_last(Some('c'), &['a', 'b', 'a', 'b', 'a', 'b'])]
    #[case::by_a_silo_that_does_not_serve_it(Some('d'), &['a', 'b', 'c', 'a', 'b', 'c'])]
    fn messages_go_to_every_silo_but_the_one_they_came_from(
        #[case] from: Option<char>,
        #[case] picked: &[char],
    ) {
        let at = Whereabouts::Among(vec!['a', 'b', 'c']);
        let picks: Vec<char> = (0..6)
            .filter_map(|draw| at.pick(from.as_ref(), || draw).copied())
            .collect();
        assert_eq!(picks, picked);
    }

    #[rstest]
    #[case::one(Whereabouts::One('a'))]
    #[case::a_set_of_one(Whereabouts::Among(vec!['a']))]
    fn messages_go_back_when_no_other_silo_serves_the_grain(#[case] at: Whereabouts<char>) {
        for draw in 0..3 {
            assert_eq!(at.pick(Some(&'a'), || draw), Some(&'a'));
        }
    }
}

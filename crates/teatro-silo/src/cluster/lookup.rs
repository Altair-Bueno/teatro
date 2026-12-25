use alloc::vec::Vec;

use teatro::system::Hosting;
use teatro::system::Located;
use teatro::system::Sharing;

use crate::binding::Binding as _;
use crate::binding::Silo;
use crate::cluster::PeerOf;
use crate::handle::SiloHandle;
use crate::seed::Domain;

/// What a [`Locate`](teatro::system::Locate) answers when no silo holds the
/// grain, given the `advertisers` of it, each with the version it was built
/// with and what it advertises. It chooses the [open](Hosting::Open) ones at
/// the caller's `version` or above if any, else the older open ones:
///
/// - [`Among`](Located::Among) all of these, each silo once, when all serve the
///   grain [by themselves](Sharing::Each);
/// - [`At`](Located::At) one of those that do [not](Sharing::One), chosen by
///   `draw`, a random number, when there are any: only they may claim the
///   grain, so its state and its one activation are with them;
/// - without any, whether another one [drains](Hosting::Draining).
#[must_use]
pub fn pick_advertiser<T: PartialEq>(
    advertisers: impl IntoIterator<Item = (u16, Hosting, Sharing, T)>,
    version: u16,
    draw: u64,
) -> Located<T> {
    let (mut current, mut older) = (Vec::new(), Vec::new());
    let mut none = Located::Nowhere;
    for (advertised, hosting, sharing, silo) in advertisers {
        match hosting {
            Hosting::Open if advertised >= version => current.push((sharing, silo)),
            Hosting::Open => older.push((sharing, silo)),
            Hosting::Draining => none = Located::Draining,
            Hosting::Withdrawn => {}
        }
    }
    let mut chosen = if current.is_empty() { older } else { current };
    if chosen.iter().any(|(sharing, _)| *sharing == Sharing::One) {
        chosen.retain(|(sharing, _)| *sharing == Sharing::One);
        let holders = chosen.into_iter().map(|(_, silo)| silo).collect();
        return drawn(holders, draw).map_or(none, Located::At);
    }
    let mut among = Vec::with_capacity(chosen.len());
    for (_, silo) in chosen {
        if !among.contains(&silo) {
            among.push(silo);
        }
    }
    if among.is_empty() {
        none
    } else {
        Located::Among(among)
    }
}

/// One of `silos`, chosen by `draw`, a random number, if there is any.
fn drawn<T>(mut silos: Vec<T>, draw: u64) -> Option<T> {
    let at = draw.checked_rem(u64::try_from(silos.len()).ok()?)?;
    Some(silos.swap_remove(usize::try_from(at).ok()?))
}

/// Where one message goes, as the directory [answered](Located): with one silo
/// drawn where it named several.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum Found<P> {
    /// To the silo `P`.
    At(P),
    /// Nowhere yet, as a silo that may have hosted the grain drains.
    Draining,
    /// Nowhere.
    Nowhere,
}

/// Where a message goes that the directory answered `located` for. Of several
/// silos the seed of `silo` draws one, and none of `avoided` while others are
/// left: the first of these is left out first. `number` and `key` tell this
/// lookup from others at the same moment.
pub(crate) fn found<S: Silo>(
    silo: &SiloHandle<S>,
    located: Located<PeerOf<S>>,
    (number, key): (u64, &[u8]),
    avoided: &[&PeerOf<S>],
) -> Found<PeerOf<S>> {
    match located {
        Located::At(peer) => Found::At(peer),
        Located::Among(silos) => {
            let draw = silo.network().map_or(0, |network| {
                let now = silo.binding().now().as_nanos();
                let now = u64::try_from(now).unwrap_or(u64::MAX);
                network.seed.mix_bytes(Domain::Locate, &[number, now], key)
            });
            drawn(without(silos, avoided), draw).map_or(Found::Nowhere, Found::At)
        }
        Located::Draining => Found::Draining,
        Located::Nowhere => Found::Nowhere,
    }
}

/// `silos` without each of `avoided` in turn, unless nobody else is left.
fn without<P: PartialEq>(mut silos: Vec<P>, avoided: &[&P]) -> Vec<P> {
    for avoided in avoided {
        if silos.iter().any(|silo| silo != *avoided) {
            silos.retain(|silo| silo != *avoided);
        }
    }
    silos
}

#[cfg(test)]
mod tests {
    use alloc::vec;
    use alloc::vec::Vec;

    use teatro::system::Hosting::Draining;
    use teatro::system::Hosting::Open;
    use teatro::system::Hosting::Withdrawn;
    use teatro::system::Located;
    use teatro::system::Sharing::Each;
    use teatro::system::Sharing::One;

    use super::pick_advertiser;
    use super::without;

    #[test]
    fn avoided_silos_are_left_out_while_another_is_left() {
        let (me, from) = ('m', 'f');
        let left = |silos| without(silos, &[&me, &from]);
        assert_eq!(left(vec![from, 'x', me, 'y']), ['x', 'y']);
        assert_eq!(left(vec!['x', 'y']), ['x', 'y']);
        assert_eq!(left(vec![me, from]), [from], "the sender serves it");
        assert_eq!(left(vec![me]), [me]);
        assert_eq!(left(vec![]), Vec::<char>::new());
    }

    #[test]
    fn nobody_advertising_leaves_nobody() {
        assert_eq!(pick_advertiser::<char>([], 1, 0), Located::Nowhere);
        for sharing in [One, Each] {
            let withdrawn = [(1, Withdrawn, sharing, 'a')];
            assert_eq!(pick_advertiser(withdrawn, 1, 0), Located::Nowhere);
        }
    }

    #[test]
    fn current_versions_are_preferred() {
        let advertisers = [
            (1, Open, One, 'a'),
            (2, Open, One, 'b'),
            (3, Open, One, 'c'),
            (1, Open, One, 'd'),
        ];
        for draw in 0..8 {
            let picked = pick_advertiser(advertisers, 2, draw);
            assert!(matches!(picked, Located::At('b' | 'c')), "{picked:?}");
        }
    }

    #[test]
    fn older_versions_serve_when_none_is_current() {
        let advertisers = [(1, Open, One, 'a'), (2, Open, One, 'b')];
        for draw in 0..8 {
            let picked = pick_advertiser(advertisers, 3, draw);
            assert!(matches!(picked, Located::At('a' | 'b')), "{picked:?}");
        }
    }

    #[test]
    fn draws_spread_picks_over_every_candidate() {
        let advertisers = [
            (1, Open, One, 'a'),
            (1, Open, One, 'b'),
            (1, Open, One, 'c'),
        ];
        for silo in ['a', 'b', 'c'] {
            let picked = |draw| pick_advertiser(advertisers, 1, draw) == Located::At(silo);
            assert!((0..3).any(picked), "{silo} was never picked");
        }
    }

    #[test]
    fn any_draw_picks_someone() {
        let advertisers = [(1, Open, One, 'a'), (1, Open, One, 'b')];
        let picked = pick_advertiser(advertisers, 1, u64::MAX);
        assert!(matches!(picked, Located::At(_)), "{picked:?}");
    }

    #[test]
    fn draining_silos_are_told_of_only_when_none_is_open() {
        for sharing in [One, Each] {
            let drains = [(1, Withdrawn, sharing, 'b'), (1, Draining, sharing, 'a')];
            assert_eq!(pick_advertiser(drains, 2, 0), Located::Draining);
        }
        let older = [(3, Draining, One, 'a'), (1, Open, One, 'b')];
        assert_eq!(pick_advertiser(older, 2, 0), Located::At('b'));
    }

    #[test]
    fn a_set_holds_every_current_version_and_no_older_one() {
        let advertisers = [
            (1, Open, Each, 'a'),
            (2, Open, Each, 'b'),
            (3, Open, Each, 'c'),
        ];
        let set = |version| pick_advertiser(advertisers, version, 0);
        assert_eq!(set(2), Located::Among(vec!['b', 'c']));
        assert_eq!(set(4), Located::Among(vec!['a', 'b', 'c']));
    }

    #[test]
    fn a_set_of_one_silo_is_still_a_set() {
        let alone = [(1, Open, Each, 'a')];
        assert_eq!(pick_advertiser(alone, 1, 0), Located::Among(vec!['a']));
    }

    #[test]
    fn a_silo_that_advertises_twice_is_once_in_the_set() {
        let advertisers = [
            (1, Open, Each, 'a'),
            (1, Open, Each, 'b'),
            (1, Open, Each, 'a'),
        ];
        let set = pick_advertiser(advertisers, 1, 0);
        assert_eq!(set, Located::Among(vec!['a', 'b']));
    }

    #[test]
    fn draining_silos_are_left_out_of_the_set() {
        let advertisers = [
            (1, Draining, Each, 'a'),
            (1, Open, Each, 'b'),
            (1, Withdrawn, Each, 'c'),
            (1, Open, Each, 'd'),
        ];
        let set = pick_advertiser(advertisers, 1, 0);
        assert_eq!(set, Located::Among(vec!['b', 'd']));
    }

    #[test]
    fn those_that_hold_the_grain_alone_are_drawn_when_the_chosen_disagree() {
        let mixed = [
            (1, Open, Each, 'a'),
            (1, Open, One, 'b'),
            (1, Open, Each, 'c'),
            (1, Open, One, 'd'),
        ];
        let drawn = [0, 1, 2, 3].map(|draw| pick_advertiser(mixed, 1, draw));
        assert_eq!(drawn, ['b', 'd', 'b', 'd'].map(Located::At));
    }

    #[test]
    fn only_the_chosen_have_to_agree() {
        let advertisers = [
            (1, Open, One, 'a'),
            (2, Draining, One, 'b'),
            (2, Open, Each, 'c'),
        ];
        let set = pick_advertiser(advertisers, 2, 0);
        assert_eq!(set, Located::Among(vec!['c']));
        assert_eq!(pick_advertiser(advertisers, 3, 0), Located::At('a'));
    }
}

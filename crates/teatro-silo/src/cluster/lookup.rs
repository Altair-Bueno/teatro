use alloc::vec::Vec;

use teatro::system::Hosting;
use teatro::system::Located;

/// What a [`Locate`](teatro::system::Locate) answers when no silo holds the
/// grain, given the `advertisers` of it, each with the version it was built
/// with and what it advertises: an [open](Hosting::Open) one at the caller's
/// `version` or above if any, else any open one, chosen by `draw`, a random
/// number; without one, whether any other [drains](Hosting::Draining).
#[must_use]
pub fn pick_advertiser<T>(
    advertisers: impl IntoIterator<Item = (u16, Hosting, T)>,
    version: u16,
    draw: u64,
) -> Located<T> {
    let (mut current, mut older) = (Vec::new(), Vec::new());
    let mut none = Located::Nowhere;
    for (advertised, hosting, silo) in advertisers {
        match hosting {
            Hosting::Open if advertised >= version => current.push(silo),
            Hosting::Open => older.push(silo),
            Hosting::Draining => none = Located::Draining,
            Hosting::Withdrawn => {}
        }
    }
    let mut pool = if current.is_empty() { older } else { current };
    let picked = u64::try_from(pool.len())
        .ok()
        .and_then(|count| draw.checked_rem(count))
        .and_then(|at| usize::try_from(at).ok());
    match picked {
        Some(at) => Located::At(pool.swap_remove(at)),
        None => none,
    }
}

#[cfg(test)]
mod tests {
    use teatro::system::Hosting::Draining;
    use teatro::system::Hosting::Open;
    use teatro::system::Hosting::Withdrawn;
    use teatro::system::Located;

    use super::pick_advertiser;

    #[test]
    fn nobody_advertising_leaves_nobody() {
        assert_eq!(pick_advertiser::<char>([], 1, 0), Located::Nowhere);
        let withdrawn = [(1, Withdrawn, 'a')];
        assert_eq!(pick_advertiser(withdrawn, 1, 0), Located::Nowhere);
    }

    #[test]
    fn current_versions_are_preferred() {
        let advertisers = [
            (1, Open, 'a'),
            (2, Open, 'b'),
            (3, Open, 'c'),
            (1, Open, 'd'),
        ];
        for draw in 0..8 {
            let picked = pick_advertiser(advertisers, 2, draw);
            assert!(matches!(picked, Located::At('b' | 'c')), "{picked:?}");
        }
    }

    #[test]
    fn older_versions_serve_when_none_is_current() {
        let advertisers = [(1, Open, 'a'), (2, Open, 'b')];
        for draw in 0..8 {
            let picked = pick_advertiser(advertisers, 3, draw);
            assert!(matches!(picked, Located::At('a' | 'b')), "{picked:?}");
        }
    }

    #[test]
    fn draws_spread_picks_over_every_candidate() {
        let advertisers = [(1, Open, 'a'), (1, Open, 'b'), (1, Open, 'c')];
        for silo in ['a', 'b', 'c'] {
            let picked = |draw| pick_advertiser(advertisers, 1, draw) == Located::At(silo);
            assert!((0..3).any(picked), "{silo} was never picked");
        }
    }

    #[test]
    fn any_draw_picks_someone() {
        let advertisers = [(1, Open, 'a'), (1, Open, 'b')];
        let picked = pick_advertiser(advertisers, 1, u64::MAX);
        assert!(matches!(picked, Located::At(_)), "{picked:?}");
    }

    #[test]
    fn draining_silos_are_told_of_only_when_none_is_open() {
        let older = [(3, Draining, 'a'), (1, Open, 'b')];
        assert_eq!(pick_advertiser(older, 2, 0), Located::At('b'));
        let drains = [(1, Withdrawn, 'b'), (1, Draining, 'a')];
        assert_eq!(pick_advertiser(drains, 2, 0), Located::Draining);
    }
}

use alloc::vec::Vec;

/// Pick the silo a [`Locate`](teatro::system::Locate) answers when no silo
/// holds the grain, among the `advertisers` of it with the version they
/// were built with: one at the caller's `version` or above if any, else
/// any of them, chosen by `draw`, a random number; `None` when none
/// advertises it.
#[must_use]
pub fn pick_advertiser<T>(advertisers: Vec<(u16, T)>, version: u16, draw: u64) -> Option<T> {
    let (current, older): (Vec<_>, Vec<_>) = advertisers
        .into_iter()
        .partition(|&(advertised, _)| advertised >= version);
    let mut pool = if current.is_empty() { older } else { current };
    let count = u64::try_from(pool.len()).ok().filter(|&count| count > 0)?;
    let at = usize::try_from(draw % count).ok()?;
    Some(pool.swap_remove(at).1)
}

#[cfg(test)]
mod tests {
    use alloc::vec;
    use alloc::vec::Vec;

    use super::pick_advertiser;

    #[test]
    fn nobody_advertising_leaves_nobody() {
        assert_eq!(pick_advertiser::<char>(Vec::new(), 1, 0), None);
    }

    #[test]
    fn current_versions_are_preferred() {
        let advertisers = vec![(1, 'a'), (2, 'b'), (3, 'c'), (1, 'd')];
        for draw in 0..8 {
            let picked = pick_advertiser(advertisers.clone(), 2, draw);
            assert!(matches!(picked, Some('b' | 'c')), "{picked:?}");
        }
    }

    #[test]
    fn older_versions_serve_when_none_is_current() {
        let advertisers = vec![(1, 'a'), (2, 'b')];
        for draw in 0..8 {
            let picked = pick_advertiser(advertisers.clone(), 3, draw);
            assert!(matches!(picked, Some('a' | 'b')), "{picked:?}");
        }
    }

    #[test]
    fn draws_spread_picks_over_every_candidate() {
        let advertisers = vec![(1, 'a'), (1, 'b'), (1, 'c')];
        let mut picked: Vec<char> = (0..3)
            .filter_map(|draw| pick_advertiser(advertisers.clone(), 1, draw))
            .collect();
        picked.sort_unstable();
        assert_eq!(picked, vec!['a', 'b', 'c']);
    }

    #[test]
    fn any_draw_picks_someone() {
        let advertisers = vec![(1, 'a'), (1, 'b')];
        assert!(pick_advertiser(advertisers, 1, u64::MAX).is_some());
    }
}

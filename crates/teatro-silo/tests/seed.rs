//! Seeds and the ids drawn from them.

use std::collections::HashSet;

use teatro_silo::Domain;
use teatro_silo::Seed;

const SEED: Seed = Seed::from_bytes([0xab; 16]);

const DOMAINS: [Domain; 6] = [
    Domain::CallId,
    Domain::Incarnation,
    Domain::Session,
    Domain::Lease,
    Domain::Locate,
    Domain::Pace,
];

#[test]
fn the_same_inputs_mix_to_the_same_value() {
    let again = Seed::from_bytes([0xab; 16]);
    assert_eq!(
        SEED.mix(Domain::Locate, &[1, 2, 3]),
        again.mix(Domain::Locate, &[1, 2, 3])
    );
}

#[test]
fn the_same_seed_draws_the_same_ids() {
    let mut one = SEED.draws(Domain::CallId);
    let mut other = SEED.draws(Domain::CallId);
    for _ in 0..16 {
        assert_eq!(one.draw(), other.draw());
    }
}

#[test]
fn other_inputs_mix_to_other_values() {
    let mixed = [
        SEED.mix(Domain::Pace, &[]),
        SEED.mix(Domain::Pace, &[0]),
        SEED.mix(Domain::Pace, &[0, 0]),
        SEED.mix(Domain::Pace, &[1]),
    ];
    let distinct: HashSet<u64> = mixed.into_iter().collect();
    assert_eq!(distinct.len(), mixed.len(), "{mixed:?}");
}

#[test]
fn other_bytes_mix_to_other_values() {
    let mixed = [
        SEED.mix_bytes(Domain::Locate, &[7], b""),
        SEED.mix_bytes(Domain::Locate, &[7], b"k"),
        SEED.mix_bytes(Domain::Locate, &[7], b"j"),
        SEED.mix_bytes(Domain::Locate, &[7], b"kk"),
        SEED.mix_bytes(Domain::Locate, &[8], b"k"),
        SEED.mix(Domain::Locate, &[7]),
    ];
    let distinct: HashSet<u64> = mixed.into_iter().collect();
    assert_eq!(distinct.len(), mixed.len(), "{mixed:?}");
    assert_eq!(
        SEED.mix_bytes(Domain::Locate, &[7], b"k"),
        SEED.mix_bytes(Domain::Locate, &[7], b"k")
    );
}

#[test]
fn every_domain_mixes_and_draws_apart() {
    let mixed: HashSet<u64> = DOMAINS
        .iter()
        .map(|domain| SEED.mix(*domain, &[7]))
        .collect();
    assert_eq!(mixed.len(), DOMAINS.len());
    let drawn: HashSet<u64> = DOMAINS
        .iter()
        .map(|domain| SEED.draws(*domain).draw())
        .collect();
    assert_eq!(drawn.len(), DOMAINS.len());
}

#[test]
fn other_seeds_mix_to_other_values() {
    let other = Seed::from_bytes([0xac; 16]);
    assert_ne!(
        SEED.mix(Domain::Incarnation, &[]),
        other.mix(Domain::Incarnation, &[])
    );
    assert_ne!(
        SEED.draws(Domain::CallId).draw(),
        other.draws(Domain::CallId).draw()
    );
}

#[test]
fn children_differ_from_each_other_and_their_parent() {
    let parent = SEED.mix(Domain::Incarnation, &[]);
    let children: Vec<u64> = (0..8)
        .map(|n| SEED.child(n).mix(Domain::Incarnation, &[]))
        .collect();
    let distinct: HashSet<u64> = children.iter().copied().chain([parent]).collect();
    assert_eq!(distinct.len(), children.len() + 1, "{children:?}");
    assert_eq!(
        SEED.child(3).mix(Domain::Incarnation, &[]),
        children[3],
        "a child is fixed by its parent and its number"
    );
}

#[test]
fn debug_hides_the_key() {
    let shown = [
        format!("{SEED:?}"),
        format!("{:?}", SEED.draws(Domain::CallId)),
    ];
    for shown in shown {
        assert!(!shown.contains("171"), "{shown}");
        assert!(!shown.to_lowercase().contains("ab"), "{shown}");
    }
}

#[test]
fn a_hundred_thousand_draws_never_repeat() {
    let mut draws = SEED.draws(Domain::CallId);
    let ids: HashSet<u64> = (0..100_000).map(|_| draws.draw()).collect();
    assert_eq!(ids.len(), 100_000);
}

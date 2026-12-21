//! The incarnation a listener takes from its seed.

use core::net::SocketAddr;

use teatro_silo::Domain;
use teatro_silo::Seed;
use teatro_tonic::Listener;
use teatro_tonic::TonicConfig;

fn localhost() -> TonicConfig {
    TonicConfig::builder()
        .bind(SocketAddr::from(([127, 0, 0, 1], 0)))
        .build()
}

#[test]
fn a_seed_fixes_the_incarnation() {
    let seed = Seed::from_bytes([3; 16]);
    let one = Listener::bind(&localhost(), seed).unwrap();
    let again = Listener::bind(&localhost(), seed).unwrap();
    assert_eq!(one.me().incarnation, again.me().incarnation);
    assert_eq!(one.me().incarnation, seed.mix(Domain::Incarnation, &[]));
}

#[test]
fn other_seeds_give_other_incarnations() {
    let one = Listener::bind(&localhost(), Seed::from_bytes([3; 16])).unwrap();
    let other = Listener::bind(&localhost(), Seed::from_bytes([4; 16])).unwrap();
    assert_ne!(one.me().incarnation, other.me().incarnation);
}

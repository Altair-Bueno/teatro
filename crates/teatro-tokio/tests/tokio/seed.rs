//! Seeds drawn from the operating system.

use teatro_silo::Domain;

#[test]
fn every_seed_drawn_is_another() {
    let one = teatro_tokio::seed().unwrap();
    let other = teatro_tokio::seed().unwrap();
    assert_ne!(
        one.mix(Domain::Incarnation, &[]),
        other.mix(Domain::Incarnation, &[])
    );
    assert_ne!(
        one.draws(Domain::Session).draw(),
        other.draws(Domain::Session).draw()
    );
}

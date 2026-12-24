//! What a border's table of attributes lists.

use teatro_router::authenticate::Attributes;
use teatro_router::authenticate::Identity;
use teatro_router::authorize::AttributeTable;
use teatro_router_fixtures::peers::EIGHT;
use teatro_router_fixtures::peers::SEVEN;
use teatro_router_fixtures::peers::STRANGER;
use teatro_router_fixtures::peers::having;
use teatro_router_fixtures::silo::Plant;

#[test]
fn a_revoked_peer_has_no_attributes_and_an_unknown_one_none_to_name() {
    let table = AttributeTable::<Plant>::new()
        .revoke(SEVEN)
        .attribute(SEVEN, "role", "device")
        .attribute(EIGHT, "role", "device");
    let of = |identity: &str| table.attributes(&Identity(identity.as_bytes().to_vec()));
    assert_eq!(of(SEVEN), None);
    assert_eq!(of(EIGHT), Some(having(&[("role", "device")])));
    assert_eq!(of(STRANGER), Some(Attributes::default()));
}

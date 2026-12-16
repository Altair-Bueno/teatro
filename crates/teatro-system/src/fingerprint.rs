//! Fingerprints on the wire are their raw 64-bit hash.
#![expect(
    clippy::redundant_pub_crate,
    reason = "rustc's unreachable_pub asks for the opposite"
)]

use serde::Deserialize as _;
use serde::Deserializer;
use serde::Serialize as _;
use serde::Serializer;
use teatro_core::runtime::Fingerprint;

#[expect(
    clippy::trivially_copy_pass_by_ref,
    reason = "serde's `with` calls this with a reference"
)]
pub(super) fn serialize<S: Serializer>(
    fingerprint: &Fingerprint,
    serializer: S,
) -> Result<S::Ok, S::Error> {
    fingerprint.get().serialize(serializer)
}

pub(super) fn deserialize<'de, D: Deserializer<'de>>(
    deserializer: D,
) -> Result<Fingerprint, D::Error> {
    u64::deserialize(deserializer).map(Fingerprint::from)
}

//! Why a call has no reply is whether it was refused, on the wire.
#![expect(
    clippy::redundant_pub_crate,
    reason = "rustc's unreachable_pub asks for the opposite"
)]

use serde::Deserialize as _;
use serde::Deserializer;
use serde::Serialize as _;
use serde::Serializer;
use teatro_core::CallError;

#[expect(
    clippy::trivially_copy_pass_by_ref,
    reason = "serde's `with` calls this with a reference"
)]
pub(super) fn serialize<S: Serializer>(
    error: &CallError,
    serializer: S,
) -> Result<S::Ok, S::Error> {
    let refused = match error {
        CallError::Refused => true,
        CallError::NoReply => false,
    };
    refused.serialize(serializer)
}

pub(super) fn deserialize<'de, D: Deserializer<'de>>(
    deserializer: D,
) -> Result<CallError, D::Error> {
    bool::deserialize(deserializer).map(|refused| {
        if refused {
            CallError::Refused
        } else {
            CallError::NoReply
        }
    })
}

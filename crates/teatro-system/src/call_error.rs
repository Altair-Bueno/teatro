//! Why a call has no reply, as one number on the wire: 0 for no reply, 1 for a
//! refusal and 2 for one for want of room. The first two are the bytes a
//! format such as postcard wrote for the `bool` of an older version.
#![expect(
    clippy::redundant_pub_crate,
    reason = "rustc's unreachable_pub asks for the opposite"
)]

use serde::Deserialize as _;
use serde::Deserializer;
use serde::Serialize as _;
use serde::Serializer;
use serde::de::Error as _;
use serde::de::Unexpected;
use teatro_core::CallError;
use teatro_core::Refusal;

#[expect(
    clippy::trivially_copy_pass_by_ref,
    reason = "serde's `with` calls this with a reference"
)]
pub(super) fn serialize<S: Serializer>(
    error: &CallError,
    serializer: S,
) -> Result<S::Ok, S::Error> {
    let number: u8 = match error {
        CallError::NoReply => 0,
        CallError::Refused(Refusal::Other) => 1,
        CallError::Refused(Refusal::Full) => 2,
    };
    number.serialize(serializer)
}

pub(super) fn deserialize<'de, D: Deserializer<'de>>(
    deserializer: D,
) -> Result<CallError, D::Error> {
    match u8::deserialize(deserializer)? {
        0 => Ok(CallError::NoReply),
        1 => Ok(CallError::Refused(Refusal::Other)),
        2 => Ok(CallError::Refused(Refusal::Full)),
        number => Err(D::Error::invalid_value(
            Unexpected::Unsigned(number.into()),
            &"0, 1 or 2",
        )),
    }
}

#[cfg(test)]
mod tests {
    use alloc::format;
    use alloc::string::String;
    use alloc::vec::Vec;

    use serde::Deserialize;
    use serde::Serialize;
    use teatro_core::CallError;
    use teatro_core::Refusal;

    #[derive(Debug, PartialEq, Serialize, Deserialize)]
    struct Told(#[serde(with = "super")] CallError);

    const ERRORS: [CallError; 3] = [
        CallError::NoReply,
        CallError::Refused(Refusal::Other),
        CallError::Refused(Refusal::Full),
    ];

    fn read(byte: u8) -> Option<CallError> {
        postcard::from_bytes(&[byte]).ok().map(|Told(error)| error)
    }

    /// What a link a user writes may put on a wire, so a change keeps silos
    /// of the old and the new version apart.
    #[test]
    fn errors_keep_their_encoding() {
        let written: Vec<String> = ERRORS
            .into_iter()
            .map(|error| {
                let bytes = postcard::to_allocvec(&Told(error)).unwrap();
                format!("{error:?}: {bytes:02x?}\n")
            })
            .collect();

        insta::assert_snapshot!(written.concat());
    }

    #[test]
    fn errors_cross() {
        for error in ERRORS {
            let bytes = postcard::to_allocvec(&Told(error)).unwrap();
            assert_eq!(postcard::from_bytes(&bytes), Ok(Told(error)));
        }
    }

    /// An older version writes the `bool` of whether the call was refused,
    /// and can read nothing but that.
    #[test]
    fn the_bools_of_an_older_version_read_as_before() {
        let written = |refused: bool| postcard::to_allocvec(&refused).unwrap();
        assert_eq!(read(written(false)[0]), Some(CallError::NoReply));
        assert_eq!(
            read(written(true)[0]),
            Some(CallError::Refused(Refusal::Other))
        );
        let full = postcard::to_allocvec(&Told(CallError::Refused(Refusal::Full))).unwrap();
        assert!(postcard::from_bytes::<bool>(&full).is_err());
    }

    #[test]
    fn unknown_numbers_are_errors() {
        for byte in 3..=u8::MAX {
            assert_eq!(read(byte), None, "{byte}");
        }
    }
}

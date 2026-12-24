//! What [`Postcard`] writes, it reads back, and what does not fit or is cut
//! short is an error.

use teatro_core::runtime::Decode as _;
use teatro_core::runtime::Encode as _;
use teatro_postcard::Postcard;

#[test]
fn a_value_makes_the_round_trip() {
    let value = (300_u32, String::from("seven"));
    let mut buf = [0; 16];

    let written = Postcard.encode(&value, &mut buf);

    let read = written.and_then(|len| Postcard.decode(&buf[..len]));
    assert_eq!(read, Ok(value));
}

#[test]
fn a_buffer_that_is_too_small_is_an_error() {
    let mut buf = [0; 3];

    let written = Postcard.encode("seven", &mut buf);

    assert_eq!(written, Err(postcard::Error::SerializeBufferFull));
}

#[test]
fn truncated_bytes_are_an_error() {
    let mut buf = [0; 16];
    let written = Postcard.encode("seven", &mut buf);

    let read: Result<String, _> = written.and_then(|len| Postcard.decode(&buf[..len - 1]));

    assert_eq!(read, Err(postcard::Error::DeserializeUnexpectedEnd));
}

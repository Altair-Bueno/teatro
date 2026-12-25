//! Through JSON and through `MessagePack`, what [`Serde`] writes it reads back,
//! and what does not fit, is broken or is cut short is an error.

extern crate alloc;

use alloc::collections::BTreeMap;
use core::error::Error as _;
use core::fmt::Debug;
use core::num::NonZeroU64;
use core::num::NonZeroU128;
use core::time::Duration;
use std::io::Write;

use rstest::rstest;
use serde::Deserialize;
use serde::Serialize;
use teatro_core::CallError;
use teatro_core::Refusal;
use teatro_core::runtime::Codec;
use teatro_core::runtime::Decode;
use teatro_core::runtime::Encode;
use teatro_core::runtime::Fingerprint;
use teatro_serde::Error;
use teatro_serde::Serde;
use teatro_system::Continuation;
use teatro_system::Frame;
use teatro_system::Header;
use teatro_system::Kind;
use teatro_system::TraceContext;
use teatro_system::Wanted;

type Json = Serde<
    fn(&mut dyn Write) -> serde_json::Serializer<&mut dyn Write>,
    fn(&[u8]) -> serde_json::Deserializer<serde_json::de::SliceRead<'_>>,
>;

type MessagePack = Serde<
    fn(&mut dyn Write) -> rmp_serde::Serializer<&mut dyn Write>,
    fn(&[u8]) -> rmp_serde::Deserializer<rmp_serde::decode::ReadRefReader<'_, [u8]>>,
>;

fn pack_serializer(out: &mut dyn Write) -> rmp_serde::Serializer<&mut dyn Write> {
    rmp_serde::Serializer::new(out)
}

fn pack_deserializer(
    bytes: &[u8],
) -> rmp_serde::Deserializer<rmp_serde::decode::ReadRefReader<'_, [u8]>> {
    rmp_serde::Deserializer::from_read_ref(bytes)
}

const JSON: Json = Serde::new(
    |out| serde_json::Serializer::new(out),
    |bytes| serde_json::Deserializer::from_slice(bytes),
);
const MESSAGE_PACK: MessagePack = Serde::new(pack_serializer, pack_deserializer);

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
struct Order {
    id: u64,
    customer: String,
    lines: Vec<(String, u16)>,
    note: Option<String>,
}

fn order() -> Order {
    Order {
        id: 7,
        customer: "Ada".into(),
        lines: vec![("tea".into(), 2), ("milk".into(), 3)],
        note: Some("at the door".into()),
    }
}

fn frame(trace: Option<TraceContext>) -> Frame<Vec<u8>, u32> {
    Frame {
        header: Header {
            interface: Fingerprint::from(11),
            version: 12,
            message: Fingerprint::from(13),
            kind: Kind::NoReply(14, CallError::Refused(Refusal::Other)),
            ttl: Some(Duration::new(15, 16)),
            waits: Some(Duration::new(17, 18)),
            leave: Some(Duration::new(19, 20)),
            hops: 21,
            trace,
        },
        key: vec![22, 23],
        payload: vec![24, 25, 26],
        continuation: Some(Continuation {
            interface: Fingerprint::from(27),
            version: 28,
            key: vec![29],
            message: Fingerprint::from(30),
            context: vec![31, 32],
            wanted: Wanted::Acknowledgement,
        }),
        peer: Some(33),
        id: None,
    }
}

fn trace() -> Option<TraceContext> {
    Some(TraceContext {
        trace: NonZeroU128::new(u128::from(u64::MAX) + 34)?,
        span: NonZeroU64::new(35)?,
        flags: 36,
    })
}

/// The encoding of `value`, in a buffer with room to spare.
fn encoded<C: Encode<T>, T>(codec: &C, value: &T) -> Result<Vec<u8>, C::Error> {
    let mut buf = vec![0; 1024];
    let written = codec.encode(value, &mut buf)?;
    buf.truncate(written);
    Ok(buf)
}

fn round_trip<C, T>(codec: &C, value: &T) -> Result<(), C::Error>
where
    C: Encode<T> + Decode<T>,
    T: PartialEq + Debug,
{
    let bytes = encoded(codec, value)?;
    assert_eq!(&codec.decode(&bytes)?, value);
    Ok(())
}

#[rstest]
#[case::json(JSON)]
#[case::message_pack(MESSAGE_PACK)]
fn a_frame_and_a_message_make_the_round_trip<C>(
    #[case] codec: C,
) -> Result<(), Box<dyn core::error::Error>>
where
    C: Encode<Frame<Vec<u8>, u32>> + Decode<Frame<Vec<u8>, u32>> + Encode<Order> + Decode<Order>,
    <C as Codec>::Error: core::error::Error + 'static,
{
    assert!(trace().is_some());
    round_trip(&codec, &frame(trace()))?;
    round_trip(&codec, &frame(None))?;
    round_trip(&codec, &order())?;
    Ok(())
}

fn assert_buffer_bounds<S, D, SE, DE>(codec: &Serde<S, D>) -> Result<(), Error<SE, DE>>
where
    Serde<S, D>: Encode<Order> + Codec<Error = Error<SE, DE>>,
    SE: Debug,
    DE: Debug,
{
    let value = order();
    let needed = encoded(codec, &value)?.len();

    for room in 0..needed {
        let written = codec.encode(&value, &mut vec![0; room]);
        assert!(
            matches!(written, Err(Error::Encode(_))),
            "{room}: {written:?}"
        );
    }
    assert_eq!(codec.encode(&value, &mut vec![0; needed])?, needed);
    Ok(())
}

#[test]
fn only_a_buffer_that_holds_the_whole_encoding_is_accepted()
-> Result<(), Box<dyn core::error::Error>> {
    assert_buffer_bounds(&JSON)?;
    assert_buffer_bounds(&MESSAGE_PACK)?;
    Ok(())
}

fn assert_decode_errors<S, D, SE, DE>(codec: &Serde<S, D>) -> Result<(), Error<SE, DE>>
where
    Serde<S, D>: Encode<Order> + Decode<Order> + Codec<Error = Error<SE, DE>>,
    SE: core::error::Error + 'static,
    DE: core::error::Error + 'static,
{
    let bytes = encoded(codec, &order())?;
    let cut = (0..bytes.len()).map(|len| &bytes[..len]);
    // 0xc1 starts no value in either format.
    for broken in cut.chain([&[0xc1_u8, 0, 0][..]]) {
        let read: Result<Order, _> = codec.decode(broken);

        assert!(
            matches!(read, Err(Error::Decode(_))),
            "{broken:?}: {read:?}"
        );
        let error = read.err();
        assert_eq!(
            error.as_ref().map(ToString::to_string).as_deref(),
            Some("could not decode")
        );
        let source = error.as_ref().and_then(Error::source);
        assert_eq!(source.map(<dyn core::error::Error>::is::<DE>), Some(true));
    }
    Ok(())
}

#[test]
fn broken_and_truncated_bytes_are_a_decoding_error() -> Result<(), Box<dyn core::error::Error>> {
    assert_decode_errors(&JSON)?;
    assert_decode_errors(&MESSAGE_PACK)?;
    Ok(())
}

#[test]
fn a_value_the_format_cannot_hold_is_an_encoding_error() {
    // JSON has no map whose keys are sequences.
    let value = BTreeMap::from([((1_u8, 2_u8), 3_u8)]);

    let written = JSON.encode(&value, &mut [0; 64]);

    assert!(matches!(written, Err(Error::Encode(_))), "{written:?}");
    let error = written.err();
    assert_eq!(
        error.as_ref().map(ToString::to_string).as_deref(),
        Some("could not encode")
    );
    let source = error.as_ref().and_then(Error::source);
    assert_eq!(
        source.map(<dyn core::error::Error>::is::<serde_json::Error>),
        Some(true)
    );
}

#[test]
fn bytes_left_over_after_the_value_are_ignored() -> Result<(), Box<dyn core::error::Error>> {
    let mut bytes = encoded(&JSON, &order())?;
    bytes.push(b'x');

    let read: Order = JSON.decode(&bytes)?;

    assert_eq!(read, order());
    Ok(())
}

fn assert_cluster_codec<C: Codec + Copy + Debug + Send + Sync + 'static>() {}

#[test]
fn the_codec_is_what_a_cluster_asks_for_and_can_be_named() {
    // Neither error is `Clone`.
    assert_cluster_codec::<Json>();
    assert_cluster_codec::<MessagePack>();
}

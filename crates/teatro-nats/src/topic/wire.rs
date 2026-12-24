//! How an item of a topic lies in a stream: its topic and key in the subject,
//! what teatro says about it in the headers, and the encoded item alone in the
//! body.

use alloc::format;
use alloc::string::String;
use alloc::string::ToString as _;

use async_nats::HeaderMap;
use async_nats::header::HeaderName;
use async_nats::header::NATS_EXPECTED_STREAM;
use async_nats::header::NATS_MESSAGE_ID;
use teatro::GrainInterface;
use teatro::runtime::Decode;
use teatro::runtime::Encode;
use teatro::runtime::Fingerprint;
use teatro::system::Publish;
use teatro::system::Topic;
use teatro::system::TopicApi;
use teatro::system::TraceContext;

use crate::headers::INTERFACE;
use crate::headers::MESSAGE;
use crate::headers::TRACE;
use crate::headers::VERSION;
use crate::headers::digits;
use crate::wire::encode;

/// The subject of the items of topic `T` published on `key`,
/// `{prefix}.{fingerprint of the topic}.k{key in hex}`; `None` when the key
/// cannot be encoded in `max_key_len` bytes.
///
/// The `k` keeps the subject valid when the encoded key is empty, as in the
/// subjects of the store.
pub(super) fn subject<T, C>(
    prefix: &str,
    codec: &C,
    key: &T::Key,
    initial_buffer_len: usize,
    max_key_len: usize,
) -> Option<String>
where
    T: Topic,
    C: Encode<T::Key>,
{
    let key = encode(codec, key, initial_buffer_len, max_key_len)?;
    let topic = topic::<T>().get();
    Some(format!("{prefix}.{topic:016x}.k{}", hex::encode(key)))
}

/// The subjects of the items of topic `T`, whatever their key.
pub(super) fn filter<T: Topic>(prefix: &str) -> String {
    format!("{prefix}.{:016x}.*", topic::<T>().get())
}

/// The key of the items under `subject`; `None` when it is not a subject of
/// topic `T`, or `codec` cannot decode the key.
pub(super) fn key<T, C>(codec: &C, subject: &str) -> Option<T::Key>
where
    T: Topic,
    C: Decode<T::Key>,
{
    let (rest, key) = subject.rsplit_once('.')?;
    let (_, named) = rest.rsplit_once('.')?;
    if digits(named)? != topic::<T>().get() {
        return None;
    }
    let key = hex::decode(key.strip_prefix('k')?).ok()?;
    codec.decode(&key).ok()
}

/// The item in the body `payload`; `None` when `codec` cannot decode it.
pub(super) fn item<T, C>(codec: &C, payload: &[u8]) -> Option<T::Item>
where
    T: Topic,
    C: Decode<T::Item>,
{
    codec.decode(payload).ok()
}

/// The headers of an item of topic `T` with the unique `id`, for the stream
/// named `stream` only, published from the span `trace`.
pub(super) fn headers<T: Topic>(id: &str, stream: &str, trace: Option<TraceContext>) -> HeaderMap {
    let mut headers = HeaderMap::new();
    headers.insert(NATS_MESSAGE_ID, id);
    headers.insert(NATS_EXPECTED_STREAM, stream);
    let mut set = |name, value: String| {
        headers.insert(HeaderName::from_static(name), value.as_str());
    };
    set(INTERFACE, format!("{:016x}", topic::<T>().get()));
    set(
        VERSION,
        <TopicApi<T> as GrainInterface>::VERSION.to_string(),
    );
    let message = Fingerprint::message::<Publish<T>>().get();
    set(MESSAGE, format!("{message:016x}"));
    if let Some(trace) = trace {
        set(TRACE, trace.to_string());
    }
    headers
}

const fn topic<T: Topic>() -> Fingerprint {
    Fingerprint::interface::<TopicApi<T>>()
}

#[cfg(test)]
mod tests {
    use core::num::NonZeroU64;
    use core::num::NonZeroU128;

    use rstest::rstest;
    use teatro::system::Topic;
    use teatro::system::TraceContext;
    use teatro_postcard::Postcard;

    use super::filter;
    use super::headers;
    use super::item;
    use super::key;
    use super::subject;
    use crate::golden::written;
    use crate::wire::encode;

    const PREFIX: &str = "teatro.topic";

    struct Chatter;

    impl Topic for Chatter {
        const NAMESPACE: &'static str = "nats.topic.chatter";
        type Key = String;
        type Item = String;
    }

    /// A topic with a single stream, whose key encodes as nothing.
    struct News;

    impl Topic for News {
        const NAMESPACE: &'static str = "nats.topic.news";
        type Key = ();
        type Item = u32;
    }

    fn chatter(key: &str) -> Option<String> {
        subject::<Chatter, _>(PREFIX, &Postcard, &key.to_owned(), 1, 16)
    }

    /// Silos of two versions share a stream while a cluster is updated. One
    /// that writes another subject than its peers pull from publishes items
    /// that nobody hears.
    #[test]
    fn subjects_keep_their_layout() {
        let lines = [
            chatter("left").unwrap(),
            filter::<Chatter>(PREFIX),
            subject::<News, _>(PREFIX, &Postcard, &(), 1, 16).unwrap(),
            filter::<News>(PREFIX),
        ];

        insta::assert_snapshot!(lines.join("\n"));
    }

    #[test]
    fn items_keep_their_headers_and_body() {
        let trace = TraceContext {
            trace: NonZeroU128::new(1).unwrap(),
            span: NonZeroU64::new(2).unwrap(),
            flags: 1,
        };
        let body = encode(&Postcard, &"hi".to_owned(), 1, 16).unwrap();
        let lines = [
            written(
                "traced",
                &headers::<Chatter>("id", "items", Some(trace)),
                &body,
            ),
            written("untraced", &headers::<Chatter>("id", "items", None), &body),
        ];

        insta::assert_snapshot!(lines.concat());
    }

    #[rstest]
    #[case::empty("")]
    #[case::plain("left")]
    #[case::no_token("a.b *>")]
    fn keys_read_back_as_written(#[case] name: &str) {
        let subject = chatter(name).unwrap();
        assert_eq!(
            key::<Chatter, _>(&Postcard, &subject).as_deref(),
            Some(name)
        );
    }

    #[test]
    fn keys_that_encode_as_nothing_read_back() {
        let subject = subject::<News, _>(PREFIX, &Postcard, &(), 1, 16).unwrap();
        assert_eq!(key::<News, _>(&Postcard, &subject), Some(()));
    }

    #[test]
    fn keys_above_the_limit_have_no_subject() {
        assert_eq!(chatter(&"x".repeat(16)), None);
        assert!(chatter(&"x".repeat(15)).is_some());
    }

    #[test]
    fn subjects_of_other_topics_name_no_key() {
        let news = subject::<News, _>(PREFIX, &Postcard, &(), 1, 16).unwrap();
        assert_eq!(key::<Chatter, _>(&Postcard, &news), None);
        let left = chatter("left").unwrap();
        for broken in [
            left.replace(".k", "."),
            format!("{left}0"),
            "k046c656674".to_owned(),
        ] {
            assert_eq!(key::<Chatter, _>(&Postcard, &broken), None, "{broken}");
        }
    }

    #[test]
    fn items_read_back_as_written() {
        let body = encode(&Postcard, &"hi".to_owned(), 1, 16).unwrap();
        assert_eq!(item::<Chatter, _>(&Postcard, &body).as_deref(), Some("hi"));
        assert_eq!(item::<Chatter, _>(&Postcard, &[9]), None);
    }
}

use core::fmt;
use core::marker::PhantomData;

use teatro_core::runtime::{Decode, DecodeError, DecodeRequest, Fingerprint};
use teatro_core::{Accepts, Anywhere, GrainInterface, Message};

/// A typed stream namespace, such as dead letters of devices.
pub trait Topic: 'static {
    /// Stable name of the namespace.
    const NAMESPACE: &'static str;
    /// Identity of one stream inside the namespace.
    type Key: Clone + Eq + fmt::Debug + 'static;
    /// Items published on the stream.
    type Item: 'static;
}

/// The streams of topic `T`, one stream grain per key. Backed by a local
/// broadcast, MQTT, Kafka or anything else.
pub struct TopicApi<T>(PhantomData<fn() -> T>);

impl<T> fmt::Debug for TopicApi<T> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("TopicApi")
    }
}

impl<T: Topic> GrainInterface for TopicApi<T> {
    const NAME: &'static str = T::NAMESPACE;
    const VERSION: u16 = 1;
    type Key = T::Key;
    type Request = Publish<T>;
    type Placement = Anywhere;
}

/// Publish an item on the stream.
#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
#[cfg_attr(
    feature = "serde",
    serde(
        transparent,
        bound(
            serialize = "T::Item: serde::Serialize",
            deserialize = "T::Item: serde::Deserialize<'de>"
        )
    )
)]
pub struct Publish<T: Topic>(pub T::Item);

impl<T: Topic<Item: fmt::Debug>> fmt::Debug for Publish<T> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_tuple("Publish").field(&self.0).finish()
    }
}

impl<T: Topic> Message for Publish<T> {
    const NAME: &'static str = "teatro.topic.publish";
    type Reply = ();
}

impl<T: Topic> Accepts<Publish<T>> for TopicApi<T> {}

impl<T: Topic, D: Decode<Publish<T>>> DecodeRequest<D> for TopicApi<T> {
    fn decode_request(
        codec: &D,
        message: Fingerprint,
        payload: &[u8],
    ) -> Result<Publish<T>, DecodeError<D::Error>> {
        if message == Fingerprint::message::<Publish<T>>() {
            codec.decode(payload).map_err(DecodeError::Codec)
        } else {
            Err(DecodeError::UnknownMessage)
        }
    }
}

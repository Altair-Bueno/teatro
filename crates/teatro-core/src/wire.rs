use crate::GrainInterface;
use crate::identity::Fingerprint;
use crate::runtime::DecodeError;

/// A wire format. Its failures stay inside the runtime: grains only ever see
/// [`Undelivered`](crate::Undelivered) or [`NoReply`](crate::NoReply).
pub trait Codec {
    /// Why encoding or decoding failed.
    type Error;
}

/// Encodes values of type `T` into a caller-supplied buffer.
///
/// Codecs implement it for every type they support, typically with a blanket
/// impl over their serialisation trait. A runtime's messaging context
/// requires it for the messages and keys it sends, so a silo whose codec
/// cannot encode a message cannot register a grain that sends it:
///
/// ```compile_fail,E0277
/// use teatro_core::runtime::{Codec, Encode};
///
/// struct Bytes;
/// impl Codec for Bytes {
///     type Error = ();
/// }
/// impl Encode<[u8]> for Bytes {
///     fn encode(&self, value: &[u8], buf: &mut [u8]) -> Result<usize, ()> {
///         buf.get_mut(..value.len()).ok_or(())?.copy_from_slice(value);
///         Ok(value.len())
///     }
/// }
///
/// // What a messaging context does with every message it sends remotely.
/// fn over_the_wire<D: Encode<M>, M>(codec: &D, msg: &M) {
///     let _ = codec.encode(msg, &mut [0; 64]);
/// }
///
/// // A handle to an in-process resource has no encoding.
/// struct Handoff(std::rc::Rc<()>);
/// over_the_wire(&Bytes, &Handoff(std::rc::Rc::new(())));
/// ```
pub trait Encode<T: ?Sized>: Codec {
    /// Write `value` into `buf` and return the number of bytes written.
    ///
    /// # Errors
    ///
    /// Fails if `value` cannot be represented or `buf` is too small.
    fn encode(&self, value: &T, buf: &mut [u8]) -> Result<usize, Self::Error>;
}

/// Decodes values of type `T` from a byte slice.
pub trait Decode<T>: Codec {
    /// Read a `T` from `bytes`.
    ///
    /// # Errors
    ///
    /// Fails if `bytes` is not a valid encoding of `T`.
    fn decode(&self, bytes: &[u8]) -> Result<T, Self::Error>;
}

/// Decodes the mailbox of an interface from incoming frames. Generated per
/// interface next to [`LocalDispatch`](crate::runtime::LocalDispatch).
pub trait DecodeRequest<D: Codec>: GrainInterface {
    /// Decode the message identified by `message` into the mailbox enum.
    ///
    /// # Errors
    ///
    /// Fails if the interface does not accept `message` or the payload is
    /// invalid.
    fn decode_request(
        codec: &D,
        message: Fingerprint,
        payload: &[u8],
    ) -> Result<Self::Request, DecodeError<D::Error>>;

    /// Decode the outcome of a call made with
    /// [`LocalCallInto`](crate::LocalCallInto) into the
    /// [`Outcome`](crate::Outcome) message identified by `message`: its
    /// caller-supplied `context`, and the encoded reply, or `None` when the
    /// call produced none.
    ///
    /// # Errors
    ///
    /// Fails if `message` is not an outcome this interface accepts, or the
    /// context or reply is invalid.
    fn decode_outcome(
        codec: &D,
        message: Fingerprint,
        context: &[u8],
        reply: Option<&[u8]>,
    ) -> Result<Self::Request, DecodeError<D::Error>> {
        let _ = (codec, message, context, reply);
        Err(DecodeError::UnknownMessage)
    }

    /// Decode an item published on a topic this grain subscribed to into the
    /// delivery message identified by `message`: the subscriber-supplied
    /// `context` and the encoded `item`.
    ///
    /// # Errors
    ///
    /// Fails if `message` is not a delivery this interface accepts, or the
    /// context or item is invalid.
    fn decode_delivery(
        codec: &D,
        message: Fingerprint,
        context: &[u8],
        item: &[u8],
    ) -> Result<Self::Request, DecodeError<D::Error>> {
        let _ = (codec, message, context, item);
        Err(DecodeError::UnknownMessage)
    }
}

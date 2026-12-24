use core::convert::Infallible;

use crate::Activated;
use crate::CallError;
use crate::GrainInterface;
use crate::LifecycleApi;
use crate::Message;
use crate::grain::Also;
use crate::grain::Mailboxes;
use crate::identity::Fingerprint;
use crate::runtime::DecodeError;

/// A wire format. Its failures stay inside the runtime: grains only ever see
/// [`Undelivered`](crate::Undelivered), [`CallError`](crate::CallError) or
/// [`NoReply`](crate::NoReply).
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
///
/// A type that contains itself can overflow the stack while it is decoded,
/// which aborts the process, unless it or the codec bounds its depth.
pub trait Decode<T>: Codec {
    /// Read a `T` from `bytes`.
    ///
    /// # Errors
    ///
    /// Fails if `bytes` is not a valid encoding of `T`.
    fn decode(&self, bytes: &[u8]) -> Result<T, Self::Error>;
}

/// What becomes known of a request whose sender asked only whether it was
/// handled, once a turn took it: it stands for the turn's reply, which is
/// dropped where the turn ran, so that neither its size nor its encoding
/// matters.
///
/// A request no turn took gets a [`CallError`] instead, which tells whether
/// that is certain. An interface reads one from the outcome of such a request
/// with `#[outcome(M, acknowledged)]`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum Acknowledgement {
    /// The turn handled it.
    Handled,
    /// The turn ended without that: it failed, or what it changed could not
    /// be saved, or was saved too late to count. It runs no more.
    Failed,
}

impl Acknowledgement {
    /// How it crosses silos, whatever their codec.
    #[must_use]
    pub const fn as_bytes(self) -> &'static [u8] {
        match self {
            Self::Handled => &[0],
            Self::Failed => &[1],
        }
    }

    /// The acknowledgement `bytes` carried; [`CallError::NoReply`] when they
    /// are none, as nobody can tell then what became of the request.
    ///
    /// # Errors
    ///
    /// [`CallError::NoReply`], when `bytes` are not from
    /// [`as_bytes`](Self::as_bytes).
    pub const fn from_bytes(bytes: &[u8]) -> Result<Self, CallError> {
        match bytes {
            [0] => Ok(Self::Handled),
            [1] => Ok(Self::Failed),
            _ => Err(CallError::NoReply),
        }
    }
}

/// Interface `Self` decodes message `M` from the request frames it
/// receives, so that `M` may travel or be stored encoded, as a reminder
/// stores its message, and reach a grain of `Self` on any silo. Generated
/// per message next to [`DecodeRequest`]; `#[silo_only]` messages and private
/// ones that `#[message(name)]` does not name have none.
///
/// Sending a message to an interface whose placement lets its grains live
/// on another silo requires it, so a message that only grains on the
/// sender's silo can take does not compile there.
#[diagnostic::on_unimplemented(
    message = "`{Self}` does not decode `{M}`, so `{M}` cannot reach a grain of `{Self}` on another silo nor be stored in a reminder",
    label = "`{M}` never leaves its silo",
    note = "`#[silo_only]` messages, and private ones that `#[message(name)]` does not name, are never decoded from a frame",
    note = "remove `#[silo_only]` from `{M}` in `{Self}`, or give `{Self}` the `SiloOnly` placement if its grains always live on the sender's silo"
)]
pub trait Decodes<M: Message>: GrainInterface {}

/// Message `Self` may reach a grain of interface `I` on another silo:
/// [`Decodes`] seen from the message. A bound on the message rather than
/// the interface, so that the interface's messages do not decide which
/// message a call sends before its argument does.
pub trait Crosses<I: GrainInterface>: Message {}

impl<M: Message, I: Decodes<M>> Crosses<I> for M {}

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

    /// The name of the message `message` identifies, so that whoever traces
    /// it reads which one arrived from another silo; `None`, the default,
    /// shows its fingerprint instead.
    #[must_use]
    fn message_name(message: Fingerprint) -> Option<&'static str> {
        let _ = message;
        None
    }

    /// Decode the outcome of a call made with
    /// [`LocalCallInto`](crate::LocalCallInto) into the
    /// [`Outcome`](crate::Outcome) message identified by `message`: its
    /// caller-supplied `context`, and the encoded reply, or why the call
    /// produced none.
    ///
    /// # Errors
    ///
    /// Fails if `message` is not an outcome this interface accepts, or the
    /// context or reply is invalid.
    fn decode_outcome(
        codec: &D,
        message: Fingerprint,
        context: &[u8],
        reply: Result<&[u8], CallError>,
    ) -> Result<Self::Request, DecodeError<D::Error>> {
        let _ = (codec, message, context, reply);
        Err(DecodeError::UnknownMessage)
    }
}

/// Encodes the mailbox of an interface, so that a request can be stored
/// and decoded with [`DecodeRequest`] later, such as the message of a
/// reminder. Generated per interface next to [`DecodeRequest`].
pub trait EncodeRequest<D: Codec>: GrainInterface {
    /// The fingerprint of the message in `request`, and the number of bytes
    /// its encoding wrote into `buf`; `None` when the message is never
    /// decoded from a frame.
    fn encode_request(
        codec: &D,
        request: &Self::Request,
        buf: &mut [u8],
    ) -> Option<(Fingerprint, Result<usize, D::Error>)>;
}

/// Decodes the union of the mailboxes of an [`Also`] list of interfaces,
/// such as a grain's [`Implements`](crate::Interfaces::Implements): the
/// first interface that knows a message decodes it.
pub trait DecodeMail<D: Codec>: Mailboxes {
    /// Decode the message identified by `message` into the union.
    ///
    /// # Errors
    ///
    /// Fails if no interface of the list accepts `message` or the payload
    /// is invalid.
    fn decode_mail(
        codec: &D,
        message: Fingerprint,
        payload: &[u8],
    ) -> Result<Self::Mail, DecodeError<D::Error>>;

    /// The name of the message `message` identifies, as
    /// [`DecodeRequest::message_name`] tells it.
    fn message_name(message: Fingerprint) -> Option<&'static str>;
}

impl<D: Codec, J: DecodeRequest<D>, T: DecodeMail<D>> DecodeMail<D> for Also<J, T> {
    fn decode_mail(
        codec: &D,
        message: Fingerprint,
        payload: &[u8],
    ) -> Result<Self::Mail, DecodeError<D::Error>> {
        match J::decode_request(codec, message, payload) {
            Err(DecodeError::UnknownMessage) => {
                T::decode_mail(codec, message, payload).map(Also::There)
            }
            decoded => decoded.map(Also::Here),
        }
    }

    fn message_name(message: Fingerprint) -> Option<&'static str> {
        J::message_name(message).or_else(|| T::message_name(message))
    }
}

impl<D: Codec> DecodeMail<D> for Infallible {
    fn decode_mail(_: &D, _: Fingerprint, _: &[u8]) -> Result<Self, DecodeError<D::Error>> {
        Err(DecodeError::UnknownMessage)
    }

    fn message_name(_: Fingerprint) -> Option<&'static str> {
        None
    }
}

/// Encodes the union of the mailboxes of an [`Also`] list of interfaces
/// with [`EncodeRequest`] of the interface whose request it holds.
pub trait EncodeMail<D: Codec>: Mailboxes {
    /// The fingerprint of the message in `mail`, and the number of bytes
    /// its encoding wrote into `buf`; `None` when the message is never
    /// decoded from a frame.
    fn encode_mail(
        codec: &D,
        mail: &Self::Mail,
        buf: &mut [u8],
    ) -> Option<(Fingerprint, Result<usize, D::Error>)>;
}

impl<D: Codec, J: EncodeRequest<D>, T: EncodeMail<D>> EncodeMail<D> for Also<J, T> {
    fn encode_mail(
        codec: &D,
        mail: &Self::Mail,
        buf: &mut [u8],
    ) -> Option<(Fingerprint, Result<usize, D::Error>)> {
        match mail {
            Also::Here(request) => J::encode_request(codec, request, buf),
            Also::There(rest) => T::encode_mail(codec, rest, buf),
        }
    }
}

impl<D: Codec> EncodeMail<D> for Infallible {
    fn encode_mail(
        _: &D,
        mail: &Self,
        _: &mut [u8],
    ) -> Option<(Fingerprint, Result<usize, D::Error>)> {
        match *mail {}
    }
}

impl<D: Codec> DecodeRequest<D> for LifecycleApi {
    fn decode_request(_: &D, _: Fingerprint, _: &[u8]) -> Result<Activated, DecodeError<D::Error>> {
        Err(DecodeError::UnknownMessage)
    }
}

impl<D: Codec> EncodeRequest<D> for LifecycleApi {
    fn encode_request(
        _: &D,
        _: &Activated,
        _: &mut [u8],
    ) -> Option<(Fingerprint, Result<usize, D::Error>)> {
        None
    }
}

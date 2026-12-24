//! The machinery behind messages on the wire, shown in [`runtime`](crate::runtime).

use core::convert::Infallible;

use crate::dispatch::Also;
use crate::dispatch::Mailboxes;
use crate::grain::Activated;
use crate::grain::GrainInterface;
use crate::grain::LifecycleApi;
use crate::grain::Message;
use crate::messaging::CallError;
use crate::wire::Codec;
use crate::wire::DecodeError;
use crate::wire::Fingerprint;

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
    /// [`LocalCallInto`](crate::messaging::LocalCallInto) into the
    /// [`Outcome`](crate::messaging::Outcome) message identified by `message`: its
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
/// such as a grain's [`Implements`](crate::grain::Interfaces::Implements): the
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

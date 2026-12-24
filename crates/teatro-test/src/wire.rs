//! Pin what a grain stores and sends, and check that it survives a codec.
//!
//! A message is known on the wire by the hash of its name, and an interface by
//! the hash of its name and of the interfaces it is generic over. The name of
//! a private interface includes its module. So renaming a message or an
//! interface, or moving the module of a private one, leaves silos of another
//! version unable to recognise it. Changing the type, order or number of a
//! field leaves them reading other bytes. The build of one version still
//! succeeds: the fault shows only when two versions meet.
//!
//! # Pinning the wire
//!
//! [`WireCatalog`] writes the names and fingerprints as text, and
//! [`Encodings`] the bytes of sample values. Keep both in snapshots of the
//! [`insta`](https://insta.rs) crate, so that a change fails a test with a
//! readable diff. Sample every message, reply and stored value with a value
//! that sets each field to something different.
//!
//! ```no_run
//! # use serde::{Deserialize, Serialize};
//! # use teatro::interface;
//! # use teatro::placement::Anywhere;
//! use teatro_postcard::Postcard;
//! use teatro_test::wire::{CodecCheck, Encodings, WireCatalog};
//! # #[interface(name = "doc.lamp", version = 1, key = u8, placement = Anywhere, derive(Serialize, Deserialize))]
//! # trait LampApi {
//! #     fn switch(on: bool);
//! # }
//!
//! // In a `#[test]` of the crate that owns the interfaces.
//! insta::assert_snapshot!(WireCatalog::new().interface::<LampApi>().render());
//!
//! let check = CodecCheck::builder().codec(Postcard).build();
//! let encodings = Encodings::new(check).sample("switch on", &Switch { on: true });
//! insta::assert_snapshot!(encodings.render());
//! ```
//!
//! The crate that runs this needs `insta` as a dev-dependency. The first run
//! writes `*.snap.new` files. `cargo insta review` accepts them, or
//! `INSTA_UPDATE=always cargo test` writes the snapshots outright. Commit the
//! `.snap` files, and accept a deliberate change in the commit that makes it.
//! With `CI` set, or `INSTA_UPDATE=no`, a missing or changed snapshot only
//! fails the test.
//!
//! # Checking on a stage
//!
//! [`Stage::codec_check`](crate::Stage::codec_check) passes what the grain
//! sends and receives between silos through a codec, as a cluster would:
//!
//! - the messages, keys and subscriptions it sends, and the replies it gets, to
//!   and from grains other silos may host;
//! - the messages of its own interface it takes with [`on`](crate::Stage::on),
//!   and its replies to them;
//! - what its reminders store.
//!
//! The turn fails, naming what it was, when one cannot be encoded, does not
//! fit [`frame_limit`](CodecCheck::frame_limit) or does not decode back. The
//! grain and the expectations of the turn see the decoded copy.
//!
//! Not checked: the state of the grain that a silo saves, `#[silo_only]`
//! messages, calls to [`SiloOnly`] capabilities, the
//! interface of the grain when it is one, and the message and reply of a turn
//! run with [`deliver`](crate::Stage::deliver) or
//! [`fire`](crate::Stage::fire).
//!
//! Only [`sets_reminder`](crate::Turn::sets_reminder) sees the message of a
//! reminder, so a turn fails when anything else answers one. The codec must
//! encode what is checked, or the test does not compile.
//!
//! ```
//! # use serde::{Deserialize, Serialize};
//! # use teatro::LocalDispatch;
//! # use teatro::grain::Grain;
//! # use teatro::grain::LocalHandle;
//! # use teatro::interface;
//! # use teatro::messaging::NoReply;
//! # use teatro::placement::Anywhere;
//! use teatro_postcard::Postcard;
//! use teatro_test::Stage;
//! use teatro_test::wire::CodecCheck;
//! # #[interface(name = "doc.lamp", version = 1, key = u8, placement = Anywhere, derive(Debug, PartialEq, Serialize, Deserialize))]
//! # trait LampApi {
//! #     fn switch(on: bool) -> bool;
//! # }
//! # #[derive(Default, LocalDispatch)]
//! # struct Lamp(bool);
//! # impl Grain for Lamp {
//! #     type Interface = LampApi;
//! #     type Error = NoReply;
//! # }
//! # impl<C> LocalHandle<Switch, C> for Lamp {
//! #     async fn handle(&mut self, Switch { on }: Switch, _: &mut C) -> Result<bool, NoReply> {
//! #         Ok(core::mem::replace(&mut self.0, on))
//! #     }
//! # }
//!
//! let mut stage = Stage::<Lamp>::new(1)
//!     .codec_check(CodecCheck::builder().codec(Postcard).frame_limit(16).build());
//! stage.on(Switch { on: true }).replies(false).run();
//! ```

use alloc::format;
use alloc::string::String;
use alloc::vec;
use alloc::vec::Vec;
use core::any::type_name;
use core::fmt;

use teatro_core::Anywhere;
use teatro_core::GrainInterface;
use teatro_core::Interfaces;
use teatro_core::Message;
use teatro_core::NextTo;
use teatro_core::SameAs;
use teatro_core::SiloOnly;
use teatro_core::Worker;
use teatro_core::runtime::Codec;
use teatro_core::runtime::Decode;
use teatro_core::runtime::DecodeMail;
use teatro_core::runtime::DecodeRequest;
use teatro_core::runtime::Encode;
use teatro_core::runtime::EncodeMail;
use teatro_core::runtime::EncodeRequest;
use teatro_core::runtime::Fingerprint;
use teatro_system::DEFAULT_FRAME_LIMIT;

mod snapshot;

pub use snapshot::Encodings;
pub use snapshot::WireCatalog;

/// A stage that passes what its grain sends and receives as it is: the
/// default, with no codec.
#[derive(Debug, Clone, Copy, Default)]
pub struct Unchecked;

/// The codec and frame limit a stage checks with, and [`Encodings`] encodes
/// with. See [checking on a stage](crate::wire#checking-on-a-stage).
#[derive(Debug, Clone, bon::Builder)]
pub struct CodecCheck<D> {
    /// The codec the cluster encodes with.
    pub codec: D,
    /// The largest encoded value in bytes: the frame limit of the cluster,
    /// [`DEFAULT_FRAME_LIMIT`] unless set.
    #[builder(default = DEFAULT_FRAME_LIMIT)]
    pub frame_limit: usize,
}

impl<D: Codec<Error: fmt::Debug>> CodecCheck<D> {
    /// The bytes `write` writes within the frame limit, or why they do not
    /// fit, as the failure of `what` called `name`.
    pub(super) fn encode(
        &self,
        what: &str,
        name: &str,
        write: impl FnOnce(&mut [u8]) -> Result<usize, D::Error>,
    ) -> Result<Vec<u8>, String> {
        let mut buf = vec![0; self.frame_limit];
        match write(&mut buf) {
            Ok(written) => {
                buf.truncate(written);
                Ok(buf)
            }
            Err(error) => Err(format!(
                "{what} `{name}` cannot be encoded within the frame limit of {} bytes: {error:?}",
                self.frame_limit
            )),
        }
    }

    fn round_trip<T>(&self, what: &str, value: &T) -> Result<T, String>
    where
        D: Encode<T> + Decode<T>,
    {
        let name = type_name::<T>();
        let bytes = self.encode(what, name, |buf| self.codec.encode(value, buf))?;
        self.codec
            .decode(&bytes)
            .map_err(|error| undecodable(what, name, &error))
    }
}

fn undecodable(what: &str, name: &str, error: &dyn fmt::Debug) -> String {
    format!("{what} `{name}` does not decode from its encoding: {error:?}")
}

/// How a stage passes values of type `T` between silos: unchanged when
/// [`Unchecked`], through the codec of a [`CodecCheck`].
#[doc(hidden)]
pub trait Carries<T> {
    /// `value` as the receiving silo reads it, or `value` itself and why it
    /// cannot cross; `what` says what it is in the failure.
    ///
    /// # Errors
    ///
    /// `value` cannot be encoded, does not fit or does not decode back.
    fn carry(&self, what: &str, value: T) -> Result<T, (T, String)>;
}

impl<T> Carries<T> for Unchecked {
    fn carry(&self, _: &str, value: T) -> Result<T, (T, String)> {
        Ok(value)
    }
}

impl<D, T> Carries<T> for CodecCheck<D>
where
    D: Encode<T> + Decode<T, Error: fmt::Debug>,
{
    fn carry(&self, what: &str, value: T) -> Result<T, (T, String)> {
        match self.round_trip(what, &value) {
            Ok(decoded) => Ok(decoded),
            Err(why) => Err((value, why)),
        }
    }
}

/// How a stage passes the mail of grain `G` that a silo stores encoded,
/// such as a reminder's: unchanged when [`Unchecked`], through the codec of
/// a [`CodecCheck`] unless it holds a message no silo decodes from a frame.
#[doc(hidden)]
pub trait CarriesMail<G: Interfaces> {
    /// `mail` as the silo reads it back, or `mail` itself and why it cannot
    /// be stored, naming its message as frames do.
    ///
    /// # Errors
    ///
    /// The message cannot be encoded, does not fit or does not decode back.
    fn carry_mail(&self, mail: G::Mailbox) -> Result<G::Mailbox, (G::Mailbox, String)>;
}

impl<G: Interfaces> CarriesMail<G> for Unchecked {
    fn carry_mail(&self, mail: G::Mailbox) -> Result<G::Mailbox, (G::Mailbox, String)> {
        Ok(mail)
    }
}

impl<D, G> CarriesMail<G> for CodecCheck<D>
where
    D: Codec<Error: fmt::Debug>,
    G: Interfaces<Implements: EncodeMail<D> + DecodeMail<D>>,
{
    fn carry_mail(&self, mail: G::Mailbox) -> Result<G::Mailbox, (G::Mailbox, String)> {
        let Some((message, _)) = G::Implements::encode_mail(&self.codec, &mail, &mut []) else {
            return Ok(mail);
        };
        let name = <G::Implements as DecodeMail<D>>::message_name(message).unwrap_or_default();
        let encoded = self.encode("the message", name, |buf| {
            G::Implements::encode_mail(&self.codec, &mail, buf)
                .map_or(Ok(0), |(_, written)| written)
        });
        match encoded.and_then(|bytes| {
            G::Implements::decode_mail(&self.codec, message, &bytes)
                .map_err(|error| undecodable("the message", name, &error))
        }) {
            Ok(decoded) => Ok(decoded),
            Err(why) => Err((mail, why)),
        }
    }
}

/// How a stage hands its grain, of interface `I`, a request holding
/// message `M` that a caller on another silo may send, and takes back the
/// reply: unchanged when [`Unchecked`], through the codec of a
/// [`CodecCheck`] as the placement of `I` says.
#[doc(hidden)]
pub trait CarriesRequest<I: GrainInterface, M: Message> {
    /// `request` as the grain's silo decodes it, and whether it crossed a
    /// silo; or `request` itself and why it cannot.
    ///
    /// # Errors
    ///
    /// The key or the message cannot be encoded, does not fit or does not
    /// decode back.
    fn carry_request(
        &self,
        key: &I::Key,
        request: I::Request,
    ) -> Result<(I::Request, bool), (I::Request, String)>;

    /// Why `reply` to a request that crossed a silo cannot cross back, if
    /// it cannot.
    fn carry_reply(&self, reply: &M::Reply) -> Option<String>;
}

impl<I: GrainInterface, M: Message> CarriesRequest<I, M> for Unchecked {
    fn carry_request(
        &self,
        _: &I::Key,
        request: I::Request,
    ) -> Result<(I::Request, bool), (I::Request, String)> {
        Ok((request, false))
    }

    fn carry_reply(&self, _: &M::Reply) -> Option<String> {
        None
    }
}

impl<D, I, M> CarriesRequest<I, M> for CodecCheck<D>
where
    I: GrainInterface<Placement: CodecPlacement<D, I, M>>,
    M: Message,
{
    fn carry_request(
        &self,
        key: &I::Key,
        request: I::Request,
    ) -> Result<(I::Request, bool), (I::Request, String)> {
        <I::Placement as CodecPlacement<D, I, M>>::carry_request(self, key, request)
    }

    fn carry_reply(&self, reply: &M::Reply) -> Option<String> {
        <I::Placement as CodecPlacement<D, I, M>>::carry_reply(self, reply)
    }
}

/// What a [`CodecCheck`] with codec `D` requires to check message `M` to a
/// grain of interface `I` placed as `Self`, and its reply: nothing for
/// [`SiloOnly`] capabilities, which no other silo reaches; for the rest,
/// that `D` encodes the interface's requests, its key and the reply.
#[doc(hidden)]
pub trait CodecPlacement<D, I: GrainInterface, M: Message> {
    /// As [`CarriesRequest::carry_request`].
    ///
    /// # Errors
    ///
    /// As [`CarriesRequest::carry_request`].
    fn carry_request(
        check: &CodecCheck<D>,
        key: &I::Key,
        request: I::Request,
    ) -> Result<(I::Request, bool), (I::Request, String)>;

    /// As [`CarriesRequest::carry_reply`].
    fn carry_reply(check: &CodecCheck<D>, reply: &M::Reply) -> Option<String>;
}

impl<D, I: GrainInterface, M: Message> CodecPlacement<D, I, M> for SiloOnly {
    fn carry_request(
        _: &CodecCheck<D>,
        _: &I::Key,
        request: I::Request,
    ) -> Result<(I::Request, bool), (I::Request, String)> {
        Ok((request, false))
    }

    fn carry_reply(_: &CodecCheck<D>, _: &M::Reply) -> Option<String> {
        None
    }
}

/// [`CodecPlacement::carry_request`] of the placements other silos reach.
fn carry_remote_request<D, I, M>(
    check: &CodecCheck<D>,
    key: &I::Key,
    request: I::Request,
) -> Result<(I::Request, bool), (I::Request, String)>
where
    D: Encode<I::Key> + Decode<I::Key, Error: fmt::Debug>,
    I: EncodeRequest<D> + DecodeRequest<D>,
    M: Message,
{
    if let Err(why) = check.round_trip("the key", key) {
        return Err((request, why));
    }
    let name = type_name::<M>();
    let mut message: Option<Fingerprint> = None;
    let encoded = check.encode("the message", name, |buf| {
        I::encode_request(&check.codec, &request, buf).map_or(Ok(0), |(id, written)| {
            message = Some(id);
            written
        })
    });
    let Some(message) = message else {
        return Ok((request, false));
    };
    match encoded.and_then(|bytes| {
        I::decode_request(&check.codec, message, &bytes)
            .map_err(|error| undecodable("the message", name, &error))
    }) {
        Ok(decoded) => Ok((decoded, true)),
        Err(why) => Err((request, why)),
    }
}

macro_rules! remote_placement {
    ($placement:ty $(, $param:ident)?) => {
        impl<D, I, M $(, $param)?> CodecPlacement<D, I, M> for $placement
        where
            D: Encode<I::Key>
                + Decode<I::Key>
                + Encode<M::Reply>
                + Decode<M::Reply, Error: fmt::Debug>,
            I: EncodeRequest<D> + DecodeRequest<D>,
            M: Message,
        {
            fn carry_request(
                check: &CodecCheck<D>,
                key: &I::Key,
                request: I::Request,
            ) -> Result<(I::Request, bool), (I::Request, String)> {
                carry_remote_request::<D, I, M>(check, key, request)
            }

            fn carry_reply(check: &CodecCheck<D>, reply: &M::Reply) -> Option<String> {
                check.round_trip("the reply", reply).err()
            }
        }
    };
}

remote_placement!(Anywhere);
remote_placement!(Worker);
remote_placement!(NextTo<C>, C);
remote_placement!(SameAs<J>, J);

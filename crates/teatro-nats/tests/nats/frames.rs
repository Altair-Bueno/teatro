//! Frames as they cross NATS, written and read by hand, so that a test can
//! send what no link would.

use async_nats::HeaderMap;
use async_nats::Message;
use base64::Engine as _;
use base64::prelude::BASE64_URL_SAFE_NO_PAD;
use bytes::Bytes;
use serde::Serialize;
use teatro::GrainInterface;
use teatro::runtime::Encode as _;
use teatro::runtime::Fingerprint;
use teatro_nats::link::Peer;
use teatro_postcard::Postcard;

/// `peer` as subjects and headers name it.
pub(crate) fn token(peer: &Peer) -> String {
    format!("{}.{:016x}", peer.name, peer.incarnation)
}

/// The subject of what `from` sends to `to`.
pub(crate) fn subject(to: &Peer, from: &Peer) -> String {
    format!("teatro.link.{}.{}", token(to), token(from))
}

/// The headers of a frame of `kind` for grain `key` of `I`, naming the
/// message `M`.
pub(crate) fn headers<I: GrainInterface, M: teatro::Message>(kind: &str, key: u32) -> HeaderMap {
    let mut headers = HeaderMap::new();
    let interface = Fingerprint::interface::<I>().get();
    let message = Fingerprint::message::<M>().get();
    headers.insert("Teatro-Interface", format!("{interface:016x}"));
    headers.insert("Teatro-Version", I::VERSION.to_string());
    headers.insert("Teatro-Message", format!("{message:016x}"));
    headers.insert("Teatro-Kind", kind);
    headers.insert("Teatro-Key", BASE64_URL_SAFE_NO_PAD.encode(body(&key)));
    headers
}

/// The body of a frame that carries `msg`.
pub(crate) fn body<M: Serialize>(msg: &M) -> Bytes {
    let mut buf = [0; 128];
    let written = Postcard.encode(msg, &mut buf).unwrap();
    Bytes::copy_from_slice(&buf[..written])
}

/// The receipt in `answer`, if it has one.
pub(crate) fn receipt(answer: &Message) -> Option<&str> {
    Some(answer.headers.as_ref()?.get("Teatro-Receipt")?.as_str())
}

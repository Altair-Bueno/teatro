//! Frames leaving a silo, each as a NATS request that the silo taking it
//! answers with a receipt.

use alloc::string::String;
use core::time::Duration;

use async_nats::Client as Nats;
use async_nats::HeaderMap;
use async_nats::Request;
use async_nats::RequestErrorKind;
use async_nats::connection::State;
use bytes::Bytes;
use teatro::system::link::Fate;
use teatro::system::link::Frame;
use teatro::system::link::Kind;
use teatro::system::link::Refused;
use teatro_silo::binding::Binding;

use crate::headers;
use crate::wire::Peer;
use crate::wire::Receipt;
use crate::wire::answer_to;

/// How the frames of a link leave the silo.
pub(crate) struct Outbound {
    pub(crate) nats: Nats,
    /// The largest message it sends, headers and body together.
    pub(crate) max_message: usize,
    /// How long an answer may take beyond how long the frame may wait.
    pub(crate) timeout: Duration,
}

impl Outbound {
    /// Make `frame` ready to leave on `subject`. Its answer may take as long
    /// as the frame may wait for its grain, `wait` when it has no TTL, and the
    /// timeout on top. Refused when the client is not connected, when the
    /// headers cannot say what the frame does, and when it is too large.
    ///
    /// With `me`, the silo that sends it, a call that this silo made asks for
    /// its reply in the answer, which then [lands](Landed::reply) with it.
    pub(crate) fn pack(
        &self,
        subject: String,
        frame: Frame<Bytes, Peer>,
        wait: Duration,
        me: Option<&Peer>,
    ) -> Result<Shipment, Refused> {
        if self.nats.connection_state() != State::Connected {
            return Err(Refused);
        }
        let mut headers = headers::write(&frame).ok_or(Refused)?;
        let len = headers::wire_len(&headers).saturating_add(frame.payload.len());
        if len > self.max_message {
            return Err(Refused);
        }
        // Only of a call this silo made does it await the reply itself. One
        // with no room to ask still leaves, and its reply comes as a frame.
        let asks = matches!(frame.header.kind, Kind::Call(_))
            && me.is_some_and(|me| frame.peer.as_ref().is_none_or(|origin| origin == me))
            && len.saturating_add(headers::ASKING) <= self.max_message;
        if asks {
            headers::ask_reply(&mut headers);
        }
        let wait = frame.header.ttl.unwrap_or(wait);
        Ok(Shipment {
            nats: self.nats.clone(),
            subject,
            headers,
            frame,
            timeout: wait.saturating_add(self.timeout),
        })
    }
}

/// A frame about to leave, and the headers it travels with.
pub(crate) struct Shipment {
    nats: Nats,
    subject: String,
    pub(crate) headers: HeaderMap,
    frame: Frame<Bytes, Peer>,
    timeout: Duration,
}

/// A frame that left, and what became of it.
#[derive(Debug)]
pub(crate) struct Landed {
    pub(crate) frame: Frame<Bytes, Peer>,
    pub(crate) fate: Fate,
    /// The silo that answered, if the answer names one.
    pub(crate) by: Option<Peer>,
    /// The reply to the frame, if it asked for it and the answer carried it.
    pub(crate) reply: Option<Frame<Bytes, Peer>>,
}

impl Shipment {
    /// Send the frame, and tell how it fared.
    pub(crate) async fn send(self) -> Landed {
        let asks = headers::asks_reply(&self.headers);
        let request = Request::new()
            .headers(self.headers)
            .payload(self.frame.payload.clone())
            .timeout(Some(self.timeout));
        let (fate, by, reply) = match self.nats.send_request(self.subject, request).await {
            Ok(answer) => {
                let headers = answer.headers.as_ref();
                let receipt = Receipt::from(headers);
                let reply = answer_to(&self.frame, receipt, answer.payload).filter(|_| asks);
                let fate = match receipt {
                    _ if reply.is_some() => Fate::Arrived,
                    Receipt::Accepted => Fate::Arrived,
                    Receipt::Busy => Fate::Declined,
                    Receipt::Full => Fate::Full,
                    Receipt::Fenced(lapse_in) => Fate::Fenced(lapse_in),
                    // A reply nobody asked for says nothing about the frame.
                    Receipt::Replied
                    | Receipt::Unreplied(_)
                    | Receipt::Unknown
                    | Receipt::Unreadable
                    | Receipt::Refused => Fate::Unknown,
                };
                (fate, headers.and_then(headers::answerer), reply)
            }
            Err(error) => {
                let fate = match error.kind() {
                    RequestErrorKind::NoResponders => Fate::Gone,
                    // The client checks the subject before anything leaves, and
                    // refuses one whose prefix has white space.
                    RequestErrorKind::InvalidSubject => Fate::Unreachable,
                    RequestErrorKind::TimedOut
                    | RequestErrorKind::MaxPayloadExceeded
                    | RequestErrorKind::Other => Fate::Unknown,
                };
                (fate, None, None)
            }
        };
        Landed {
            frame: self.frame,
            fate,
            by,
            reply,
        }
    }

    /// Send the frame, and tell how it fared and how long that took.
    pub(crate) async fn deliver<B: Binding>(self, binding: &B) -> (Landed, Duration) {
        let started = binding.now();
        let landed = self.send().await;
        (landed, binding.now().saturating_sub(started))
    }
}

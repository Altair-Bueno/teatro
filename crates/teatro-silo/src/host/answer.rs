//! The reply to a call in the answer of the transport that brought the call.

use alloc::boxed::Box;
use alloc::vec::Vec;

use derive_where::derive_where;
use teatro::CallError;
use teatro::system::Frame;

use crate::binding::Channels as _;
use crate::binding::Silo;
use crate::cluster::BufferOf;
use crate::cluster::PeerOf;
use crate::handle::SiloHandle;
use crate::handle::Waiting;
use crate::host::ChannelsOf;
use crate::host::Owed;
use crate::host::ReceiptSender;
use crate::host::Reply;
use crate::host::ReplySender;

/// What a silo tells a link that may answer its peer with the reply to the
/// call it brought.
#[derive_where(Debug)]
pub enum Receipt<S: Silo> {
    /// Whether the silo took the frame, as every link hears it.
    Told(Result<Reply, CallError>),
    /// The reply to the call.
    Reply(Replying<S>),
}

/// Who waits to hear whether the silo took a frame.
#[derive_where(Clone)]
pub(crate) enum Waiter<S: Silo> {
    /// One that hears that alone.
    Receipt(ReplySender<S>),
    /// One that takes the reply to the call in the frame too.
    Answer(ReceiptSender<S>),
}

impl<S: Silo> Waiter<S> {
    /// Tell the waiter `outcome`, if it is still there.
    pub(super) fn tell(&self, outcome: Result<Reply, CallError>) {
        match self {
            Self::Receipt(sender) => {
                let _gone = ChannelsOf::<S>::try_send(sender, outcome);
            }
            Self::Answer(sender) => {
                let _gone = ChannelsOf::<S>::try_send(sender, Receipt::Told(outcome));
            }
        }
    }
}

/// How a silo sends a reply to a peer in a frame of its own.
pub(crate) type SendBack<S> = fn(&SiloHandle<S>, PeerOf<S>, Frame<BufferOf<S>, PeerOf<S>>, Owed<S>);

/// The reply to a call, for a link to put into its answer to the peer that made
/// the call. The silo's drains wait for it until the link says that it
/// [`sent`](Self::sent) it. Dropped before, it leaves the ordinary way, as a
/// frame to that peer.
#[derive_where(Debug)]
#[derive_where(skip_inner)]
#[must_use = "a reply that the answer did not carry is sent in a frame of its own"]
pub struct Replying<S: Silo>(Box<Returned<S>>);

impl<S: Silo> Replying<S> {
    /// Offer `frame`, the reply that is `owed` to a call from `peer`, to the
    /// link waiting on `answer`. It leaves through `back` unless that link
    /// [sends](Self::sent) it.
    pub(crate) fn offer(
        answer: &ReceiptSender<S>,
        silo: &SiloHandle<S>,
        (peer, frame): (PeerOf<S>, Frame<BufferOf<S>, PeerOf<S>>),
        owed: Owed<S>,
        back: SendBack<S>,
    ) {
        let returned = Returned {
            peer,
            frame,
            owed: Some(owed),
            back,
            silo: silo.waiting(),
        };
        let reply = Receipt::Reply(Self(Box::new(returned)));
        let _leaves_by_itself_when_refused = ChannelsOf::<S>::try_send(answer, reply);
    }

    /// The frame to answer with: of kind [`Reply`](teatro::system::Kind::Reply)
    /// or [`NoReply`](teatro::system::Kind::NoReply), with the correlation id of
    /// the call.
    #[must_use]
    pub fn frame(&self) -> &Frame<BufferOf<S>, PeerOf<S>> {
        &self.0.frame
    }

    /// The transport has the answer that carries the reply: the silo sends it
    /// no more, and its drains stop waiting for it. As when a link takes a
    /// frame, nobody confirms that it arrived: when it did not, the caller
    /// hears [`NoReply`](teatro::CallError::NoReply) once it stops waiting, and a
    /// drain of this silo does not count the reply as lost.
    pub fn sent(mut self) {
        if let Some(owed) = self.0.owed.take() {
            owed.settle();
        }
    }
}

/// A reply that a link may send in its answer, and what sends it otherwise.
struct Returned<S: Silo> {
    peer: PeerOf<S>,
    frame: Frame<BufferOf<S>, PeerOf<S>>,
    /// What the silo's drains wait for, until the reply was sent.
    owed: Option<Owed<S>>,
    back: SendBack<S>,
    silo: Waiting<S>,
}

impl<S: Silo> Drop for Returned<S> {
    fn drop(&mut self) {
        let Some(owed) = self.owed.take() else {
            return;
        };
        // Without the silo the reply is lost. A caller that nothing else tells
        // hears so once its response timeout passed.
        let Some(silo) = self.silo.hold() else {
            return;
        };
        let empty = BufferOf::<S>::from(Vec::new());
        let payload = core::mem::replace(&mut self.frame.payload, empty);
        let frame = Frame {
            payload,
            ..self.frame.clone()
        };
        (self.back)(&silo, self.peer.clone(), frame, owed);
    }
}

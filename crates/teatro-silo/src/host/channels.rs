//! The channels of a silo, and the messages between grains and activators.

use core::fmt;
use core::future::Future;
use core::pin::pin;
use core::time::Duration;

use futures_util::future::Either;
use futures_util::future::select;
use teatro::CallError;
use teatro::GrainInterface;
use teatro::runtime::Mailboxes;

use crate::binding::Binding;
use crate::binding::Channels;
use crate::binding::Route;
use crate::binding::Silo;
use crate::cluster::PeerOf;
use crate::handle::SiloHandle;
use crate::host::Envelope;
use crate::host::Receipt;
use crate::host::Reply;

pub(crate) type ChannelsOf<S> = <<S as Silo>::Binding as Binding>::Channels;
/// Sending end of the channel carrying a reply back to its caller.
pub type ReplySender<S> = <ChannelsOf<S> as Channels>::Sender<Result<Reply, CallError>>;

/// Receiving end of the channel carrying a reply back to its caller.
pub type ReplyReceiver<S> = <ChannelsOf<S> as Channels>::Receiver<Result<Reply, CallError>>;

/// Sending end of the channel on which a link hears whether the silo took its
/// frame, and then the reply to the call in it.
pub type ReceiptSender<S> = <ChannelsOf<S> as Channels>::Sender<Receipt<S>>;

/// Receiving end of a [`ReceiptSender`]'s channel, read by the link.
pub type ReceiptReceiver<S> = <ChannelsOf<S> as Channels>::Receiver<Receipt<S>>;

/// Sending end of a grain's mailbox, carrying requests `R`.
pub type Mailbox<I, S, R = <I as GrainInterface>::Request> =
    <ChannelsOf<S> as Channels>::Sender<Envelope<I, S, R>>;

/// Receiving end of a grain's mailbox, carrying requests `R`.
pub type Inbox<I, S, R = <I as GrainInterface>::Request> =
    <ChannelsOf<S> as Channels>::Receiver<Envelope<I, S, R>>;

/// What the mailboxes of grains of `I` carry on silo `S`.
pub type Mail<I, S> = <S as Route<I>>::Mail;

/// A request of one of the interfaces whose messages [`Mail`] carries, as
/// grains of `I` take it on any silo.
pub(crate) type Implemented<I, S> = <<S as Route<I>>::Implements as Mailboxes>::Mail;

/// Where an activator sends a sender: to the mailbox of an activation on
/// this silo, or to the peer that holds the grain; or nowhere yet, as the
/// silo is fenced, or the only silos that may have hosted the grain drain.
pub enum Resolved<I: GrainInterface, S: Silo, R: 'static = <I as GrainInterface>::Request> {
    /// The mailbox of an activation on this silo, or, while the silo
    /// drains, the one kept for the messages of an activation retiring; and
    /// the binding's time as the activator prepared the activation, or
    /// answered with the kept one. An activation that closed its mailbox
    /// sooner than its idle timeout after that instant did not idle out.
    OnSilo(Mailbox<I, S, R>, Duration),
    /// The silo holding the grain.
    Remote(PeerOf<S>),
    /// Nothing is known of the grain, so the sender lets the interface's
    /// [grain link](crate::silo::Route::grain_link) find it by its name, as
    /// it asked to when it could.
    ByName,
    /// The silo is fenced, and claims no grain until it renewed its lease:
    /// another silo may take the grain over once its claims lapse, this
    /// long from now.
    Fenced(Duration),
    /// No silo may host the grain, but one that may have hosted it drains;
    /// or this silo drains, and knows no other that may host the grain, or
    /// too many senders wait for it already. The sender asks again after
    /// the silo's fenced retry, and keeps asking until its message's
    /// deadline, even when no silo drains any more.
    Draining,
    /// [`Draining`](Self::Draining), from a silo that drains and that the
    /// directory just told that no silo may host the grain now.
    Nowhere,
}

impl<I: GrainInterface, S: Silo, R: 'static> fmt::Debug for Resolved<I, S, R> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::OnSilo(..) => f.write_str("OnSilo"),
            Self::Remote(peer) => f.debug_tuple("Remote").field(peer).finish(),
            Self::ByName => f.write_str("ByName"),
            Self::Fenced(lapse_in) => f.debug_tuple("Fenced").field(lapse_in).finish(),
            Self::Draining => f.write_str("Draining"),
            Self::Nowhere => f.write_str("Nowhere"),
        }
    }
}

/// Sending end of the channel on which the activator answers a sender
/// with where its message goes.
pub type Resolver<I, S, R = <I as GrainInterface>::Request> =
    <ChannelsOf<S> as Channels>::Sender<Resolved<I, S, R>>;

/// Receiving end of the channel on which a sender awaits where its message
/// goes.
pub type Resolution<I, S, R = <I as GrainInterface>::Request> =
    <ChannelsOf<S> as Channels>::Receiver<Resolved<I, S, R>>;

/// Held by an activation until it ends.
pub type Done<S> = <ChannelsOf<S> as Channels>::Sender<()>;

/// Ends once the activation holding its [`Done`] ended.
pub type Finished<S> = <ChannelsOf<S> as Channels>::Receiver<()>;

/// Sending end of the channel on which an activator asks an activation to
/// retire, handing it a [`Done`] to hold until it ends.
pub type Stopper<S> = <ChannelsOf<S> as Channels>::Sender<Done<S>>;

/// Receiving end of a [`Stopper`]'s channel, read by the activation.
pub type Stop<S> = <ChannelsOf<S> as Channels>::Receiver<Done<S>>;

/// What a drain asks of a pinned grain or a pool.
pub enum Ask<S: Silo> {
    /// Tell this end of every request that finishes among those the grain
    /// runs and its mailbox holds, and drop it once they all did.
    Wait(Done<S>),
    /// Tell this end of every task that ends among those the grain started,
    /// or its mailbox asks it to start, to carry the outcome of a call or
    /// offer an item of a topic, and drop it once they all did.
    Carried(Done<S>),
    /// The drain is about to return: tell this end what the grain has left.
    Look(Viewer<S>),
    /// The silo stops once it drained: take no more, begin no other turn, and
    /// refuse what was not taken. Tell this end what the grain had left, with
    /// what it refused, once no sender has room in its mailbox any more, also
    /// while a turn runs.
    Close(Viewer<S>),
    /// What an activator tells itself, not a drain: it started a stateless
    /// activation, which counts among what the activator runs until this
    /// ends.
    Started(Finished<S>),
    /// What an activator, or an activation it started, tells, not a drain: it
    /// gave up a message of a grain at this instant on the binding's clock.
    /// It says so before it lets go of what the drains wait for, so that their
    /// [`Look`](Self::Look), which comes after, tells them.
    ///
    /// That is a message for a virtual grain, one way or a call, whatever its
    /// deadline: one taken in for a retiring grain or left in its queue that
    /// no other silo took in time, as when none hosts the grain, or whose link
    /// never told whether it did, or one queued for a grain that could not be
    /// loaded or whose `Activated` turn failed. A task that carried the
    /// outcome of a call gave one up when no grain here took it in time.
    GaveUp(Duration),
    /// What an activation tells its activator, not a drain, before the drains
    /// stop waiting for it: it ends without saving the turns it deferred, lost
    /// by this instant on the binding's clock.
    Unsaved(Duration),
    /// What an activator tells itself, not a drain: it starts an activation for
    /// the outcome of a call although the silo drains.
    Woke,
}

/// Which of what a pinned grain or a pool has a drain waits for.
pub(crate) type Awaited<S> = fn(Done<S>) -> Ask<S>;

impl<S: Silo> fmt::Debug for Ask<S> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(match self {
            Self::Wait(_) => "Wait",
            Self::Carried(_) => "Carried",
            Self::Look(_) => "Look",
            Self::Close(_) => "Close",
            Self::Started(_) => "Started",
            Self::GaveUp(_) => "GaveUp",
            Self::Unsaved(_) => "Unsaved",
            Self::Woke => "Woke",
        })
    }
}

/// What a drain finds at a pinned grain or a pool as it is about to return,
/// and at an activator as it begins too.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub struct Sight {
    /// How many one-way messages the grain runs and its mailbox holds, and
    /// how many of its tasks carry the outcome of a call or offer an item of
    /// a topic.
    pub unfinished: usize,
    /// When a task last gave up the outcome or item it had, or an activator or
    /// one of its activations a message, by the clock of the binding, if any
    /// did.
    pub gave_up: Option<Duration>,
    /// How many activations of an activator ended without saving the turns
    /// they deferred, since the silo started. A drain reports how many more
    /// there are as it returns than there were as it first looked.
    pub unsaved: usize,
    /// When the last of those lost them, by the clock of the binding. A drain
    /// that began by then reports one at least, also when its first look came
    /// after.
    pub turns_lost: Option<Duration>,
    /// How many activations an activator started for the outcomes of calls
    /// while the silo drained, since it started. A drain has every one that
    /// started since it last looked retire too.
    pub woken: usize,
}

/// Where a pinned grain tells a drain what it has left.
pub type Viewer<S> = <ChannelsOf<S> as Channels>::Sender<Sight>;

/// Where the grain that counts what is on its way to peers tells a drain how
/// many requests came back.
pub type Teller<S> = <ChannelsOf<S> as Channels>::Sender<usize>;

/// Where a drain asks a pinned grain or a pool.
pub type Asker<S> = <ChannelsOf<S> as Channels>::Sender<Ask<S>>;

/// Where a pinned grain or a pool hears the silo's drains.
pub type Asks<S> = <ChannelsOf<S> as Channels>::Receiver<Ask<S>>;

/// Where an activation stands among the activations of its grain: the one
/// it must wait for, the signal it gives when it ends, its number, where it
/// is asked to retire, and where it learns, before every turn, that its
/// silo was fenced and until when it may still serve, when it holds a
/// claim.
pub(crate) struct Lineage<S: Silo> {
    pub(crate) after: Option<Finished<S>>,
    pub(crate) done: Done<S>,
    pub(crate) generation: u64,
    pub(crate) stop: Stop<S>,
    pub(crate) fence: Option<DeadlineReceiver<S>>,
}

/// Where an activator tells an activation of a fence the instant, on the
/// binding's clock, until which it may still serve.
pub type DeadlineSender<S> = <ChannelsOf<S> as Channels>::Sender<Duration>;

/// Where an activation reads the deadlines of the fences its activator
/// tells it of.
pub type DeadlineReceiver<S> = <ChannelsOf<S> as Channels>::Receiver<Duration>;

/// What an activator hears of its silo's lease, and one of stateless grains
/// of its silo's drains.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Standing {
    /// The silo may no longer hold its claims, which lapse in the
    /// directory at this instant on the binding's clock.
    Fenced(Duration),
    /// The silo renewed its lease since it was fenced: it claims grains
    /// again.
    Renewed,
    /// The silo began to drain.
    Leaving,
}

/// Where an activator hears of its silo's lease.
pub type StandingSender<S> = <ChannelsOf<S> as Channels>::Sender<Standing>;

/// Where an activator reads what it hears of its silo's lease.
pub type StandingReceiver<S> = <ChannelsOf<S> as Channels>::Receiver<Standing>;

/// Wait until every holder of the [`Done`] behind `finished` dropped it.
pub(crate) async fn finished<S: Silo>(mut finished: Finished<S>) {
    while ChannelsOf::<S>::recv(&mut finished).await.is_some() {}
}

pub(crate) fn recv_within<'a, S: Silo, T: 'static>(
    silo: &SiloHandle<S>,
    receiver: &'a mut <ChannelsOf<S> as Channels>::Receiver<T>,
    wait: Duration,
) -> impl Future<Output = Option<T>> + use<'a, S, T> {
    recv_or::<S, T>(receiver, silo.binding().sleep(wait))
}

/// [`recv_within`], until an instant on the binding's clock.
pub(crate) fn recv_until<'a, S: Silo, T: 'static>(
    silo: &SiloHandle<S>,
    receiver: &'a mut <ChannelsOf<S> as Channels>::Receiver<T>,
    until: Duration,
) -> impl Future<Output = Option<T>> + use<'a, S, T> {
    recv_or::<S, T>(receiver, silo.binding().sleep_until(until))
}

async fn recv_or<S: Silo, T: 'static>(
    receiver: &mut <ChannelsOf<S> as Channels>::Receiver<T>,
    timeout: <S::Binding as Binding>::Sleep,
) -> Option<T> {
    match select(ChannelsOf::<S>::recv(receiver), pin!(timeout)).await {
        Either::Left((value, _)) => value,
        Either::Right(((), _)) => None,
    }
}

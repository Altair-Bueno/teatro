use core::fmt;
use core::task::{Context, Poll};

use teatro_silo::Channels;
use tokio::sync::mpsc::{UnboundedReceiver, UnboundedSender, unbounded_channel};

/// [`Channels`] over tokio's unbounded multi-producer, single-consumer
/// channels.
pub struct TokioChannels(());

impl fmt::Debug for TokioChannels {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("TokioChannels")
    }
}

impl Channels for TokioChannels {
    type Sender<T: 'static> = UnboundedSender<T>;
    type Receiver<T: 'static> = UnboundedReceiver<T>;

    fn channel<T: 'static>() -> (Self::Sender<T>, Self::Receiver<T>) {
        unbounded_channel()
    }

    fn try_send<T: 'static>(sender: &Self::Sender<T>, value: T) -> Result<(), T> {
        sender.send(value).map_err(|returned| returned.0)
    }

    fn room<T: 'static>(sender: &Self::Sender<T>) -> Option<usize> {
        (!sender.is_closed()).then_some(usize::MAX)
    }

    fn try_recv<T: 'static>(receiver: &mut Self::Receiver<T>) -> Option<T> {
        receiver.try_recv().ok()
    }

    fn poll_recv<T: 'static>(
        receiver: &mut Self::Receiver<T>,
        cx: &mut Context<'_>,
    ) -> Poll<Option<T>> {
        receiver.poll_recv(cx)
    }
}

use core::error::Error;
use core::future::Future;
use core::iter;
use core::time::Duration;

use async_nats::jetstream;
use async_nats::jetstream::Context as JetStream;
use async_nats::jetstream::ErrorCode;

use crate::timer::Timer;

/// The header telling what a message did to its subject, rather than giving
/// it a value.
pub(crate) const OPERATION: &str = "KV-Operation";

/// The [`OPERATION`] that leaves nothing under a subject.
///
/// Where a message expires, servers write a marker of their own, which may
/// erase what was written to the subject meanwhile. They do not after
/// this one.
pub(crate) const PURGE: &str = "PURGE";

/// Whether the server the client reached is known to be too old for the
/// store and the directory. A client that has not connected yet knows nothing
/// of it.
pub(crate) fn outdated(jetstream: &JetStream) -> bool {
    let client = jetstream.client();
    client.try_server_info().is_some() && !client.is_server_compatible(2, 14, 0)
}

/// The code of the server's answer behind `error`, which async-nats keeps
/// among its sources; `None` when no server answered.
pub(crate) fn code(error: &(dyn Error + 'static)) -> Option<ErrorCode> {
    iter::successors(Some(error), |&error| error.source())
        .find_map(<dyn Error>::downcast_ref::<jetstream::Error>)
        .map(jetstream::Error::error_code)
}

/// Whether a write was refused because another one to its subject was still
/// undecided, code 10164. The server that refused it did not store it.
fn undecided(error: &(dyn Error + 'static)) -> bool {
    code(error) == Some(ErrorCode::STREAM_WRONG_LAST_SEQUENCE_CONSTANT)
}

/// Do `write`, and again after a pause of `every` while it is refused as
/// another write to its subject is undecided, until `deadline` on the clock
/// of `timer`. What it answered last is the answer.
pub(crate) async fn decided<T, E, W>(
    timer: &Timer,
    deadline: Duration,
    every: Duration,
    mut write: impl FnMut() -> W,
) -> Result<T, E>
where
    E: Error + 'static,
    W: Future<Output = Result<T, E>>,
{
    loop {
        match write().await {
            Err(error) if undecided(&error) && timer.now() < deadline => {
                timer.sleep(every).await;
            }
            answer => return answer,
        }
    }
}

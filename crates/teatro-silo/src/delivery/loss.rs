//! Giving a message up, and telling whoever waits for it.

use core::hash::Hash;
use core::time::Duration;

use teatro::CallError;
use teatro::GrainInterface;
use teatro::Refusal;
use teatro::runtime::Fingerprint;
use teatro::system::Header;
use teatro::system::Kind;

use crate::binding::Route;
use crate::binding::Silo;
use crate::cluster::Loss;
use crate::cluster::PeerOf;
use crate::delivery::times::Need;
use crate::delivery::times::gives_up;
use crate::handle::SiloHandle;
use crate::host::Envelope;
use crate::host::Mail;
use crate::host::Sink;

/// Whether a link took the frame it answered with `outcome`.
pub(crate) fn took(outcome: &Result<crate::host::Reply, CallError>) -> bool {
    outcome.as_ref().is_ok_and(|reply| {
        reply
            .0
            .downcast_ref::<Result<(), teatro::system::Refused>>()
            == Some(&Ok(()))
    })
}

/// Whether a link refused the frame it answered with `outcome`, or never took
/// it from its mailbox, as its silo stopped.
pub(crate) fn refused(outcome: &Result<crate::host::Reply, CallError>) -> bool {
    match outcome {
        Ok(reply) => {
            reply
                .0
                .downcast_ref::<Result<(), teatro::system::Refused>>()
                == Some(&Err(teatro::system::Refused))
        }
        Err(error) => matches!(error, CallError::Refused(_)),
    }
}

/// Refuse `envelope`, for which no turn may begin, as its deadline passed or
/// its grain takes no such request: the silo hears of a one-way message.
pub(crate) fn refuse<J, S, R>(silo: &SiloHandle<S>, envelope: Envelope<J, S, R>)
where
    J: GrainInterface,
    S: Silo,
{
    if envelope.sink.ignored() {
        let interface = Fingerprint::interface::<J>();
        let to = (interface, J::VERSION, interface);
        let loss = Loss::Refused;
        report(silo, to, loss, Some((J::NAME, &envelope.key)));
    }
    envelope.sink.fail(CallError::Refused(Refusal::Other));
}

/// The interface of a grain, its version, and a message to it.
type To = (Fingerprint, u16, Fingerprint);

/// Tell the silo that it gave up a one-way message to the grain of
/// interface, version and message `to`, for `loss`; `grain` is its name and
/// key, when known, for the trace.
pub(crate) fn report<S: Silo>(
    silo: &SiloHandle<S>,
    to: To,
    loss: Loss,
    grain: Option<(&'static str, &dyn core::fmt::Debug)>,
) {
    crate::cluster::undelivered(silo, Need::Needed, &given_up(silo, to, loss), grain);
}

/// What the silo hears of a one-way message `to` a grain that it gave up for
/// `loss`.
pub(crate) fn given_up<S: Silo>(
    silo: &SiloHandle<S>,
    (interface, version, message): To,
    loss: Loss,
) -> crate::cluster::Undeliverable<PeerOf<S>> {
    let header = Header {
        interface,
        version,
        message,
        kind: Kind::Send,
        ttl: None,
        waits: None,
        leave: None,
        hops: 0,
        trace: crate::cluster::sender::<S>(silo),
    };
    crate::cluster::Undeliverable {
        header,
        origin: silo.network().map(|network| network.me.clone()),
        loss,
        position: None,
    }
}

/// When this silo [gives up](gives_up) the call of another
/// silo that `sink` answers, if it is one.
pub(super) fn given_up_by<S: Silo>(silo: &SiloHandle<S>, sink: &Sink<S>) -> Option<Duration> {
    let (origin, _) = sink.caller()?;
    gives_up(silo, &origin, sink.ends()?, false)
}

/// [`give_up`] on `envelope`, queued for the grain `key`, naming
/// its message if it can cross to another silo.
pub(crate) fn give_up_queued<J, S>(
    silo: &SiloHandle<S>,
    key: &J::Key,
    mut envelope: Envelope<J, S, Mail<J, S>>,
    loss: Loss,
) where
    J: GrainInterface<Key: Hash>,
    S: Route<J>,
{
    let message = match <S as Route<J>>::host(silo).handover() {
        Some(handover) => {
            let (mail, crossing) = handover(silo, key, envelope.request);
            envelope.request = mail;
            crossing.map(|(message, _, _)| message)
        }
        None => None,
    };
    give_up::<J, S>(silo, envelope, message, loss);
}

/// Give up on `envelope`, sent a message `message` when known,
/// for `loss`, which tells its caller, or the grain its outcome
/// goes to, whether it may have run; the silo
/// [hears](Silo::undelivered) of a one-way message, as a frame
/// from itself.
pub(crate) fn give_up<J, S>(
    silo: &SiloHandle<S>,
    envelope: Envelope<J, S, Mail<J, S>>,
    message: Option<Fingerprint>,
    loss: Loss,
) where
    J: GrainInterface,
    S: Route<J>,
{
    let interface = Fingerprint::interface::<J>();
    let to = (interface, J::VERSION, message.unwrap_or(interface));
    if envelope.sink.ignored() {
        report(silo, to, loss, Some((J::NAME, &envelope.key)));
    } else {
        #[cfg(feature = "tracing")]
        crate::trace::undelivered::<J>(&envelope.key, None);
    }
    envelope.sink.fail(loss.into());
}

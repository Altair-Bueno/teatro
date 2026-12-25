//! How long a message waits, and what for.

use core::time::Duration;

use teatro::system::Header;
use teatro::system::Kind;

use crate::binding::Binding as _;
use crate::binding::Silo;
use crate::cluster::PeerOf;
use crate::handle::SiloHandle;
use crate::host::Sink;

/// What a delivery does when the silo it runs on is fenced and claims no
/// grain.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Patience {
    /// Wait until the silo's claims lapse, then ask again, until the
    /// delivery's deadline.
    Wait,
    /// Hand the value back at once, with how long until the claims lapse.
    Refuse,
    /// [`Refuse`](Self::Refuse), and hand the value back at once as well
    /// when the grain's mailbox is open and full, rather than wait for room.
    Hasty,
}

/// What a delivery does once the directory answered that no silo can host
/// the grain because of a drain.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Need {
    /// Wait for a host, as the delivery's [`Patience`] says.
    Needed,
    /// [`Needed`](Self::Needed), for the outcome of a call, which activates
    /// its grain while the silo drains too, if the grain can live nowhere else.
    Outcome,
    /// Hand the value back as refused at that answer: it is
    /// [expendable](crate::host::Sink::expendable), and a drain is not to
    /// wait for it.
    Expendable,
}

impl Need {
    /// The need for a request whose outcome goes to `sink`.
    pub(crate) fn of<S: Silo>(sink: &Sink<S>) -> Self {
        if sink.expendable() {
            Self::Expendable
        } else {
            Self::Needed
        }
    }
}

/// Where a grain lives, for a draining silo that waited for it.
pub(crate) enum Whereabouts {
    /// Some silo hosts it, or may.
    Somewhere,
    /// Every answer of the directory during a whole response timeout named no
    /// silo that could host it.
    Nowhere,
    /// The silo is fenced, or the directory did not answer, or named this
    /// silo, which no longer may.
    Doubtful,
}

/// Wait until a fenced silo's claims lapsed `lapse_in` from now, or for
/// the silo's [`fenced_retry`](crate::ClusterConfig::fenced_retry) if that
/// is longer, or without a network its
/// [`delivery_retry_every`](crate::SiloConfig::delivery_retry_every), but not
/// past `until`; whether `until` is still ahead then.
pub(crate) async fn wait_out<S: Silo>(
    silo: &SiloHandle<S>,
    lapse_in: Duration,
    until: Duration,
) -> bool {
    use crate::binding::Binding as _;
    let floor = silo.network().map_or_else(
        || silo.config().delivery_retry_every,
        |network| network.fenced_retry,
    );
    let left = until.saturating_sub(silo.binding().now());
    let Some(rest) = crate::held_back::rest(lapse_in, floor, left) else {
        return false;
    };
    silo.binding().sleep(rest).await;
    silo.binding().now() < until
}

/// When a silo gives up a call it holds, made by `origin`, whose caller stops
/// waiting at `ends`: then, or for a call of another silo
/// [`refusal_margin`](crate::ClusterConfig::refusal_margin) before, so that
/// the caller still hears of it. A call with less than twice that left gets
/// half of its time, but not one that `came_back`: each attempt would halve
/// what is left again, until the caller hears nothing in time. `None` once
/// nobody waits any more, as nobody hears of it either way.
pub(super) fn gives_up<S: Silo>(
    silo: &SiloHandle<S>,
    origin: &PeerOf<S>,
    ends: Duration,
    came_back: bool,
) -> Option<Duration> {
    use crate::binding::Binding as _;
    let left = ends.saturating_sub(silo.binding().now());
    if left.is_zero() {
        return None;
    }
    let network = silo.network().filter(|network| network.me != *origin);
    let margin = network.map_or(Duration::ZERO, |network| network.refusal_margin);
    let margin = if came_back {
        margin
    } else {
        margin.min(left / 2)
    };
    Some(ends.saturating_sub(margin))
}

/// Until when to wait for a link to tell whether it took a call that is given
/// up at `gives_up` and whose caller stops waiting at `ends`: until it is
/// given up, or for half of the time left if that is later, as the caller of
/// one handed to its link just before would otherwise hear that it may have
/// run.
pub(crate) fn confirmed_by(
    now: Duration,
    gives_up: Option<Duration>,
    ends: Option<Duration>,
) -> Option<Duration> {
    let half = ends?.saturating_sub(now) / 2;
    Some(gives_up?.max(now.saturating_add(half)))
}

/// Until when a silo holds a request it read from a frame, by its own clock.
#[derive(Debug, Clone, Copy)]
pub(crate) struct Times {
    /// When the message expires, if it does.
    pub(crate) deadline: Option<Duration>,
    /// When the caller of a call stops waiting, if the frame says so.
    pub(crate) ends: Option<Duration>,
    /// When the silo [gives a call up](gives_up).
    pub(crate) gives_up: Option<Duration>,
    /// Until when what is offered may wait for room at its grain.
    pub(crate) leave: Option<Duration>,
}

impl Times {
    /// Those of a frame with `header`, sent first by `origin`, that this silo
    /// takes in now, or that `came_back` to it after it had sent it.
    pub(crate) fn of<S: Silo>(
        silo: &SiloHandle<S>,
        header: &Header,
        origin: &PeerOf<S>,
        came_back: bool,
    ) -> Self {
        use crate::binding::Binding as _;
        let now = silo.binding().now();
        let call = matches!(header.kind, Kind::Call(_));
        let waits = header.waits.filter(|_| call);
        let offered = call || header.kind == Kind::Send;
        let leave = header.leave.filter(|_| offered);
        let ends = waits.map(|waits| now.saturating_add(waits));
        Self {
            deadline: header.ttl.map(|ttl| now.saturating_add(ttl)),
            ends,
            gives_up: ends.and_then(|ends| gives_up(silo, origin, ends, came_back)),
            leave: leave.map(|leave| now.saturating_add(leave)),
        }
    }

    /// Until when the request may wait to be delivered or to leave, unless
    /// the response timeout passes first.
    pub(crate) fn leaves_by(self) -> Option<Duration> {
        self.deadline.into_iter().chain(self.gives_up).min()
    }

    /// Until when the request may wait for room at its grain, unless the
    /// response timeout passes first.
    pub(crate) fn waits_until(self) -> Option<Duration> {
        self.leaves_by().into_iter().chain(self.leave).min()
    }

    /// These, but with no wait for the grain past `until`.
    pub(crate) fn within(self, until: Duration) -> Self {
        let leave = self.leave.map_or(until, |leave| leave.min(until));
        Self {
            leave: Some(leave),
            ..self
        }
    }

    /// Whether the message expired by `now`, or its caller stopped waiting:
    /// it must reach no grain any more.
    pub(crate) fn over(self, now: Duration) -> bool {
        let mut ends = self.deadline.into_iter().chain(self.ends);
        ends.any(|end| end <= now)
    }

    /// Have `header` say what is left of these times `now`, as its frame
    /// leaves.
    pub(crate) fn stamp(self, now: Duration, header: &mut Header) {
        header.ttl = self.deadline.map(|deadline| deadline.saturating_sub(now));
        header.waits = self.ends.map(|ends| ends.saturating_sub(now));
        header.leave = self.leave.map(|leave| leave.saturating_sub(now));
    }
}

/// The instant until which a request with `deadline` may wait
/// for room: its deadline, or the response timeout from now if
/// that comes first.
pub(crate) fn until<S: Silo>(silo: &SiloHandle<S>, deadline: Option<Duration>) -> Duration {
    let timeout = silo
        .binding()
        .now()
        .saturating_add(silo.config().response_timeout);
    deadline.map_or(timeout, |deadline| deadline.min(timeout))
}

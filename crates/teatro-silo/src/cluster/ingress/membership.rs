//! The silo's membership of its cluster: its lease and advertisements.

use alloc::vec::Vec;
use core::mem;
use core::time::Duration;

use teatro::runtime::Fingerprint;
use teatro::system::Hosting;

use crate::binding::Silo;
use crate::cluster::Eligibility;

/// Warn about the settings of a silo's cluster that its response timeout is
/// too short for. No refusal: a silo whose messages all carry deadlines works
/// well with them.
#[cfg(feature = "tracing")]
pub(super) fn warn_of_short_timeout<S: Silo>(silo: &S, renew_every: Duration) {
    let response_timeout = silo.config().response_timeout;
    let Some(fenced_retry) = silo.network().map(|network| network.fenced_retry) else {
        return;
    };
    if renew_every >= response_timeout {
        tracing::warn!(
            target: crate::trace::CLUSTER,
            ?renew_every,
            ?response_timeout,
            "ClusterConfig::renew_every, the window of a fence, is not shorter than SiloConfig::response_timeout: messages without a deadline of their own may fail during a fence"
        );
    }
    if fenced_retry >= response_timeout {
        tracing::warn!(
            target: crate::trace::CLUSTER,
            ?fenced_retry,
            ?response_timeout,
            "ClusterConfig::fenced_retry is not shorter than SiloConfig::response_timeout: messages without a deadline of their own, outcomes of calls included, may be lost at a drain or a fence"
        );
    }
}

/// Nothing hears of the settings, as this silo does not trace.
#[cfg(not(feature = "tracing"))]
pub(super) const fn warn_of_short_timeout<S: Silo>(_: &S, _: Duration) {}

/// An interface a silo serves, its version, and which of its keys the silo
/// may host.
type Advert<S> = (Fingerprint, u16, Eligibility<S>);

/// How one of a silo's advertisements stands in the directory.
#[derive(Debug, Clone, Copy, Default)]
struct Mark {
    /// The directory has yet to answer it.
    asked: bool,
    /// The lease lapsed since it was asked, so that the
    /// directory may have dropped it.
    stale: bool,
    /// Whether the directory answered it, or left it unanswered, under the
    /// silo's lease.
    tried: bool,
}

/// What a silo advertises for now, never asking the directory
/// for the same twice at a time.
struct Adverts<'a, S: Silo> {
    served: &'a [Advert<S>],
    /// As what it advertises them.
    hosting: Hosting,
    marks: Vec<Mark>,
    /// The silo is to advertise them as something else, and only waits
    /// for what it asked already.
    retiring: bool,
}

impl<'a, S: Silo> Adverts<'a, S> {
    fn new(served: &'a [Advert<S>], hosting: Hosting) -> Self {
        Self {
            served,
            hosting,
            marks: served.iter().map(|_| Mark::default()).collect(),
            retiring: false,
        }
    }

    /// Those to ask for now, each with its place: all that the directory
    /// does not have to answer yet, and none once retiring.
    fn ask(&mut self) -> Vec<(usize, Advert<S>)> {
        let retiring = self.retiring;
        self.marks
            .iter_mut()
            .zip(self.served)
            .enumerate()
            .filter(|(_, (mark, _))| !retiring && !mark.asked)
            .map(|(at, (mark, &advert))| {
                mark.asked = true;
                (at, advert)
            })
            .collect()
    }

    /// The directory answered the one at `at`. Hands it back to ask for it
    /// again at once when the lease lapsed meanwhile.
    fn answered(&mut self, at: usize) -> Option<(usize, Advert<S>)> {
        let mark = self.marks.get_mut(at)?;
        if mem::take(&mut mark.stale) {
            return self.served.get(at).map(|&advert| (at, advert));
        }
        mark.asked = false;
        mark.tried = true;
        None
    }

    /// The lease lapsed, and every advertisement with it.
    fn lapse(&mut self) {
        for mark in &mut self.marks {
            mark.stale = mark.asked && !self.retiring;
            mark.tried = false;
        }
    }

    /// Ask for none any more.
    fn retire(&mut self) {
        self.retiring = true;
        for mark in &mut self.marks {
            mark.stale = false;
        }
    }

    /// Whether the silo may go on to advertise them as something else.
    fn retired(&self) -> bool {
        self.retiring && !self.marks.iter().any(|mark| mark.asked)
    }

    /// Whether the directory answered each, or left it
    /// unanswered, under the silo's lease.
    fn tried(&self) -> bool {
        !self.retiring && self.marks.iter().all(|mark| mark.tried)
    }
}

/// Whether the silo is fenced, and whether it was before the last renewal
/// of its lease was asked: a renewal lifts only the fences that came before
/// it was asked. Going by the order the fences were heard in, not by the
/// clock, keeps a fence and a renewal within one tick apart.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
enum Fencing {
    #[default]
    Unfenced,
    /// Fenced before the renewal was asked, which lifts that if confirmed.
    Fenced,
    /// Fenced since the renewal was asked, which cannot lift that: only the
    /// next one can.
    FencedSince,
}

impl Fencing {
    /// Take in whether a fence was `heard` of.
    const fn hear(&mut self, heard: bool) {
        if heard {
            *self = Self::FencedSince;
        }
    }

    /// A renewal is asked, after every fence heard of so far.
    const fn ask(&mut self, heard: bool) {
        self.hear(heard);
        if matches!(self, Self::FencedSince) {
            *self = Self::Fenced;
        }
    }

    /// The renewal was confirmed: whether that lifted the fence.
    const fn lift(&mut self) -> bool {
        let lifted = matches!(self, Self::Fenced);
        if lifted {
            *self = Self::Unfenced;
        }
        lifted
    }
}

macro_rules! membership {
    (
        $flavor:ident,
        $handle:ident,
        $spawn:ident :: $method:ident,
        $task:ty,
        $kind:ty,
        [$($send:tt)*],
        [$($bounds:tt)*],
        [$($inbound:tt)*],
        [$($network:tt)*]
    ) => {
        pub(in crate::cluster::ingress) mod $flavor {
            use alloc::vec::Vec;
            use core::future::poll_fn;
            use core::task::Poll;
            use core::pin::pin;
            use core::time::Duration;

            use futures_util::future::{Fuse, FusedFuture as _, FutureExt as _, join_all};
            use futures_util::stream::{FuturesUnordered, StreamExt as _};

            use teatro::system::{Advertise, Hosting, Leave, Renew, Superseded, Term};
            use super::{Advert, Adverts, Fencing};
            use crate::binding::{Binding as _, Capacity, Channels as _, Silo};
            use crate::cluster::ingress::prelude::*;
            use crate::delivery;
            use crate::delivery::Delivery;
            use crate::host::{Sink, Standing};

            /// Send `msg` to the silo's directory and wait for its reply. No
            /// span records it: most are advertisements, renewed for as long
            /// as the silo runs.
            async fn ask_directory<S, M>(silo: &'static S, msg: M) -> Option<M::Reply>
            where
                S: Silo,
                M: teatro::Message<Reply: Send> $($send)*,
                <teatro::system::DirectoryApi<BufferOf<S>, PeerOf<S>> as GrainInterface>::Request: From<M>,
                $($bounds)*
            {
                ask_directory_by(silo, msg, None).await
            }

            /// [`ask_directory`], waiting until `by` at most, if given.
            pub(in crate::cluster::ingress) async fn ask_directory_by<S, M>(silo: &'static S, msg: M, by: Option<Duration>) -> Option<M::Reply>
            where
                S: Silo,
                M: teatro::Message<Reply: Send> $($send)*,
                <teatro::system::DirectoryApi<BufferOf<S>, PeerOf<S>> as GrainInterface>::Request: From<M>,
                $($bounds)*
            {
                let (sender, receiver) = ChannelsOf::<S>::channel(Capacity::ONE);
                Delivery::<$kind>::to_pinned(silo, crate::cluster::directory::<S>, (), msg, by, |key, msg| {
                    Envelope::new(key, msg.into(), Sink::awaiting(sender), None)
                })
                .await
                .ok()?;
                let until = delivery::until(silo, by);
                crate::context::Awaiting::<S, M::Reply>::ending(silo, receiver, until).reply().await.ok()
            }

            /// How the directory answered a renewal, if it did.
            type Renewed = Option<Result<Term, Superseded>>;

            /// Renew the silo's lease for `lease`, and hand back which
            /// lease the directory answered that the silo holds, if it did.
            async fn renew<S>(silo: &'static S, lease: Duration) -> Renewed
            where
                S: Silo,
                $($bounds)*
            {
                ask_directory(silo, Renew { lease }).await
            }

            /// Advertise one served interface as `hosting` says, for every key
            /// the silo may host at once, and wait until the directory answered
            /// or did not.
            async fn advertise<S>(
                silo: &'static S,
                (interface, version, eligibility): Advert<S>,
                hosting: Hosting,
            )
            where
                S: Silo,
                $($bounds)*
            {
                let eligible = silo
                    .network()
                    .map(|network| eligibility(silo, &network.codec, network.frame(silo)))
                    .unwrap_or_default();
                let asked = eligible
                    .into_iter()
                    .map(|eligible| ask_directory(silo, Advertise { interface, version, eligible, hosting }));
                let _asked_again_later = join_all(asked).await;
            }

            /// [`advertise`], telling which of the silo's advertisements it
            /// was.
            async fn advertised<S>(
                silo: &'static S,
                at: usize,
                advert: Advert<S>,
                hosting: Hosting,
            ) -> usize
            where
                S: Silo,
                $($bounds)*
            {
                advertise(silo, advert, hosting).await;
                at
            }

            /// Tell the silo's [`Membership`] to move on through `steer`,
            /// and wait until it did.
            pub(in crate::cluster::ingress) async fn steer<S: Silo>(steer: crate::host::Stopper<S>) {
                let (done, finished) = ChannelsOf::<S>::channel(Capacity::ONE);
                if ChannelsOf::<S>::try_send(&steer, done).is_ok() {
                    crate::host::finished::<S>(finished).await;
                }
            }

            /// What the answer to a renewal means for the silo's lease.
            #[derive(Debug, Clone, Copy, PartialEq, Eq)]
            enum Renewal {
                /// The lease the silo knew was renewed.
                Confirmed,
                /// The renewal went unanswered.
                Unconfirmed,
                /// The silo holds another lease than the one it knew,
                /// which lapsed.
                Lapsed,
                /// The silo holds no lease, and gets none while a later run
                /// of its name lives.
                Superseded,
            }

            impl Renewal {
                /// What `answer` means for a silo that knew the lease
                /// `known`, which becomes the one answered, if one was.
                fn of(answer: Renewed, known: &mut Term) -> Self {
                    match answer {
                        Some(Ok(held)) if core::mem::replace(known, held) == held => Self::Confirmed,
                        Some(Ok(_)) => Self::Lapsed,
                        Some(Err(Superseded)) => Self::Superseded,
                        None => Self::Unconfirmed,
                    }
                }
            }

            /// Keeps a silo's lease and advertisements alive in the
            /// directory.
            pub(in crate::cluster::ingress) struct Membership<S: Silo> {
                pub(in crate::cluster::ingress) adverts: Vec<Advert<S>>,
                pub(in crate::cluster::ingress) lease: Duration,
                pub(in crate::cluster::ingress) renew_every: Duration,
            }

            /// What a [`Membership`] hears while it runs.
            enum News<S: Silo> {
                /// The directory answered which lease the silo holds, or did
                /// not.
                Renewed(Renewed),
                /// The directory answered one of the advertisements, or did
                /// not.
                Advertised(usize),
                /// The next renewal is due.
                Due,
                /// The lease was not confirmed for a whole lease.
                Expired,
                /// The silo's drain moved on.
                Moved(Phase<S>),
            }

            /// How far a draining silo got, as its [`Membership`] learns it.
            enum Phase<S: Silo> {
                /// The drain started: no grain may be placed on the silo any
                /// more.
                Draining(crate::host::Done<S>),
                /// Every activation retired: the silo holds nothing any more.
                Drained(crate::host::Done<S>),
            }

            /// Tell every activator of the silo's virtual grains how the
            /// silo's lease stands.
            fn fence<S: Silo>(silo: &'static S, fences: &[crate::host::Fence<S>], standing: Standing) {
                for fence in fences {
                    fence(silo, standing);
                }
            }

            /// Whether the silo was fenced since `alarms` were last heard.
            fn heard<S: Silo>(alarms: &mut crate::host::Finished<S>) -> bool {
                let mut fenced = false;
                while ChannelsOf::<S>::try_recv(alarms).is_some() {
                    fenced = true;
                }
                fenced
            }

            /// Tell every activator what the answer to a renewal means for
            /// the silo's lease, and move `fencing` on: `alarms` tell of the
            /// fences since the renewal was asked. Told again that it was
            /// superseded, the silo stays as it is: of several fences, the
            /// earliest lapse counts.
            fn judge<S: Silo>(
                silo: &'static S,
                fences: &[crate::host::Fence<S>],
                renewal: Renewal,
                fencing: &mut Fencing,
                alarms: &mut crate::host::Finished<S>,
            ) {
                fencing.hear(heard::<S>(alarms));
                match renewal {
                    Renewal::Lapsed => {
                        #[cfg(feature = "tracing")]
                        tracing::warn!(target: crate::trace::CLUSTER, "silo fenced: its lease lapsed");
                        fence(silo, fences, Standing::Fenced(silo.binding().now()));
                        fence(silo, fences, Standing::Renewed);
                        let _lifted = heard::<S>(alarms);
                        *fencing = Fencing::Unfenced;
                    }
                    Renewal::Confirmed => {
                        if fencing.lift() {
                            #[cfg(feature = "tracing")]
                            tracing::info!(target: crate::trace::CLUSTER, "silo fence lifted: its lease was renewed");
                            fence(silo, fences, Standing::Renewed);
                        }
                    }
                    Renewal::Superseded => {
                        #[cfg(feature = "tracing")]
                        tracing::warn!(target: crate::trace::CLUSTER, "silo fenced: a later run took its name");
                        fence(silo, fences, Standing::Fenced(silo.binding().now()));
                        fencing.hear(true);
                    }
                    Renewal::Unconfirmed => {
                        #[cfg(feature = "tracing")]
                        tracing::warn!(
                            target: crate::trace::CLUSTER,
                            "lease not confirmed by the directory"
                        );
                    }
                }
            }

            /// Tell the silo's membership when the silo was fenced, from
            /// wherever the fence came.
            pub(in crate::cluster::ingress) fn alarmed<S: Silo>(silo: &'static S, standing: Standing) {
                if let (Standing::Fenced(_), Some(network)) = (standing, silo.network()) {
                    let _membership_gone = ChannelsOf::<S>::try_send(&network.alarm, ());
                }
            }

            impl<S: Silo> Membership<S> {
                /// End the lease, as a drained silo does, asking again
                /// while the directory does not answer, for one lease at
                /// most. The drain waits on `done` until the directory
                /// answered, or until `until`, the end of its window, once
                /// the first request went unanswered; the silo keeps asking
                /// meanwhile.
                async fn end(&self, silo: &'static S, done: crate::host::Done<S>, until: Option<Duration>)
                where
                    $($bounds)*
                {
                    let started = silo.binding().now();
                    let mut done = Some(done);
                    while ask_directory(silo, Leave).await.is_none()
                        && silo.binding().now().saturating_sub(started) < self.lease
                    {
                        let now = silo.binding().now();
                        let pause = match until {
                            Some(until) if now >= until => {
                                done = None;
                                self.renew_every
                            }
                            Some(until) if done.is_some() => self.renew_every.min(until.saturating_sub(now)),
                            Some(_) | None => self.renew_every,
                        };
                        silo.binding().sleep(pause).await;
                    }
                    drop(done);
                }

                /// Let the lease lapse, last confirmed at `confirmed`, as
                /// activations outlasted the window of the drain waiting on
                /// `done`: their claims keep other silos from running their
                /// grains meanwhile. The activations are fenced first, as
                /// what follows may hang and nothing renews the lease any
                /// more; the drain, whose window passed, waits for no answer
                /// of the directory. The drain is over, so the silo withdraws
                /// what it advertises, once, which spares senders a wait: what
                /// that misses goes with the lease.
                async fn outlast(
                    &self,
                    silo: &'static S,
                    fences: &[crate::host::Fence<S>],
                    done: crate::host::Done<S>,
                    confirmed: Duration,
                ) where
                    $($bounds)*
                {
                    #[cfg(feature = "tracing")]
                    tracing::warn!(
                        target: crate::trace::CLUSTER,
                        "silo fenced: its drain ended while activations ran"
                    );
                    fence(silo, fences, Standing::Fenced(self.lapse(confirmed)));
                    drop(done);
                    for &advert in &self.adverts {
                        let _lapses_otherwise = advertise(silo, advert, Hosting::Withdrawn).await;
                    }
                }

                /// The instant the directory lets the silo's claims lapse at
                /// the earliest, when it last confirmed the lease renewed
                /// at `confirmed`: it keeps them for the renewal period past
                /// the lease.
                fn lapse(&self, confirmed: Duration) -> Duration {
                    confirmed.saturating_add(self.lease).saturating_add(self.renew_every)
                }

                /// How long the silo may still serve when its lease was last
                /// confirmed at `confirmed`.
                fn unconfirmed(&self, silo: &S, confirmed: Duration) -> Duration {
                    confirmed
                        .saturating_add(self.lease)
                        .saturating_sub(silo.binding().now())
                }

                /// Fence the silo, whose lease was last confirmed at
                /// `confirmed` and not for a whole lease since.
                fn expire(&self, silo: &'static S, fences: &[crate::host::Fence<S>], confirmed: Duration) {
                    #[cfg(feature = "tracing")]
                    tracing::warn!(
                        target: crate::trace::CLUSTER,
                        "silo fenced: its lease was not renewed in time"
                    );
                    fence(silo, fences, Standing::Fenced(self.lapse(confirmed)));
                }

                /// Keep the lease and the advertisements until the silo
                /// drained, as [`attend`](Self::attend) does, then drop what
                /// the directory did not answer yet and end the lease, or
                /// [let it lapse](Self::outlast) when `outlasting` tells that
                /// activations still ran as a drain's window passed.
                /// Dropped requests that still reach the directory do no
                /// harm: what they renew or advertise goes with the lease,
                /// and the directory refuses the silo once it left. One that
                /// renews a lease left to lapse only makes it last longer.
                pub(in crate::cluster::ingress) async fn run(
                    self,
                    silo: &'static S,
                    fences: Vec<crate::host::Fence<S>>,
                    (mut alarms, mut outlasting): (crate::host::Finished<S>, crate::host::Finished<S>),
                    mut withdrawn: crate::host::Stop<S>,
                    (mut left, mut windows): (crate::host::Stop<S>, crate::host::DeadlineReceiver<S>),
                ) where
                    $($bounds)*
                {
                    let (done, confirmed) = self
                        .attend(silo, &fences, &mut alarms, &mut withdrawn, &mut left)
                        .await;
                    if ChannelsOf::<S>::try_recv(&mut outlasting).is_some() {
                        drop((withdrawn, left));
                        return self.outlast(silo, &fences, done, confirmed).await;
                    }
                    let until = ChannelsOf::<S>::try_recv(&mut windows);
                    self.end(silo, done, until).await;
                }

                /// Renew the lease every `renew_every`, until `left` tells
                /// that the silo drained, whatever the directory still has
                /// to answer. Once the lease was not confirmed for a whole
                /// lease, another silo may claim this silo's grains once the
                /// directory lets its claims lapse, so it fences its
                /// activations, which stop serving before then. When the
                /// directory names another lease than the one the silo knew,
                /// that one lapsed, and the claims are gone already: the silo
                /// fences its activations at once, and claims afresh under
                /// the lease the directory granted it.
                /// Renewing again lifts a fence, wherever it came from, once
                /// a renewal asked after it was confirmed: a renewal due as
                /// the lease ends is asked after that fence, and lifts it.
                ///
                /// When the directory says that a later run of the silo's
                /// name superseded it, the claims are gone as well, but there
                /// is no lease to claim under: the silo fences at once and
                /// goes on renewing. A lease granted once the later run is
                /// gone is another one, and lifts the fence as after a lapse.
                ///
                /// As each renewal ends, the silo advertises, all at once
                /// and beside the renewals that follow: an advertisement
                /// left unanswered holds up neither those nor the others,
                /// and is asked for again only once the directory answered
                /// it or the response timeout passed. After a lapse every
                /// advertisement is asked for again at once, as the
                /// directory dropped them with the lease; one it had yet to
                /// answer, as soon as it did.
                ///
                /// As `withdrawn` tells that the silo drains, it asks for no
                /// advertisement any more and waits for those under way, as
                /// one dropped could reach the directory after the next. It
                /// then advertises the same as [`Hosting::Draining`], which
                /// takes the place of what it advertised before in one write,
                /// so a lookup finds the silo as one or the other. What went
                /// unanswered is asked for again after the next renewal, but
                /// the drain waits only until the silo tried each once. Handed
                /// back with what waits on `left` is when the lease was last
                /// confirmed.
                async fn attend(
                    &self,
                    silo: &'static S,
                    fences: &[crate::host::Fence<S>],
                    alarms: &mut crate::host::Finished<S>,
                    withdrawn: &mut crate::host::Stop<S>,
                    left: &mut crate::host::Stop<S>,
                ) -> (crate::host::Done<S>, Duration)
                where
                    $($bounds)*
                {
                    let mut adverts = Adverts::<S>::new(&self.adverts, Hosting::Open);
                    let mut confirmed = silo.binding().now();
                    let mut asked = confirmed;
                    let mut fencing = Fencing::default();
                    let mut term = Term::OPENING;
                    let mut draining = None::<crate::host::Done<S>>;
                    let mut advertising = FuturesUnordered::new();
                    let mut renewing = pin!(renew(silo, self.lease).fuse());
                    let mut due = pin!(Fuse::terminated());
                    let mut deadline = pin!(silo.binding().sleep(self.lease).fuse());
                    loop {
                        let retreated = draining.is_none();
                        let news = poll_fn(|cx| {
                            if let Poll::Ready(Some(done)) = ChannelsOf::<S>::poll_recv(left, cx) {
                                return Poll::Ready(News::<S>::Moved(Phase::Drained(done)));
                            }
                            if let Poll::Ready(answer) = renewing.as_mut().poll(cx) {
                                return Poll::Ready(News::Renewed(answer));
                            }
                            if let Poll::Ready(Some(at)) = advertising.poll_next_unpin(cx) {
                                return Poll::Ready(News::Advertised(at));
                            }
                            if retreated
                                && let Poll::Ready(Some(done)) = ChannelsOf::<S>::poll_recv(withdrawn, cx)
                            {
                                return Poll::Ready(News::Moved(Phase::Draining(done)));
                            }
                            if deadline.as_mut().poll(cx).is_ready() {
                                return Poll::Ready(News::Expired);
                            }
                            due.as_mut().poll(cx).map(|()| News::Due)
                        })
                        .await;
                        let mut ask = Vec::new();
                        match news {
                            News::Renewed(answer) => {
                                let renewal = Renewal::of(answer, &mut term);
                                judge(silo, fences, renewal, &mut fencing, alarms);
                                if renewal == Renewal::Lapsed {
                                    adverts.lapse();
                                }
                                if matches!(renewal, Renewal::Confirmed | Renewal::Lapsed) {
                                    confirmed = asked;
                                    deadline.set(silo.binding().sleep(self.unconfirmed(silo, confirmed)).fuse());
                                }
                                let pause = if deadline.is_terminated() {
                                    self.renew_every
                                } else {
                                    self.renew_every.min(self.unconfirmed(silo, confirmed))
                                };
                                due.set(silo.binding().sleep(pause).fuse());
                                ask = adverts.ask();
                            }
                            News::Advertised(at) => ask.extend(adverts.answered(at)),
                            News::Due => {
                                fencing.ask(heard::<S>(alarms));
                                asked = silo.binding().now();
                                renewing.set(renew(silo, self.lease).fuse());
                            }
                            News::Expired => self.expire(silo, fences, confirmed),
                            News::Moved(Phase::Draining(done)) => {
                                draining = Some(done);
                                adverts.retire();
                            }
                            News::Moved(Phase::Drained(done)) => return (done, confirmed),
                        }
                        if adverts.retired() {
                            adverts = Adverts::new(&self.adverts, Hosting::Draining);
                            ask = adverts.ask();
                        }
                        advertising.extend(
                            ask.into_iter()
                                .map(|(at, advert)| advertised(silo, at, advert, adverts.hosting)),
                        );
                        if adverts.tried() {
                            draining = None;
                        }
                    }
                }
            }
        }
    };
}

each_flavor!(membership);

#[cfg(test)]
mod tests {
    use super::Fencing;
    use super::Fencing::Fenced;
    use super::Fencing::FencedSince;
    use super::Fencing::Unfenced;

    #[test]
    fn a_renewal_lifts_only_the_fences_heard_before_it_was_asked() {
        // From a state: as a fence is heard of or not, what hearing and
        // asking make of it; then what a confirmed renewal does.
        let heard = [
            (Unfenced, false, Unfenced, Unfenced),
            (Unfenced, true, FencedSince, Fenced),
            (Fenced, false, Fenced, Fenced),
            (Fenced, true, FencedSince, Fenced),
            (FencedSince, false, FencedSince, Fenced),
            (FencedSince, true, FencedSince, Fenced),
        ];
        for (from, fence, after_hearing, after_asking) in heard {
            let (mut hearing, mut asking) = (from, from);
            hearing.hear(fence);
            asking.ask(fence);
            assert_eq!(
                (hearing, asking),
                (after_hearing, after_asking),
                "{from:?}, fence heard: {fence}"
            );
        }
        let confirmed: [(Fencing, Fencing, bool); 3] = [
            (Unfenced, Unfenced, false),
            (Fenced, Unfenced, true),
            (FencedSince, FencedSince, false),
        ];
        for (from, to, lifted) in confirmed {
            let mut fencing = from;
            assert_eq!((fencing.lift(), fencing), (lifted, to), "{from:?}");
        }
    }
}

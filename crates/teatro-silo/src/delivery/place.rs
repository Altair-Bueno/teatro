//! Places among what is on its way to a peer.

use core::time::Duration;

use crate::binding::Capacity;
use crate::binding::Channels as _;
use crate::binding::Silo;
use crate::cluster::Berth;
use crate::cluster::Board;
use crate::cluster::Load;
use crate::cluster::PeerOf;
use crate::cluster::Rider;
use crate::cluster::Toward;
use crate::cluster::calls;
use crate::delivery::Delivery;
use crate::delivery::turn::nudge;
use crate::flavor::Crosses;
use crate::handle::SiloHandle;
use crate::handle::Waiting;
use crate::host::ChannelsOf;
use crate::host::Envelope;
use crate::host::ReplyReceiver;
use crate::host::recv_until;

/// A place a request, an outcome or a call sent on holds, or is about to be
/// granted, among those on their way to a peer. Dropping it gives the place
/// back, unless what holds it was handed to a link, whose answer gives it back
/// unless the link took the frame, which gives it back once the peer answered.
pub(crate) struct Place<S: Silo> {
    silo: Waiting<S>,
    berth: Option<Berth<PeerOf<S>>>,
    state: State<S>,
}

/// How far a [`Place`] is.
enum State<S: Silo> {
    /// Asked for, and held once it is granted.
    Asked(ReplyReceiver<S>),
    /// Held for a request, and an outcome's once that is granted.
    Turning(ReplyReceiver<S>),
    /// Held. `returned` tells whether what holds it comes back to the silo
    /// as well.
    Held { returned: bool },
}

impl<S: Silo> State<S> {
    /// Where the grant it waits for arrives, if it waits for one.
    const fn grant(&mut self) -> Option<&mut ReplyReceiver<S>> {
        match self {
            Self::Asked(grant) | Self::Turning(grant) => Some(grant),
            Self::Held { .. } => None,
        }
    }
}

impl<S: Silo> Place<S> {
    /// The place `berth` that a frame has, as it is about to leave, or as the
    /// link that carried it settles it. While it is held, the silo's drains
    /// wait for the frame: it goes back only once the ingress has what is sent
    /// again, and the silo was told of what is lost, as `returned` says of the
    /// frame.
    pub(crate) fn settling(silo: &SiloHandle<S>, berth: Berth<PeerOf<S>>, returned: bool) -> Self {
        Self {
            silo: silo.waiting(),
            berth: Some(berth),
            state: State::Held { returned },
        }
    }

    /// Somebody else gives the place back: the answer of the link that the
    /// frame is handed to, or who settles it.
    pub(crate) fn hand(mut self) -> Option<Berth<PeerOf<S>>> {
        self.berth.take()
    }
}

impl<S: Silo> Drop for Place<S> {
    fn drop(&mut self) {
        use crate::binding::Channels as _;
        let Some(mut berth) = self.berth.take() else {
            return;
        };
        let granted = self.state.grant().is_some_and(|grant| {
            ChannelsOf::<S>::close(grant);
            ChannelsOf::<S>::try_recv(grant).is_some()
        });
        let returned = match self.state {
            State::Asked(_) if !granted => return,
            State::Asked(_) => false,
            State::Turning(_) => {
                if granted {
                    berth.rider = Rider::Outcome;
                }
                false
            }
            State::Held { returned } => returned,
        };
        // The calls grain, which counts the places, is gone with its silo.
        if let Some(silo) = self.silo.hold() {
            give_back(&silo, berth, returned);
        }
    }
}

/// Give back, without waiting, the place `berth`: it goes to the calls grain's
/// channel for places of its kind, which has room for every one out, and the
/// grain is woken to read it unless its mailbox is full, which already holds
/// its next turn. `returned` tells whether what held it came back to the silo,
/// to be sent again through its ingress or to be told as lost.
pub(crate) fn give_back<S: Silo>(silo: &SiloHandle<S>, berth: Berth<PeerOf<S>>, returned: bool) {
    let Some(network) = silo.network() else {
        return;
    };
    if network.landing.give_back(berth, returned) {
        nudge(silo);
    }
}

impl<F> Delivery<F> {
    /// Take a place for an outcome or a call sent on, as `rider` says, among
    /// those on their way to `peer`, until `until`. `None` when no place came
    /// in time.
    pub(super) async fn board<S>(
        silo: &SiloHandle<S>,
        peer: PeerOf<S>,
        rider: Rider,
        until: Duration,
    ) -> Option<Place<S>>
    where
        S: Silo,
        F: Crosses<S>,
    {
        let (grant, granted) = ChannelsOf::<S>::channel(Capacity::ONE);
        let load = if rider == Rider::SentOn {
            Load::SentOn
        } else {
            Load::Outcome
        };
        let toward = Toward::Peer(peer);
        let berth = Some(Berth {
            toward: toward.clone(),
            rider,
        });
        let place = Place {
            silo: silo.waiting(),
            berth,
            state: State::Asked(granted),
        };
        Self::to_pinned(
            silo,
            calls::<S>,
            (),
            Board::<S> {
                toward,
                load,
                grant,
            },
            Some(until),
            |key, msg| Envelope::internal(key, msg.into()),
        )
        .await
        .ok()?;
        Self::seat(silo, place, until).await
    }

    /// Turn the place of a request to `peer` into one of the outcome
    /// that its answer brought, so that the next request may leave
    /// while the silo takes the outcome in, and hand it back; or, for
    /// a request that was `offered` on a turn, and so has no place,
    /// take a new one. A drain
    /// sees one of the two all the while. It waits without limit, for
    /// the calls grain alone, unless as many outcomes are on their way
    /// as the binding has room for: then for one of them to land.
    pub(crate) async fn turn<S>(silo: &SiloHandle<S>, peer: PeerOf<S>, offered: bool) -> Place<S>
    where
        S: Silo,
        F: Crosses<S>,
    {
        let (grant, granted) = ChannelsOf::<S>::channel(Capacity::ONE);
        let toward = Toward::Peer(peer);
        let berth = Some(Berth {
            toward: toward.clone(),
            rider: if offered {
                Rider::Outcome
            } else {
                Rider::Request
            },
        });
        let mut place = Place {
            silo: silo.waiting(),
            berth,
            state: if offered {
                State::Asked(granted)
            } else {
                State::Turning(granted)
            },
        };
        let mailbox = calls::<S>(silo).and_then(|host| host.mailbox(silo, &()).cloned());
        let Some(mailbox) = mailbox else {
            return place;
        };
        let load = if offered {
            Load::Outcome
        } else {
            Load::Brought
        };
        let _calls_gone = Self::offer_for(
            silo,
            mailbox,
            None,
            Board::<S> {
                toward,
                load,
                grant,
            },
            |msg| Envelope::internal((), msg.into()),
        )
        .await;
        let Some(grant) = place.state.grant() else {
            return place;
        };
        if ChannelsOf::<S>::recv(grant).await.is_some() {
            place.state = State::Held { returned: false };
            place.berth = place.berth.take().map(|berth| Berth {
                rider: Rider::Outcome,
                ..berth
            });
        }
        place
    }

    /// Wait until `place` is granted, or until `until`. `None` when
    /// no grant came in time, or the grant closed unheard.
    async fn seat<S>(silo: &SiloHandle<S>, mut place: Place<S>, until: Duration) -> Option<Place<S>>
    where
        S: Silo,
        F: Crosses<S>,
    {
        let grant = place.state.grant()?;
        recv_until(silo, grant, until).await?.ok()?;
        place.state = State::Held { returned: false };
        Some(place)
    }
}

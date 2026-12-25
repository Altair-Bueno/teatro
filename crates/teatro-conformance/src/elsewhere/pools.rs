//! Scenarios for the pooled and stateless grains that several silos serve: a
//! sender draws one of those silos for each message.
//!
//! The draw is fixed by the silo's seed, but which silo it picks when is not
//! what these scenarios are about: they send until each silo was reached,
//! a bounded number of times, or so often that a silo goes undrawn with a
//! negligible chance.

use teatro::Refusal;
use teatro::system::Eligible;
use teatro::system::Loss;
use teatro::system::Sharing;

use super::leaving::occupy;
use super::*;
use crate::RESPONSE_TIMEOUT;

/// How many messages a scenario sends at most to reach two silos, or one of
/// two: a draw misses one of them that often once in `2^63` runs.
const DRAWS: u32 = 64;

/// How long a sender remembers who serves a key, where a scenario waits for
/// that to pass.
const TTL: Duration = Duration::from_millis(200);

/// The hostings several silos serve by themselves.
const SHARED: [Hosting; 2] = [Hosting::Pooled, Hosting::Hired];

/// What the two silos serving [`HERE`] pool it under.
const SERVED: &[u32] = &[HERE];

/// Fail the scenario when `work` does not end, as an engine that goes round
/// in circles would not.
async fn limited<B: Binding>(binding: &B, work: impl Future<Output = ()>) {
    let done = ended_within(binding, PATIENCE * 6, work).await;
    assert!(done.is_some(), "the scenario did not end");
}

/// Start the silo `me`, which pools [`HERE`] and hosts the stateless grains.
async fn serve<B: Binding + SpawnLocal + Clone>(yard: &mut Yard<B>, me: KitPeer) -> Site<B> {
    yard.kiosks = Kiosks::Here;
    yard.start(me, SERVED, None).await
}

/// Start [`NONE`], which only reaches grains elsewhere, once the directory
/// says that each of `silos` serves [`HERE`].
async fn sender<B: Binding + SpawnLocal + Clone>(yard: &mut Yard<B>, silos: &[KitPeer]) -> Site<B> {
    yard.kiosks = Kiosks::Elsewhere;
    let none = yard.start(NONE, &[], None).await;
    served_by(yard, &none, silos).await;
    yard.forget_questions();
    none
}

/// Wait until the directory answers that each of `silos`, and no other, serves
/// the bin and the kiosk [`HERE`].
async fn served_by<B: Binding + SpawnLocal + Clone>(
    yard: &Yard<B>,
    site: &Site<B>,
    silos: &[KitPeer],
) {
    let interfaces = [
        Fingerprint::interface::<BinApi>(),
        Fingerprint::interface::<KioskApi>(),
    ];
    let deadline = yard.binding.now().saturating_add(PATIENCE);
    for interface in interfaces {
        loop {
            let locate = Locate::new(interface, 1, counter_key(HERE));
            let located = claims(site, ONE, locate).await;
            if matches!(
                &located,
                Located::Among(named)
                    if named.len() == silos.len() && silos.iter().all(|silo| named.contains(silo))
            ) {
                break;
            }
            assert!(
                yard.binding.now() < deadline,
                "the directory answers {located:?}, not the set of {silos:?}"
            );
            yard.binding.sleep(Duration::from_millis(1)).await;
        }
    }
}

/// Call the `hosting` grain [`HERE`] from `from` with `item`, and return the
/// silo that ran it.
async fn served<B: Binding + SpawnLocal + Clone>(
    yard: &mut Yard<B>,
    from: &Site<B>,
    hosting: Hosting,
    item: u32,
) -> KitPeer {
    let told = from.call(hosting, HERE, item).await;
    assert_eq!(told, Learnt::Told(Ok(item)), "{hosting:?}");
    let (at, key, ran) = yard.turn().await;
    assert_eq!((key, ran), (HERE, Ran::Stow(item)), "{hosting:?}");
    at
}

/// Call the `hosting` grain [`HERE`] from `from` until each of `silos` ran a
/// call, and no other may run one.
async fn reach<B: Binding + SpawnLocal + Clone>(
    yard: &mut Yard<B>,
    from: &Site<B>,
    hosting: Hosting,
    silos: &[KitPeer],
) {
    let mut left = silos.to_vec();
    for item in 0..DRAWS {
        let at = served(yard, from, hosting, item).await;
        assert!(silos.contains(&at), "{hosting:?}: silo {at} ran a call");
        left.retain(|silo| *silo != at);
        if left.is_empty() {
            return;
        }
    }
    assert!(left.is_empty(), "{hosting:?}: {left:?} was sent nothing");
}

/// Keeps the frames of one silo from another, or lets them through.
struct Tap<B: Binding>(Sender<B, bool>);

impl<B: Binding + SpawnLocal + Clone> Tap<B> {
    /// Tap the frames the silo joining `yard` next sends to `peer`: they pass
    /// until [hushed](Self::hush).
    fn new(yard: &mut Yard<B>, peer: KitPeer) -> Self {
        let real = yard.wires.iter().find(|(at, _)| *at == peer);
        let Some(real) = real.map(|(_, wire)| wire.clone()) else {
            unreachable!("every silo of a yard has a wire");
        };
        let (wire, mut tapped): (KitFrames<B>, KitInbox<B>) =
            B::Channels::channel(Capacity::Unbounded);
        let (switch, mut switched) = B::Channels::channel(Capacity::Unbounded);
        let passing: LocalTask = Box::pin(async move {
            let mut hushed = false;
            while let Some(sent) = B::Channels::recv(&mut tapped).await {
                while let Some(now) = B::Channels::try_recv(&mut switched) {
                    hushed = now;
                }
                // A frame dropped with its receipt may have arrived, for all
                // its sender knows.
                if !hushed {
                    let _peer_gone = B::Channels::try_send(&real, sent);
                }
            }
        });
        assert!(
            yard.binding.spawn_local(passing).is_ok(),
            "the binding refused a tap"
        );
        yard.taps.push((peer, wire));
        Self(switch)
    }

    /// Have the silo stop answering, or answer again, for every frame sent
    /// from now on.
    fn hush(&self, hushed: bool) {
        let told = B::Channels::try_send(&self.0, hushed);
        assert!(told.is_ok(), "the tap is gone");
    }
}

/// A silo advertises the keys it pools and its stateless grains as ones that
/// each silo serves by itself, and the keys it pins as its own.
///
/// Fails when a silo advertises either kind of host as the other.
pub async fn silos_say_which_grains_each_serves_by_itself<H: Harness>(binding: H::Binding) {
    limited(&binding, async {
        let mut yard = Yard::new::<H>(binding.clone());
        let one = serve(&mut yard, ONE).await;
        served_by(&yard, &one, &[ONE]).await;
        let shelf = Fingerprint::interface::<ShelfApi>();
        let located = loop {
            let locate = Locate::new(shelf, 1, counter_key(HERE));
            match claims(&one, ONE, locate).await {
                Located::Nowhere => yard.binding.sleep(Duration::from_millis(1)).await,
                located @ (Located::At(_) | Located::Among(_) | Located::Draining) => {
                    break located;
                }
            }
        };
        assert_eq!(located, Located::At(ONE));
    })
    .await;
}

/// The messages of one silo reach every silo that pools their key, and every
/// silo that hosts a stateless grain the sender's does not, without waiting
/// out a location's time to live.
///
/// Fails when a sender draws a silo once and stays with it.
pub async fn messages_reach_every_silo_serving_their_grain<H: Harness>(binding: H::Binding) {
    limited(&binding, async {
        let mut yard = Yard::new::<H>(binding.clone());
        yard.located_for = None;
        let _one = serve(&mut yard, ONE).await;
        let _two = serve(&mut yard, TWO).await;
        let none = sender(&mut yard, &[ONE, TWO]).await;
        for hosting in SHARED {
            reach(&mut yard, &none, hosting, &[ONE, TWO]).await;
        }
        assert!(yard.stays_quiet().await);
    })
    .await;
}

/// A silo that starts to pool a key, or to host its stateless grain, is sent
/// messages once the time to live of the sender's location passed.
///
/// Fails when a sender never asks again who serves a key it remembers.
pub async fn silos_serving_a_grain_later_are_sent_to<H: Harness>(binding: H::Binding) {
    limited(&binding, async {
        let mut yard = Yard::new::<H>(binding.clone());
        yard.located_for = Some(TTL);
        let _one = serve(&mut yard, ONE).await;
        let none = sender(&mut yard, &[ONE]).await;
        for hosting in SHARED {
            assert_eq!(served(&mut yard, &none, hosting, 7).await, ONE);
        }
        let _two = serve(&mut yard, TWO).await;
        served_by(&yard, &none, &[ONE, TWO]).await;
        yard.binding.sleep(TTL * 2).await;
        for hosting in SHARED {
            reach(&mut yard, &none, hosting, &[ONE, TWO]).await;
        }
        assert!(yard.stays_quiet().await);
    })
    .await;
}

/// A pool on a silo that stops answering is sent no more messages after the
/// first that may not have arrived, which its caller is told of, and which no
/// other silo runs. The others go to the other silos, and nobody asks the
/// directory for that.
///
/// Fails when a sender goes on drawing the silent silo, sends the message in
/// doubt again, or forgets every silo of the set over one.
pub async fn silent_silos_are_sent_no_more_messages_to_a_pool<H: Harness>(binding: H::Binding) {
    limited(&binding, async {
        let mut yard = Yard::new::<H>(binding.clone());
        yard.located_for = None;
        let _one = serve(&mut yard, ONE).await;
        let _two = serve(&mut yard, TWO).await;
        let tap = Tap::new(&mut yard, TWO);
        let none = sender(&mut yard, &[ONE, TWO]).await;
        reach(&mut yard, &none, Hosting::Pooled, &[ONE, TWO]).await;
        yard.forget_questions();
        tap.hush(true);
        let mut doubted = false;
        for item in DRAWS..2 * DRAWS {
            match none.call(Hosting::Pooled, HERE, item).await {
                Learnt::Told(Ok(_)) => {
                    assert_eq!(yard.turn().await, (ONE, HERE, Ran::Stow(item)));
                }
                told @ (Learnt::HandedBack(_) | Learnt::Told(_)) => {
                    assert_eq!(told, Learnt::Told(Err(CallError::NoReply)));
                    doubted = true;
                    break;
                }
            }
        }
        assert!(doubted, "the silent silo was sent nothing");
        // A caller may hear of the silence before the activator does.
        assert!(yard.stays_quiet().await);
        for item in 2 * DRAWS..3 * DRAWS {
            let at = served(&mut yard, &none, Hosting::Pooled, item).await;
            assert_eq!(at, ONE);
        }
        assert_eq!(yard.questions(), []);
        assert!(yard.stays_quiet().await);
    })
    .await;
}

/// Once every silo of a set stopped answering, a sender asks the directory
/// again who serves the key, and its messages arrive.
///
/// Fails when a sender remembers an empty set, and refuses messages or waits
/// out the time to live before it asks.
pub async fn sets_of_silos_that_were_all_given_up_are_looked_up_again<H: Harness>(
    binding: H::Binding,
) {
    limited(&binding, async {
        let mut yard = Yard::new::<H>(binding.clone());
        yard.located_for = None;
        let _one = serve(&mut yard, ONE).await;
        let _two = serve(&mut yard, TWO).await;
        let taps = [Tap::new(&mut yard, ONE), Tap::new(&mut yard, TWO)];
        let none = sender(&mut yard, &[ONE, TWO]).await;
        reach(&mut yard, &none, Hosting::Pooled, &[ONE, TWO]).await;
        yard.forget_questions();
        for tap in &taps {
            tap.hush(true);
        }
        // One for each silo of the set, as the activator hears of each silence
        // before the next. The caller may hear of it earlier.
        for item in DRAWS..DRAWS + 2 {
            let told = none.call(Hosting::Pooled, HERE, item).await;
            assert_eq!(told, Learnt::Told(Err(CallError::NoReply)));
            assert!(yard.stays_quiet().await);
        }
        for tap in &taps {
            tap.hush(false);
        }
        served(&mut yard, &none, Hosting::Pooled, 2 * DRAWS).await;
        assert!(!yard.questions().is_empty(), "nobody asked the directory");
        assert!(yard.stays_quiet().await);
    })
    .await;
}

/// Fill the pool of `site`, whose mailbox takes one message: keep its members
/// busy, and queue `item`. What comes back lets the members go.
async fn fill<B: Binding + SpawnLocal + Clone>(
    yard: &mut Yard<B>,
    site: &Site<B>,
    item: u32,
) -> Vec<Relief<B>> {
    let releases = occupy(yard, site, Hosting::Pooled, HERE).await;
    assert_eq!(site.post(Hosting::Pooled, HERE, item).await, Ok(()));
    let full = site.call(Hosting::Pooled, HERE, item + 1).await;
    let refused = CallError::Refused(Refusal::Full);
    assert_eq!(full, Learnt::HandedBack(refused), "not full");
    releases
}

/// A bounded pool that is full passes the messages of other silos on to a
/// pool that has room.
///
/// Fails when a message stays with the full silo it was drawn for.
pub async fn full_pools_pass_messages_on_to_pools_with_room<H: Harness>(binding: H::Binding) {
    limited(&binding, async {
        let mut yard = Yard::new::<H>(binding.clone());
        yard.located_for = None;
        let _one = serve(&mut yard, ONE).await;
        yard.mailbox = Capacity::ONE;
        let two = serve(&mut yard, TWO).await;
        let none = sender(&mut yard, &[ONE, TWO]).await;
        let releases = fill(&mut yard, &two, DRAWS).await;
        for item in 0..DRAWS / 2 {
            let at = served(&mut yard, &none, Hosting::Pooled, item).await;
            assert_eq!(at, ONE);
        }
        for item in DRAWS / 2..DRAWS {
            assert_eq!(none.post(Hosting::Pooled, HERE, item).await, Ok(()));
            assert_eq!(yard.turn().await, (ONE, HERE, Ran::Stow(item)));
        }
        // The first asks who serves the key, any other comes from a full pool.
        assert!(yard.questions().len() > 1, "the full pool was sent nothing");
        drop(releases);
        assert_eq!(yard.turn().await, (TWO, HERE, Ran::Stow(DRAWS)));
        assert!(yard.stays_quiet().await);
    })
    .await;
}

/// When every pool of a key is full, a call is refused and a one-way message
/// reported refused, as with one pool, and neither runs later.
///
/// Fails when a sender drops a message that it found no room for without
/// telling, or runs it after it told that it was refused.
pub async fn messages_that_every_pool_is_full_for_are_refused<H: Harness>(binding: H::Binding) {
    limited(&binding, async {
        let mut yard = Yard::new::<H>(binding.clone());
        yard.mailbox = Capacity::ONE;
        let one = serve(&mut yard, ONE).await;
        let two = serve(&mut yard, TWO).await;
        yard.patience = RESPONSE_TIMEOUT;
        let none = sender(&mut yard, &[ONE, TWO]).await;
        let ones = fill(&mut yard, &one, DRAWS).await;
        let twos = fill(&mut yard, &two, 2 * DRAWS).await;
        let called = none.call(Hosting::Pooled, HERE, 7).await;
        assert!(
            matches!(
                called,
                Learnt::Told(Err(CallError::Refused(Refusal::Full)))
                    | Learnt::HandedBack(CallError::Refused(Refusal::Full))
            ),
            "{called:?}"
        );
        assert_eq!(none.post(Hosting::Pooled, HERE, 8).await, Ok(()));
        assert_eq!(yard.loss().await, Loss::Full);
        drop((ones, twos));
        let mut queued = [yard.turn().await, yard.turn().await];
        queued.sort_unstable_by_key(|(at, ..)| *at);
        let both = [
            (ONE, HERE, Ran::Stow(DRAWS)),
            (TWO, HERE, Ran::Stow(2 * DRAWS)),
        ];
        assert_eq!(queued, both);
        assert!(yard.stays_quiet().await);
    })
    .await;
}

/// A silo with a pool of its own uses that one, also while it is full and
/// another silo's has room.
///
/// Fails when a silo draws among all pools of a key, its own included, or
/// passes what its own cannot take on to another.
pub async fn silos_use_their_own_pool_even_when_it_is_full<H: Harness>(binding: H::Binding) {
    limited(&binding, async {
        let mut yard = Yard::new::<H>(binding.clone());
        let _one = serve(&mut yard, ONE).await;
        yard.mailbox = Capacity::ONE;
        let two = serve(&mut yard, TWO).await;
        served_by(&yard, &two, &[ONE, TWO]).await;
        for item in 0..DRAWS / 2 {
            assert_eq!(served(&mut yard, &two, Hosting::Pooled, item).await, TWO);
        }
        let releases = fill(&mut yard, &two, DRAWS).await;
        assert!(yard.stays_quiet().await);
        drop(releases);
        assert_eq!(yard.turn().await, (TWO, HERE, Ran::Stow(DRAWS)));
        assert!(yard.stays_quiet().await);
    })
    .await;
}

/// A drain of one of the silos serving a key loses no message, and moves the
/// one-way messages of the senders to the others. The drained silo still
/// serves calls to its pool, and sends those to its stateless grains on.
///
/// Fails when a message of a drain is lost or run twice, or when a one-way
/// message runs on the drained silo afterwards.
pub async fn drains_of_one_silo_serving_a_grain_lose_no_message<H: Harness>(binding: H::Binding) {
    limited(&binding, async {
        let mut yard = Yard::new::<H>(binding.clone());
        let _one = serve(&mut yard, ONE).await;
        let two = serve(&mut yard, TWO).await;
        let none = sender(&mut yard, &[ONE, TWO]).await;
        for hosting in SHARED {
            reach(&mut yard, &none, hosting, &[ONE, TWO]).await;
        }
        let load = async {
            for item in 0..DRAWS / 2 {
                for hosting in SHARED {
                    let told = none.call(hosting, HERE, item).await;
                    assert_eq!(told, Learnt::Told(Ok(item)), "{hosting:?}");
                    assert_eq!(none.post(hosting, HERE, item).await, Ok(()));
                }
            }
        };
        // Each item was called and posted, for each hosting. They are heard as
        // they run, since a channel of embassy does not hold them all.
        let heard = async {
            let mut ran = Vec::new();
            for _ in 0..DRAWS / 2 * 4 {
                let (_, _, stowed) = yard.turn().await;
                let Ran::Stow(item) = stowed else {
                    unreachable!("nothing else was sent");
                };
                ran.push(item);
            }
            ran
        };
        let drain = two.running.drain(DrainConfig::default());
        let (drained, ((), mut ran)) = join(drain, join(load, heard)).await;
        assert_eq!(drained, Drained::default());
        ran.sort_unstable();
        let sent: Vec<u32> = (0..DRAWS / 2).flat_map(|item| [item; 4]).collect();
        assert_eq!(ran, sent, "a message was lost or ran twice");
        for hosting in SHARED {
            for item in DRAWS..2 * DRAWS {
                assert_eq!(none.post(hosting, HERE, item).await, Ok(()));
                let ran = (ONE, HERE, Ran::Stow(item));
                assert_eq!(yard.turn().await, ran, "{hosting:?}");
            }
        }
        assert!(yard.stays_quiet().await);
    })
    .await;
}

/// A silo that is sent a message for a grain it does not serve, though the
/// directory names it, sends it on to a silo that serves the grain, and not
/// back to the one it came from, which the directory names as well.
///
/// Fails when a silo that sends a message on draws among all silos of the set.
pub async fn messages_sent_on_go_to_another_silo_than_their_sender<H: Harness>(
    binding: H::Binding,
) {
    limited(&binding, async {
        let mut yard = Yard::new::<H>(binding.clone());
        yard.located_for = None;
        yard.forwards = 1;
        let _two = serve(&mut yard, TWO).await;
        yard.kiosks = Kiosks::Elsewhere;
        let _one = yard.start(ONE, &[], None).await;
        let none = yard.start(NONE, &[], None).await;
        for interface in [
            Fingerprint::interface::<BinApi>(),
            Fingerprint::interface::<KioskApi>(),
        ] {
            for silo in [ONE, NONE] {
                let advert = Advertise {
                    interface,
                    version: 1,
                    eligible: Eligible::Key(counter_key(HERE)),
                    hosting: teatro::system::Hosting::Open,
                    sharing: Sharing::Each,
                };
                claims(&none, silo, advert).await;
            }
        }
        served_by(&yard, &none, &[ONE, TWO, NONE]).await;
        yard.forget_questions();
        for hosting in SHARED {
            for item in 0..DRAWS {
                assert_eq!(none.post(hosting, HERE, item).await, Ok(()));
                let ran = (TWO, HERE, Ran::Stow(item));
                assert_eq!(yard.turn().await, ran, "{hosting:?}");
            }
            let mut asked = yard.questions().into_iter();
            assert!(
                asked.any(|(by, ..)| by == ONE),
                "{hosting:?}: nothing was sent on"
            );
        }
        assert!(yard.stays_quiet().await);
    })
    .await;
}

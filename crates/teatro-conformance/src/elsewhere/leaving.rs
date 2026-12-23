//! Scenarios for what peers send to the pinned, pooled and stateless grains
//! of a silo that drains, and then goes on running.

use futures_util::future::Either;
use futures_util::future::select;

use super::*;

/// The three kinds of grain that keep running through a drain.
const KEPT: [Hosting; 3] = [Hosting::Pinned, Hosting::Pooled, Hosting::Hired];

/// Two keys [`ONE`] pins and pools, in the scenarios here.
const LEFT_BEHIND: &[u32] = &[HERE, MOVED];

/// [`ONE`], hosting every grain of [`LEFT_BEHIND`], and [`NONE`], which only
/// reaches grains elsewhere.
async fn departing<H: Harness>(binding: H::Binding) -> (Yard<H::Binding>, [Site<H::Binding>; 2]) {
    let mut yard = Yard::new::<H>(binding);
    let sites = depart(&mut yard).await;
    (yard, sites)
}

/// Start those silos in `yard`.
async fn depart<B: Binding + SpawnLocal + Clone>(yard: &mut Yard<B>) -> [Site<B>; 2] {
    yard.kiosks = Kiosks::Here;
    let one = yard.start(ONE, LEFT_BEHIND, None).await;
    yard.kiosks = Kiosks::Elsewhere;
    let none = yard.start(NONE, &[], None).await;
    named(yard, &none, Located::At(ONE)).await;
    [one, none]
}

/// Wait until the directory answers `located` for every grain of
/// [`LEFT_BEHIND`].
async fn named<B: Binding + SpawnLocal + Clone>(
    yard: &Yard<B>,
    site: &Site<B>,
    located: Located<KitPeer>,
) {
    for key in LEFT_BEHIND {
        yard.finds(site, *key, located).await;
    }
    let interface = Fingerprint::interface::<KioskApi>();
    while claims(site, ONE, Locate::new(interface, 1, counter_key(HERE))).await != located {
        yard.binding.sleep(Duration::from_millis(1)).await;
    }
}

/// Start [`LATER`], hosting what [`ONE`] does.
async fn succeed<B: Binding + SpawnLocal + Clone>(yard: &mut Yard<B>) -> Site<B> {
    yard.kiosks = Kiosks::Here;
    yard.start(LATER, LEFT_BEHIND, None).await
}

/// Have `from` learn that `key` lives on [`ONE`].
async fn learn<B: Binding + SpawnLocal + Clone>(
    yard: &mut Yard<B>,
    from: &Site<B>,
    hosting: Hosting,
    key: u32,
) {
    assert_eq!(from.call(hosting, key, 0).await, Learnt::Told(Ok(0)));
    assert_eq!(yard.turn().await, (ONE, key, Ran::Stow(0)), "{hosting:?}");
}

/// Keep the grain `key` of `site` busy, with every member of its pool;
/// dropping what comes back lets it go.
async fn occupy<B: Binding + SpawnLocal + Clone>(
    yard: &mut Yard<B>,
    site: &Site<B>,
    hosting: Hosting,
    key: u32,
) -> Vec<Relief<B>> {
    let members = match hosting {
        Hosting::Pooled => MEMBERS.get(),
        Hosting::Pinned | Hosting::Hired => 1,
    };
    let mut releases = Vec::new();
    for _ in 0..members {
        let occupied = on!(hosting, Api => {
            site.client.post_local(&GrainId::<Api>::new(key), Occupy).await.is_ok()
        });
        assert!(occupied, "{hosting:?}: the message was handed back");
        releases.push(heard(&yard.binding, &mut yard.busy.1).await);
    }
    releases
}

/// How often [`ONE`] asked the directory where the stateless grain `key`
/// lives.
fn sought<B: Binding + SpawnLocal + Clone>(yard: &mut Yard<B>, key: u32) -> usize {
    let question = (ONE, Fingerprint::interface::<KioskApi>(), counter_key(key));
    let asked = yard.questions().into_iter();
    asked.filter(|asked| *asked == question).count()
}

/// Requests of a peer for the stateless grains of a silo that drains run on
/// another silo hosting them, during the drain and after it, although the peer
/// remembers the first: that one asks the directory once. Its own run there.
pub async fn callers_of_stateless_grains_move_on_from_a_silo_that_drains<H: Harness>(
    binding: H::Binding,
) {
    let (mut yard, [one, none]) = departing::<H>(binding).await;
    learn(&mut yard, &none, Hosting::Hired, HERE).await;
    let _later = succeed(&mut yard).await;
    let release = occupy(&mut yard, &one, Hosting::Hired, HERE).await;
    yard.forget_questions();
    let load = async {
        named(&yard, &none, Located::At(LATER)).await;
        for item in 1..4 {
            let called = none.call(Hosting::Hired, HERE, item).await;
            assert_eq!(called, Learnt::Told(Ok(item)));
            assert_eq!(yard.turn().await, (LATER, HERE, Ran::Stow(item)));
        }
        assert_eq!(one.call(Hosting::Hired, HERE, 4).await, Learnt::Told(Ok(4)));
        assert_eq!(yard.turn().await, (ONE, HERE, Ran::Stow(4)));
        drop(release);
    };
    let (drained, ()) = join(one.running.drain(DrainConfig::default()), load).await;
    assert_eq!(drained, Drained::default());
    assert_eq!(none.post(Hosting::Hired, HERE, 5).await, Ok(()));
    assert_eq!(yard.turn().await, (LATER, HERE, Ran::Stow(5)));
    assert_eq!(sought(&mut yard, HERE), 1);
    assert!(yard.stays_quiet().await);
}

/// Calls of a peer for the stateless grains of a silo that drains are served
/// there while no other silo hosts them, and after the drain, and the silo
/// asks the directory once.
pub async fn callers_of_stateless_grains_are_served_by_the_last_silo_hosting_them<H: Harness>(
    binding: H::Binding,
) {
    let (mut yard, [one, none]) = departing::<H>(binding).await;
    learn(&mut yard, &none, Hosting::Hired, HERE).await;
    let release = occupy(&mut yard, &one, Hosting::Hired, HERE).await;
    yard.forget_questions();
    let load = async {
        named(&yard, &none, Located::Draining).await;
        let calls = (1..4).map(|item| none.call(Hosting::Hired, HERE, item));
        let told = join_all(calls).await;
        assert_eq!(told, [1, 2, 3].map(|item| Learnt::Told(Ok(item))));
        drop(release);
    };
    let (drained, ()) = join(one.running.drain(DrainConfig::default()), load).await;
    assert_eq!(drained, Drained::default());
    let called = none.call(Hosting::Hired, HERE, 4).await;
    assert_eq!(called, Learnt::Told(Ok(4)));
    for _ in 0..4 {
        let (at, _, _) = yard.turn().await;
        assert_eq!(at, ONE);
    }
    assert_eq!(sought(&mut yard, HERE), 1);
    assert!(yard.stays_quiet().await);
}

/// They are also served there, by an activation each, when the directory never
/// says whether another silo hosts them.
pub async fn callers_of_stateless_grains_are_served_despite_a_silent_directory<H: Harness>(
    binding: H::Binding,
) {
    let (mut yard, [one, none]) = departing::<H>(binding).await;
    learn(&mut yard, &none, Hosting::Hired, UNHEARD).await;
    let drained = one.running.drain(DrainConfig::default()).await;
    assert_eq!(drained, Drained::default());
    let client = none.client;
    let calls = (1..4).map(async |item| {
        let to = GrainId::<KioskApi>::new(UNHEARD);
        let Ok(asked) = client.request_local(&to, Linger(item)).await else {
            return Err(CallError::Refused);
        };
        asked.reply().await
    });
    assert_eq!(join_all(calls).await, [Ok(()); 3]);
    for _ in 1..4 {
        let (at, _, _) = yard.turn().await;
        assert_eq!(at, ONE);
    }
    assert!(yard.stays_quiet().await);
}

/// A request of a peer for a stateless grain of a silo that does not drain
/// starts at most one activation, however long the silo's spawner has no room
/// for it.
pub async fn requests_of_peers_start_one_activation_on_a_full_spawner<H: Harness>(
    binding: H::Binding,
) {
    let mut yard = Yard::new::<H>(binding);
    let (gate, (holds, mut held, release)) = spawn_gate();
    yard.spawning = Some(gate);
    yard.kiosks = Kiosks::Here;
    let one = yard.start(ONE, LEFT_BEHIND, None).await;
    yard.kiosks = Kiosks::Elsewhere;
    let none = yard.start(NONE, &[], None).await;
    named(&yard, &none, Located::At(ONE)).await;
    learn(&mut yard, &none, Hosting::Hired, HERE).await;
    for _ in 0..8 {
        let _spawner_gone = <H::Binding as Binding>::Channels::try_send(&holds, ());
    }
    for _ in 0..2 {
        let idle: LocalTask = Box::pin(ready(()));
        let spawner = GrainId::<SpawnApi<LocalTask>>::new(());
        let handed = one.client.post_local(&spawner, Spawn(idle)).await;
        assert!(handed.is_ok(), "the spawner took no task");
    }
    let to = GrainId::<KioskApi>::new(HERE);
    assert!(none.client.post_local(&to, Hurry(1)).await.is_ok());
    yard.binding.sleep(HURRY * 2).await;
    for _ in 0..8 {
        let _spawner_gone = <H::Binding as Binding>::Channels::try_send(&release, ());
    }
    assert_eq!(one.call(Hosting::Hired, HERE, 2).await, Learnt::Told(Ok(2)));
    let mut started = 0;
    while <H::Binding as Binding>::Channels::try_recv(&mut held).is_some() {
        started += 1;
    }
    assert!(
        started <= 4,
        "the request started {} activations",
        started - 3
    );
}

/// A one-way message of a peer that reaches a silo once its drain looked at
/// what is left is not taken in for a pinned, pooled or stateless grain there:
/// it waits for another silo that hosts the grain. A call is served as before,
/// and so is what the silo sends itself.
pub async fn one_way_messages_after_a_drain_wait_for_the_next_host<H: Harness>(
    binding: H::Binding,
) {
    for hosting in KEPT {
        let (mut yard, [one, none]) = departing::<H>(binding.clone()).await;
        learn(&mut yard, &none, hosting, HERE).await;
        let drained = one.running.drain(DrainConfig::default()).await;
        assert_eq!(drained, Drained::default(), "{hosting:?}");
        assert_eq!(none.call(hosting, HERE, 1).await, Learnt::Told(Ok(1)));
        assert_eq!(yard.turn().await, (ONE, HERE, Ran::Stow(1)), "{hosting:?}");
        assert_eq!(one.post(hosting, HERE, 2).await, Ok(()));
        assert_eq!(yard.turn().await, (ONE, HERE, Ran::Stow(2)), "{hosting:?}");
        assert_eq!(none.post(hosting, HERE, 3).await, Ok(()));
        assert!(none.call_into(hosting, HERE, HERE, 4).await);
        let _later = succeed(&mut yard).await;
        let mut ran = Vec::new();
        for _ in 0..3 {
            let (at, _, turn) = yard.turn().await;
            assert_eq!(at, LATER, "{hosting:?}: {turn:?}");
            ran.push(turn);
        }
        for turn in [Ran::Stow(3), Ran::Stow(4), Ran::Stowed(Ok(4))] {
            assert!(ran.contains(&turn), "{hosting:?}: {ran:?}");
        }
        assert!(yard.stays_quiet().await, "{hosting:?}");
    }
}

/// Such a message is reported lost by its sender's silo at its deadline when
/// no other silo hosts the grain by then.
pub async fn one_way_messages_after_a_drain_are_reported_at_their_deadline<H: Harness>(
    binding: H::Binding,
) {
    for hosting in KEPT {
        let (mut yard, [one, none]) = departing::<H>(binding.clone()).await;
        learn(&mut yard, &none, hosting, HERE).await;
        let drained = one.running.drain(DrainConfig::default()).await;
        assert_eq!(drained, Drained::default(), "{hosting:?}");
        let sent_at = binding.now();
        let posted = on!(hosting, Api => {
            none.client.post_local(&GrainId::<Api>::new(HERE), Hurry(1)).await.is_ok()
        });
        assert!(posted, "{hosting:?}");
        // As the silo waits to try again, or asks where the grain lives.
        let loss = yard.loss().await;
        assert!(
            matches!(loss, Loss::Fenced | Loss::Unserved),
            "{hosting:?}: {loss:?}"
        );
        let waited = binding.now().saturating_sub(sent_at);
        assert!(waited >= HURRY, "{hosting:?}: given up after {waited:?}");
        assert!(yard.stays_quiet().await, "{hosting:?}");
    }
}

/// How many one-way messages a peer keeps on their way at once.
const STREAM: usize = 4;

/// A drain ends clean although a peer never stops sending one-way messages to
/// a grain of the silo: while one of them runs, the next are always on their
/// way. Each of them runs once, there or on the next silo.
pub async fn drains_end_clean_under_a_stream_of_one_way_messages<H: Harness>(binding: H::Binding) {
    for hosting in KEPT {
        let (mut yard, [one, none]) = departing::<H>(binding.clone()).await;
        learn(&mut yard, &none, hosting, HERE).await;
        let _later = succeed(&mut yard).await;
        let another = async || {
            on!(hosting, Api => {
                let sent = none.client.post_local(&GrainId::<Api>::new(HERE), Occupy).await;
                assert!(sent.is_ok(), "{hosting:?}: a message was handed back");
            });
        };
        for _ in 0..STREAM {
            another().await;
        }
        let mut running = Vec::from([heard(&binding, &mut yard.busy.1).await]);
        let (mut sent, mut ran) = (STREAM, 1);
        let mut draining = Box::pin(one.running.drain(DrainConfig::default()));
        let drained = loop {
            let turn = Box::pin(heard(&binding, &mut yard.busy.1));
            // Stateless grains run side by side: one is let go once another
            // runs.
            if hosting != Hosting::Hired {
                running.clear();
            }
            match select(draining, turn).await {
                Either::Left((drained, _)) => break drained,
                Either::Right((release, going_on)) => {
                    ran += 1;
                    another().await;
                    sent += 1;
                    running.push(release);
                    if running.len() > 1 {
                        running.remove(0);
                    }
                    draining = going_on;
                }
            }
        };
        assert_eq!(drained, Drained::default(), "{hosting:?}");
        running.clear();
        while ran < sent {
            heard(&binding, &mut yard.busy.1).await;
            ran += 1;
        }
        assert!(yard.stays_quiet().await, "{hosting:?}");
    }
}

/// The outcome of a call reaches its grain on a silo that drains while the
/// silo takes no one-way messages of peers any more, and once its drain ended
/// waits for another silo that hosts the grain.
pub async fn outcomes_reach_a_silo_until_its_drain_ends<H: Harness>(binding: H::Binding) {
    for hosting in [Hosting::Pinned, Hosting::Pooled] {
        let (mut yard, [one, none]) = departing::<H>(binding.clone()).await;
        let two = yard.start(TWO, &[THERE], None).await;
        yard.finds(&two, THERE, Located::At(TWO)).await;
        for key in LEFT_BEHIND {
            learn(&mut yard, &two, hosting, *key).await;
            learn(&mut yard, &none, hosting, *key).await;
        }
        let last = occupy(&mut yard, &one, hosting, HERE).await;
        let first = occupy(&mut yard, &two, hosting, THERE).await;
        assert!(none.call_into(hosting, THERE, MOVED, 7).await);
        let _later = succeed(&mut yard).await;
        let load = async {
            named(&yard, &none, Located::At(LATER)).await;
            for item in 1.. {
                assert_eq!(none.post(hosting, MOVED, item).await, Ok(()));
                let (at, key, turn) = yard.turn().await;
                assert_eq!((key, turn), (MOVED, Ran::Stow(item)), "{hosting:?}");
                if at == LATER {
                    break;
                }
            }
            drop(first);
            assert_eq!(yard.turn().await, (TWO, THERE, Ran::Stow(7)));
            let outcome = (ONE, MOVED, Ran::Stowed(Ok(7)));
            assert_eq!(yard.turn().await, outcome, "{hosting:?}");
            let busy = occupy(&mut yard, &two, hosting, THERE).await;
            assert!(none.call_into(hosting, THERE, MOVED, 8).await);
            drop(last);
            busy
        };
        let (drained, busy) = join(one.running.drain(DrainConfig::default()), load).await;
        assert_eq!(drained, Drained::default(), "{hosting:?}");
        drop(busy);
        assert_eq!(yard.turn().await, (TWO, THERE, Ran::Stow(8)));
        let outcome = (LATER, MOVED, Ran::Stowed(Ok(8)));
        assert_eq!(yard.turn().await, outcome, "{hosting:?}");
        assert!(yard.stays_quiet().await, "{hosting:?}");
    }
}

/// A silo whose drain was cut short by its window takes no one-way messages
/// of peers either, nor does it after draining again, which ends clean once
/// its grains did what they had.
pub async fn silos_take_no_one_way_messages_after_a_drain_cut_short<H: Harness>(
    binding: H::Binding,
) {
    const AT_ONCE: DrainConfig = DrainConfig {
        window: Some(Duration::ZERO),
    };
    for hosting in KEPT {
        let (mut yard, [one, none]) = departing::<H>(binding.clone()).await;
        learn(&mut yard, &none, hosting, HERE).await;
        let release = occupy(&mut yard, &one, hosting, MOVED).await;
        let drained = one.running.drain(AT_ONCE).await;
        assert!(drained.cut_short, "{hosting:?}: {drained:?}");
        assert_eq!(
            drained.unfinished,
            release.len(),
            "{hosting:?}: {drained:?}"
        );
        assert_eq!(none.post(hosting, HERE, 1).await, Ok(()));
        let _later = succeed(&mut yard).await;
        assert_eq!(yard.turn().await, (LATER, HERE, Ran::Stow(1)));
        drop(release);
        let drained = one.running.drain(DrainConfig::default()).await;
        assert_eq!(drained, Drained::default(), "{hosting:?}");
        assert!(yard.stays_quiet().await, "{hosting:?}");
    }
}

/// Nor does it after a drain whose future was dropped once the silo had begun
/// to decline them, and the next drain ends clean.
pub async fn silos_take_no_one_way_messages_after_a_dropped_drain<H: Harness>(binding: H::Binding) {
    for hosting in KEPT {
        let (mut yard, [one, none]) = departing::<H>(binding.clone()).await;
        let two = yard.start(TWO, &[THERE], None).await;
        yard.finds(&two, THERE, Located::At(TWO)).await;
        for site in [&none, &two] {
            learn(&mut yard, site, hosting, HERE).await;
        }
        let release = occupy(&mut yard, &one, hosting, MOVED).await;
        let _later = succeed(&mut yard).await;
        let declined = Box::pin(async {
            for item in 1.. {
                assert_eq!(none.post(hosting, HERE, item).await, Ok(()));
                let (at, key, turn) = yard.turn().await;
                assert_eq!((key, turn), (HERE, Ran::Stow(item)), "{hosting:?}");
                if at == LATER {
                    break;
                }
            }
        });
        let drain = Box::pin(one.running.drain(DrainConfig::default()));
        let ended = matches!(select(drain, declined).await, Either::Left(_));
        assert!(!ended, "{hosting:?}: the drain did not wait for a turn");
        assert_eq!(two.post(hosting, HERE, 0).await, Ok(()));
        assert_eq!(yard.turn().await, (LATER, HERE, Ran::Stow(0)));
        drop(release);
        let drained = one.running.drain(DrainConfig::default()).await;
        assert_eq!(drained, Drained::default(), "{hosting:?}");
        assert!(yard.stays_quiet().await, "{hosting:?}");
    }
}

/// A one-way message for a grain that lives on a third silo is sent on by a
/// silo that drained, as before.
pub async fn silos_that_drained_send_on_what_lives_elsewhere<H: Harness>(binding: H::Binding) {
    let (mut yard, [one, none]) = departing::<H>(binding).await;
    let number = ClaimNumber(1);
    let interface = Fingerprint::interface::<ShelfApi>();
    let claim = Claim::new(interface, counter_key(THERE), number);
    assert_eq!(claims(&none, ONE, claim).await, Ok(()));
    assert_eq!(none.post(Hosting::Pinned, THERE, 1).await, Ok(()));
    yard.loss().await;
    let release = Release {
        interface,
        key: counter_key(THERE),
        number,
    };
    claims(&none, ONE, release).await;
    let drained = one.running.drain(DrainConfig::default()).await;
    assert_eq!(drained, Drained::default());
    let _two = yard.start(TWO, &[THERE], None).await;
    yard.finds(&none, THERE, Located::At(TWO)).await;
    yard.forget_questions();
    assert_eq!(none.post(Hosting::Pinned, THERE, 2).await, Ok(()));
    assert_eq!(yard.turn().await, (TWO, THERE, Ran::Stow(2)));
    let asked = yard.questions();
    let sent_on = (ONE, interface, counter_key(THERE));
    assert!(asked.contains(&sent_on), "{asked:?}");
    assert!(yard.stays_quiet().await);
}

/// A message that a silo sent on, and that comes back as the silo it went to
/// drained, is sent there again until its deadline, although silos may send it
/// on only once: that counts the silos it passed, and not how often one tried.
pub async fn messages_sent_on_are_tried_until_their_deadline<H: Harness>(binding: H::Binding) {
    let mut yard = Yard::new::<H>(binding.clone());
    yard.forwards = 1;
    let one = yard.start(ONE, &[ASTRAY], None).await;
    let _two = yard.start(TWO, &[], Some(ONE)).await;
    let none = yard.start(NONE, &[], Some(TWO)).await;
    assert_eq!(none.post(Hosting::Pinned, ASTRAY, 1).await, Ok(()));
    assert_eq!(yard.turn().await, (ONE, ASTRAY, Ran::Stow(1)));
    let drained = one.running.drain(DrainConfig::default()).await;
    assert_eq!(drained, Drained::default());
    let sent_at = binding.now();
    let to = GrainId::<ShelfApi>::new(ASTRAY);
    assert!(none.client.post_local(&to, Hurry(2)).await.is_ok());
    assert_eq!(yard.loss().await, Loss::Fenced);
    let waited = binding.now().saturating_sub(sent_at);
    assert!(waited >= HURRY, "given up after {waited:?}");
    assert!(yard.stays_quiet().await);
}

/// What a silo sends to a grain of another silo, one way.
#[derive(Debug, Clone, Copy)]
enum OneWay {
    Message,
    CallInto,
    Outcome,
}

/// A drain waits for a one-way message of its silo, or for the outcome of a
/// call, that a silo which drained declines time and again, until the next host
/// of its grain took it.
pub async fn drains_wait_for_what_no_silo_hosts_yet<H: Harness>(binding: H::Binding) {
    for hosting in BOTH {
        for sent in [OneWay::Message, OneWay::CallInto, OneWay::Outcome] {
            let (mut yard, [one, _none]) = departing::<H>(binding.clone()).await;
            let two = yard.start(TWO, &[THERE], None).await;
            yard.finds(&two, THERE, Located::At(TWO)).await;
            learn(&mut yard, &two, hosting, HERE).await;
            let drained = one.running.drain(DrainConfig::default()).await;
            assert_eq!(drained, Drained::default(), "{hosting:?} {sent:?}");
            yard.forget_questions();
            let (accepted, runs) = match sent {
                OneWay::Message => (two.post(hosting, HERE, 1).await == Ok(()), Ran::Stow(1)),
                OneWay::CallInto => (two.call_into(hosting, HERE, THERE, 1).await, Ran::Stow(1)),
                OneWay::Outcome => {
                    let called = two.call_into(hosting, THERE, HERE, 1).await;
                    assert_eq!(yard.turn().await, (TWO, THERE, Ran::Stow(1)));
                    (called, Ran::Stowed(Ok(1)))
                }
            };
            assert!(
                accepted,
                "{hosting:?} {sent:?}: the message was handed back"
            );
            yard.questioned([TWO; 2], HERE, 3).await;
            let draining = Box::pin(two.running.drain(DrainConfig::default()));
            let while_nobody_hosts = Box::pin(binding.sleep(RETRY * 5));
            let raced = select(draining, while_nobody_hosts).await;
            assert!(
                matches!(raced, Either::Right(_)),
                "{hosting:?} {sent:?}: the drain did not wait"
            );
            let Either::Right(((), draining)) = raced else {
                unreachable!("asserted above");
            };
            let _later = succeed(&mut yard).await;
            assert_eq!(draining.await, Drained::default(), "{hosting:?} {sent:?}");
            assert_eq!(yard.turn().await, (LATER, HERE, runs), "{hosting:?}");
        }
    }
}

//! Scenarios for what peers send to the pinned, pooled and stateless grains
//! of a silo that drains, and then goes on running.

use super::*;

/// Two keys [`ONE`] pins and pools, in the scenarios here.
const LEFT_BEHIND: &[u32] = &[HERE, MOVED];

/// [`ONE`], hosting every grain of [`LEFT_BEHIND`], and [`NONE`], which only
/// reaches grains elsewhere.
async fn departing<H: Harness>(binding: H::Binding) -> (Yard<H::Binding>, [Site<H::Binding>; 2]) {
    let mut yard = Yard::new::<H>(binding);
    yard.kiosks = Kiosks::Here;
    let one = yard.start(ONE, LEFT_BEHIND, None).await;
    yard.kiosks = Kiosks::Elsewhere;
    let none = yard.start(NONE, &[], None).await;
    named(&yard, &none, Some(ONE)).await;
    (yard, [one, none])
}

/// Wait until the directory names `peer` for every grain of [`LEFT_BEHIND`],
/// or no silo.
async fn named<B: Binding + SpawnLocal + Clone>(
    yard: &Yard<B>,
    site: &Site<B>,
    peer: Option<KitPeer>,
) {
    for key in LEFT_BEHIND {
        yard.finds(site, *key, peer).await;
    }
    let interface = Fingerprint::interface::<KioskApi>();
    while claims(site, ONE, Locate::new(interface, 1, counter_key(HERE))).await != peer {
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
        named(&yard, &none, Some(LATER)).await;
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
    assert!(yard.is_quiet());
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
        named(&yard, &none, None).await;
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
    assert!(yard.is_quiet());
}

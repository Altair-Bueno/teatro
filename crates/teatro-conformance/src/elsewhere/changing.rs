//! Scenarios for a rolling update that makes a stateless grain virtual: silos
//! of both kinds advertise it at once, and two of them drain.
//!
//! One silo still hosts it stateless and sends one-way messages on to a second,
//! which hosts it as a virtual one. Both drain, and the directory does not hear
//! of the drain of the first. A third silo is the one that takes the messages.

use super::*;

/// So many that some are drawn to each of two silos, but for a negligible
/// chance.
const MESSAGES: u32 = 32;

/// The grains of [`KioskApi`], as silos that host them as virtual ones know
/// them.
#[teatro::interface(name = "kit.elsewhere.kiosk", version = 1, key = u32, placement = Anywhere)]
pub trait StallApi {
    #[accepts]
    fn stow(_: Stow);
    #[accepts]
    #[outcome(Stow)]
    fn stowed(_: Stowed);
    #[accepts]
    fn occupy(_: Occupy);
    #[accepts]
    fn hurry(_: Hurry);
}

/// A virtual grain that tells the test of its turns.
#[derive(Debug, Default, Clone, teatro::LocalDispatch)]
pub struct Stall;

impl Grain for Stall {
    type Interface = StallApi;
    type Error = NoReply;
}

impl Virtual for Stall {}

impl<B: Binding> LocalHandle<Stow, Cx<Depot<B>, StallApi>> for Stall {
    fn handle(
        &mut self,
        Stow(item): Stow,
        cx: &mut Cx<Depot<B>, StallApi>,
    ) -> impl Future<Output = Result<u32, NoReply>> {
        cx.silo().ran(*cx.id().key(), Ran::Stow(item));
        ready(Ok(item))
    }
}

impl<B: Binding> LocalHandle<Stowed, Cx<Depot<B>, StallApi>> for Stall {
    fn handle(
        &mut self,
        Stowed(stowed): Stowed,
        cx: &mut Cx<Depot<B>, StallApi>,
    ) -> impl Future<Output = Result<(), NoReply>> {
        cx.silo().ran(*cx.id().key(), Ran::Stowed(stowed));
        ready(Ok(()))
    }
}

impl<B: Binding> LocalHandle<Hurry, Cx<Depot<B>, StallApi>> for Stall {
    fn handle(
        &mut self,
        Hurry(item): Hurry,
        cx: &mut Cx<Depot<B>, StallApi>,
    ) -> impl Future<Output = Result<(), NoReply>> {
        cx.silo().ran(*cx.id().key(), Ran::Stow(item));
        ready(Ok(()))
    }
}

impl<B: Binding> LocalHandle<Occupy, Cx<Depot<B>, StallApi>> for Stall {
    async fn handle(
        &mut self,
        Occupy: Occupy,
        cx: &mut Cx<Depot<B>, StallApi>,
    ) -> Result<(), NoReply> {
        cx.silo().occupied().await;
        Ok(())
    }
}

/// Wait until the directory answers as `expected` for a grain that no silo
/// holds.
async fn answers<B: Binding + SpawnLocal + Clone>(
    yard: &Yard<B>,
    site: &Site<B>,
    expected: impl Fn(&Located<KitPeer>) -> bool,
) {
    let interface = Fingerprint::interface::<KioskApi>();
    let asking = async {
        loop {
            let locate = Locate::new(interface, 1, counter_key(NOBODYS));
            if expected(&claims(site, ONE, locate).await) {
                break;
            }
            yard.binding.sleep(Duration::from_millis(1)).await;
        }
    };
    let answered = ended_within(&yard.binding, PATIENCE, asking).await;
    assert!(answered.is_some(), "the directory never answered so");
}

/// Send [`MESSAGES`] to the grain [`ASTRAY`] through [`ONE`], which sends them
/// on to [`LATER`], while both drain and [`TWO`] hosts it as `hosted` says.
/// [`LATER`] drains until its grain `occupied` is let go: once the messages
/// wait for it when it is theirs, and after they ran otherwise. Returns where
/// each ran.
async fn sent_on<H: Harness>(binding: H::Binding, hosted: Kiosks, occupied: u32) -> Vec<KitPeer> {
    let mut yard = Yard::new::<H>(binding);
    yard.kiosks = Kiosks::Virtual;
    let later = yard.start(LATER, &[], None).await;
    let to = GrainId::<StallApi>::new(occupied);
    assert!(later.client.post_local(&to, Occupy).await.is_ok());
    let mut release = Some(heard(&yard.binding, &mut yard.busy.1).await);
    let leaving = later.running.drain(DrainConfig::default());
    let scenario = async {
        answers(&yard, &later, |at| *at == Located::Draining).await;
        // The kit's directory draws the first silo that advertised.
        yard.kiosks = Kiosks::Here;
        let one = yard.start(ONE, &[], Some(LATER)).await;
        answers(&yard, &later, |at| says(at, &Located::At(ONE))).await;
        yard.kiosks = hosted;
        let _two = yard.start(TWO, &[], None).await;
        let both = |at: &Located<KitPeer>| match at {
            Located::Among(silos) => silos.len() == 2,
            Located::At(_) => true,
            Located::Draining | Located::Nowhere => false,
        };
        answers(&yard, &later, both).await;
        yard.kiosks = Kiosks::Elsewhere;
        // Or it would send to `LATER` itself once it hears where that is.
        yard.located_for = Some(Duration::ZERO);
        let none = yard.start(NONE, &[], Some(ONE)).await;
        // Its grains hear of the drain at once, and the directory only as
        // the future runs.
        let draining = one.running.drain(DrainConfig::default());
        for item in 0..MESSAGES {
            assert_eq!(none.post(Hosting::Hired, ASTRAY, item).await, Ok(()));
        }
        if occupied == ASTRAY {
            assert!(yard.stays_quiet().await, "a message did not wait");
            drop(release.take());
        }
        let (mut ran, mut silos) = (Vec::new(), Vec::new());
        for _ in 0..MESSAGES {
            let (at, key, turn) = yard.turn().await;
            assert_eq!(key, ASTRAY, "{turn:?}");
            let Ran::Stow(item) = turn else {
                unreachable!("nothing else was sent");
            };
            ran.push(item);
            silos.push(at);
        }
        ran.sort_unstable();
        assert!(ran.into_iter().eq(0..MESSAGES), "a message ran twice");
        drop(release);
        assert_eq!(draining.await, Drained::default());
        silos
    };
    let (drained, silos) = join(leaving, scenario).await;
    assert_eq!(drained, Drained::default());
    assert!(yard.stays_quiet().await);
    silos
}

/// One-way messages that a silo which drains sent on do not go back to it
/// while the directory has yet to hear of its drain: the silo they went to,
/// which drains too, hands them to the other one that hosts their grain.
///
/// Fails when that silo draws among all that the directory names.
pub async fn one_way_messages_sent_on_do_not_go_back_to_a_silo_that_drains<H: Harness>(
    binding: H::Binding,
) {
    let silos = sent_on::<H>(binding, Kiosks::Here, HERE).await;
    assert!(silos.iter().all(|at| *at == TWO), "{silos:?}");
}

/// They go to the silo that hosts their grain as a virtual one, and not back
/// to the one that still advertises it as stateless.
///
/// Fails when the directory draws among silos that disagree on whether each
/// serves the grain by itself.
pub async fn one_way_messages_sent_on_go_where_their_grain_is_virtual<H: Harness>(
    binding: H::Binding,
) {
    let silos = sent_on::<H>(binding, Kiosks::Virtual, HERE).await;
    assert!(silos.iter().all(|at| *at == TWO), "{silos:?}");
}

/// Those that waited for an activation which retires as its silo drains are
/// handed on to the silo that hosts their grain next, each once.
pub async fn one_way_messages_sent_on_to_a_retiring_grain_run_once<H: Harness>(
    binding: H::Binding,
) {
    let silos = sent_on::<H>(binding, Kiosks::Virtual, ASTRAY).await;
    assert!(silos.iter().all(|at| *at == TWO), "{silos:?}");
}

/// They may be handed back to the silo that sent them on, as nobody knows any
/// more that they came from there. It drains, but runs them itself, each once.
pub async fn one_way_messages_handed_back_to_a_silo_that_drains_run_once<H: Harness>(
    binding: H::Binding,
) {
    let silos = sent_on::<H>(binding, Kiosks::Here, ASTRAY).await;
    assert!(silos.contains(&ONE), "none was handed back: {silos:?}");
    assert!(silos.contains(&TWO), "none was handed on: {silos:?}");
}

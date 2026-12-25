//! Scenarios for two silos that drain at once while the directory heard of
//! neither, and names one of them at each question for a virtual grain that
//! nobody holds: what they pass to and fro waits until it names another.
//!
//! The first silo runs the grain as the drains begin, and takes in what comes
//! for it while its last turn goes on. The second drains as well, and a third
//! may take the grain over. The test answers where the grain lives.

use core::pin::pin;

use futures_util::future::Either;
use futures_util::future::select;
use teatro::system::Kind;
use teatro_silo::Declined;

use super::*;

/// What is sent to the grain.
const ITEM: u32 = 7;

/// How long the silos of these scenarios wait for a message without a
/// deadline.
const SHORT: Duration = Duration::from_secs(1);

/// How often the silos ask for a message between two rests: the one that keeps
/// it, and the one that sends it back.
const QUESTIONS: usize = 2;

/// A message for the grain that retires.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Sent {
    /// One way, from [`ONE`] itself.
    Post,
    /// The same, with a deadline of its own.
    Hurry,
    /// A call of [`ONE`] itself.
    Call,
    /// A call of [`NONE`].
    PeerCall,
    /// The outcome of a call of [`ONE`].
    Outcome,
}

impl Sent {
    /// What the grain that takes it tells.
    const fn ran(self) -> Ran {
        match self {
            Self::Post | Self::Hurry | Self::Call | Self::PeerCall => Ran::Stow(ITEM),
            Self::Outcome => Ran::Stowed(Ok(ITEM)),
        }
    }

    /// What its caller hears of a turn, or that there was none.
    const fn told(self, served: bool) -> Option<Result<u32, CallError>> {
        match self {
            Self::Post | Self::Hurry | Self::Outcome => None,
            Self::Call | Self::PeerCall if served => Some(Ok(ITEM)),
            Self::Call | Self::PeerCall => Some(Err(CallError::Refused(Refusal::Other))),
        }
    }

    /// Which silos the directory names, one at each question, until the
    /// message comes back to a silo that may not send it on.
    const fn passed_back(self) -> &'static [KitPeer] {
        match self {
            // The first silo it is sent to asks twice, as it came from there.
            Self::Post | Self::Hurry => &[TWO, ONE, ONE, TWO],
            // Until it was sent on too often.
            Self::Call => &[TWO, ONE, ONE, TWO, ONE],
            // These count as sent on once they leave the first silo.
            Self::PeerCall | Self::Outcome => &[TWO, ONE, TWO],
        }
    }

    /// How long it waits at most for a silo to take it.
    const fn patience(self) -> Duration {
        match self {
            Self::Hurry => HURRY,
            Self::Post | Self::Call | Self::PeerCall | Self::Outcome => SHORT,
        }
    }
}

/// What the test hears first of a message.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum End {
    Ran(Turn),
    Lost(Loss),
}

/// What became of a message, and of the two drains.
struct Passed<B: Binding> {
    yard: Yard<B>,
    _later: Option<Site<B>>,
    /// What each drain returned, and how long it took.
    drained: Vec<(Drained, Duration)>,
    told: Option<Result<u32, CallError>>,
    end: End,
    /// How long after the drains began that was.
    after: Duration,
    /// Which silos asked where the grain lives, in turn.
    asked: Vec<KitPeer>,
}

/// The silos of a scenario, with the grain busy on [`ONE`].
struct Parting<B: Binding> {
    yard: Yard<B>,
    one: Site<B>,
    two: Site<B>,
    none: Site<B>,
    _later: Option<Site<B>>,
    seeking: Receiver<B, Seeking<B>>,
    release: Relief<B>,
}

impl<B: Binding + SpawnLocal + Clone> Parting<B> {
    /// Start them, [`LATER`] too if it `follows`.
    async fn new<H: Harness<Binding = B>>(binding: B, follows: bool) -> Self {
        let mut yard = Yard::new::<H>(binding);
        yard.patience = SHORT;
        yard.kiosks = Kiosks::Virtual;
        let (seeks, seeking) = B::Channels::channel(Capacity::Unbounded);
        yard.seeks = Some(seeks);
        let one = yard.start(ONE, &[HERE], None).await;
        let two = yard.start(TWO, &[], None).await;
        let later = if follows {
            Some(yard.start(LATER, &[], None).await)
        } else {
            None
        };
        yard.seeks = None;
        yard.kiosks = Kiosks::Elsewhere;
        let none = yard.start(NONE, &[], Some(ONE)).await;
        let grain = GrainId::<StallApi>::new(ASTRAY);
        assert!(one.client.post_local(&grain, Occupy).await.is_ok());
        let release = heard(&yard.binding, &mut yard.busy.1).await;
        Self {
            yard,
            one,
            two,
            none,
            _later: later,
            seeking,
            release,
        }
    }

    /// Have [`ONE`] and [`TWO`] drain as `config` says, then send `sent` and
    /// let the grain go. The directory answers each question as `locate` says,
    /// given the silo that asks. Ends once the caller of `sent` heard of it,
    /// and the test of its turn or its loss, and once both drains returned.
    async fn passes(
        self,
        sent: Sent,
        mut locate: impl FnMut(KitPeer) -> Located<KitPeer>,
        config: DrainConfig,
    ) -> Passed<B> {
        let Self {
            mut yard,
            one,
            two,
            none,
            _later: later,
            mut seeking,
            release,
        } = self;
        let binding = yard.binding.clone();
        let began = binding.now();
        // Their grains hear of the drains at once, before the message comes.
        let drains = [&one, &two].map(|site| {
            let (draining, binding) = (site.running.drain(config), &binding);
            async move { (draining.await, binding.now().saturating_sub(began)) }
        });
        let sending = async {
            let grain = GrainId::<StallApi>::new(ASTRAY);
            let mut client = one.client;
            let call = match sent {
                Sent::Post => {
                    assert!(client.post_local(&grain, Stow(ITEM)).await.is_ok());
                    None
                }
                Sent::Hurry => {
                    assert!(client.post_local(&grain, Hurry(ITEM)).await.is_ok());
                    None
                }
                Sent::Call => client.request_local(&grain, Stow(ITEM)).await.ok(),
                Sent::PeerCall => {
                    let grain = GrainId::<KioskApi>::new(ASTRAY);
                    none.client.request_local(&grain, Stow(ITEM)).await.ok()
                }
                Sent::Outcome => {
                    let shop = GrainId::<ShelfApi>::new(HERE);
                    let called = LocalCallInto::<ShelfApi, Stow, StallApi, Stowed>::call_into(
                        &mut client,
                        &shop,
                        Stow(ITEM),
                        &grain,
                        0,
                    );
                    assert!(called.await.is_ok());
                    None
                }
            };
            drop(release);
            match call {
                Some(call) => Some(call.reply().await),
                None => None,
            }
        };
        let ending = async {
            let end = loop {
                let turn = pin!(B::Channels::recv(&mut yard.turns));
                let loss = pin!(B::Channels::recv(&mut yard.losses));
                match select(turn, loss).await {
                    // The call whose outcome is sent.
                    Either::Left((Some((ONE, HERE, _)), _)) => {}
                    Either::Left((Some(turn), _)) => break End::Ran(turn),
                    Either::Right((Some(loss), _)) => break End::Lost(loss),
                    Either::Left((None, _)) | Either::Right((None, _)) => {
                        unreachable!("the yard holds a sender of each")
                    }
                }
            };
            (end, binding.now().saturating_sub(began))
        };
        let mut asked = Vec::new();
        let answering = async {
            while let Some((by, answer)) = B::Channels::recv(&mut seeking).await {
                asked.push(by);
                // On a paused clock, silos that ask without a rest would
                // never let the scenario end.
                assert!(asked.len() < 10_000, "the silos ask without a rest");
                let _asker_gone = B::Channels::try_send(&answer, locate(by));
            }
        };
        let work = join(join_all(drains), join(sending, ending));
        let ended = match select(
            pin!(ended_within(&binding, PATIENCE, work)),
            pin!(answering),
        )
        .await
        {
            Either::Left((ended, _)) => ended,
            Either::Right(_) => None,
        };
        assert!(ended.is_some(), "{sent:?}: the scenario waited in vain");
        let Some((drained, (told, (end, after)))) = ended else {
            unreachable!("asserted above");
        };
        Passed {
            yard,
            _later: later,
            drained,
            told,
            end,
            after,
            asked,
        }
    }
}

/// Name the silos of `answers`, one at each question, and answer `last` from
/// then on.
fn in_turn(answers: &[KitPeer], last: Located<KitPeer>) -> impl FnMut(KitPeer) -> Located<KitPeer> {
    let mut answers = answers.iter().copied();
    move |_| answers.next().map_or_else(|| last.clone(), Located::At)
}

/// Have the directory name the silos of `answers` and then [`LATER`], which
/// takes the message `sent` over: it runs there once, and nothing is lost.
async fn taken_over<H: Harness>(binding: H::Binding, sent: Sent, answers: &[KitPeer]) {
    let parting = Parting::new::<H>(binding, true).await;
    let locate = in_turn(answers, Located::At(LATER));
    let mut passed = parting.passes(sent, locate, DrainConfig::default()).await;
    let case = (sent, answers);
    let ran = End::Ran((LATER, ASTRAY, sent.ran()));
    assert_eq!(passed.end, ran, "{case:?}: {:?}", passed.asked);
    assert_eq!(passed.told, sent.told(true), "{case:?}");
    for (drained, _) in &passed.drained {
        assert_eq!(*drained, Drained::default(), "{case:?}");
    }
    assert!(passed.asked.len() > answers.len(), "{case:?}");
    assert!(passed.yard.stays_quiet().await, "{case:?}: it ran twice");
}

/// A one-way message that comes back to a silo which drains, and would go
/// where it came from, runs once on the silo that the directory names next.
///
/// Fails when the silo it came back to gives it up.
pub async fn one_way_messages_passed_back_by_draining_silos_run_once<H: Harness>(
    binding: H::Binding,
) {
    taken_over::<H>(binding, Sent::Post, Sent::Post.passed_back()).await;
}

/// So does any message, whichever of the two silos the directory names at each
/// question, and however often.
///
/// Fails when one of them gives up what it may not send on.
pub async fn messages_between_draining_silos_run_once_whatever_the_directory_names<H: Harness>(
    binding: H::Binding,
) {
    for sent in [Sent::Post, Sent::Call, Sent::PeerCall, Sent::Outcome] {
        for length in [4, 5] {
            for order in 0..1_u32 << length {
                let answers: Vec<_> = (0..length)
                    .map(|at| if order >> at & 1 == 0 { ONE } else { TWO })
                    .collect();
                taken_over::<H>(binding.clone(), sent, &answers).await;
            }
        }
    }
}

/// While no other silo hosts the grain, such a message is given up once its
/// time ran out, for the drain, and told of once, unless it is the outcome of
/// a call.
pub async fn messages_between_the_last_silos_are_given_up_for_the_drain<H: Harness>(
    binding: H::Binding,
) {
    for sent in [Sent::Post, Sent::Hurry, Sent::Call, Sent::PeerCall] {
        let parting = Parting::new::<H>(binding.clone(), false).await;
        let config = DrainConfig::default();
        let locate = in_turn(sent.passed_back(), Located::Nowhere);
        let mut passed = parting.passes(sent, locate, config).await;
        assert_eq!(passed.end, End::Lost(Loss::Drained), "{sent:?}");
        assert_eq!(passed.told, sent.told(false), "{sent:?}");
        let most = sent.patience() + RETRY;
        assert!(passed.after <= most, "{sent:?}: {:?}", passed.after);
        assert!(passed.yard.stays_quiet().await, "{sent:?}: told twice");
    }
}

/// The outcome of a call runs once on one of the two then, which claims the
/// grain for it although it drains, and both drains end clean.
pub async fn outcomes_between_the_last_silos_run_on_one_of_them<H: Harness>(binding: H::Binding) {
    let sent = Sent::Outcome;
    let parting = Parting::new::<H>(binding, false).await;
    let locate = in_turn(sent.passed_back(), Located::Nowhere);
    let mut passed = parting.passes(sent, locate, DrainConfig::default()).await;
    let ran = matches!(passed.end, End::Ran((ONE | TWO, ASTRAY, ran)) if ran == sent.ran());
    assert!(ran, "{:?}", passed.end);
    for (drained, _) in &passed.drained {
        assert_eq!(*drained, Drained::default());
    }
    assert!(passed.yard.stays_quiet().await, "it ran twice");
}

/// The drains of these silos wait for such a message no longer than their
/// window, and one of them says that it was cut short.
///
/// What a drain misses of a call that a link carries is for
/// `drains_wait_for_calls_sent_on_until_a_silo_took_them` to find.
pub async fn drains_passing_a_message_back_end_with_their_window<H: Harness>(binding: H::Binding) {
    const WINDOW: Duration = Duration::from_millis(100);
    for sent in [Sent::Post, Sent::Call, Sent::PeerCall] {
        let parting = Parting::new::<H>(binding.clone(), false).await;
        let config = DrainConfig::builder().window(Some(WINDOW)).build();
        let locate = in_turn(sent.passed_back(), Located::Nowhere);
        let passed = parting.passes(sent, locate, config).await;
        assert_eq!(passed.end, End::Lost(Loss::Drained), "{sent:?}");
        assert_eq!(passed.told, sent.told(false), "{sent:?}");
        for (_, took) in &passed.drained {
            assert!(*took <= WINDOW + RETRY, "{sent:?}: {took:?}");
        }
        let mut drained = passed.drained.iter();
        assert!(drained.any(|(drained, _)| drained.cut_short), "{sent:?}");
    }
}

/// Whether `drain` goes on for as long as a silo rests between a few attempts.
async fn goes_on<B: Binding>(binding: &B, drain: impl Future<Output = Drained> + Unpin) -> bool {
    let rested = pin!(binding.sleep(RETRY * 5));
    matches!(select(drain, rested).await, Either::Right(_))
}

/// A silo that drains waits for a call that it sent on for another one, on its
/// link as the drain first looked, until a silo took it: the first declines it,
/// as it drains too.
///
/// Fails when the drain does not count what the link carries, or misses what
/// comes back.
pub async fn drains_wait_for_calls_sent_on_until_a_silo_took_them<H: Harness>(binding: H::Binding) {
    let mut yard = Yard::new::<H>(binding.clone());
    let _later = yard.start(LATER, &[ASTRAY], None).await;
    let real = yard.wires.iter().find(|(at, _)| *at == LATER);
    let Some(real) = real.map(|(_, wire)| wire.clone()) else {
        unreachable!("every silo of a yard has a wire");
    };
    let (wire, mut declined) = <H::Binding as Binding>::Channels::channel(Capacity::Unbounded);
    yard.taps.push((TWO, wire));
    let (wire, mut taken) = <H::Binding as Binding>::Channels::channel(Capacity::Unbounded);
    yard.taps.push((LATER, wire));
    let (seeks, mut seeking) = <H::Binding as Binding>::Channels::channel(Capacity::Unbounded);
    yard.seeks = Some(seeks);
    let one = yard.start(ONE, &[HERE], None).await;
    yard.seeks = None;
    let none = yard.start(NONE, &[], Some(ONE)).await;
    let calling = async {
        let told = none.call(Hosting::Pinned, ASTRAY, ITEM).await;
        assert_eq!(told, Learnt::Told(Ok(ITEM)));
    };
    let draining = async {
        let (sent, receipt) = heard(&binding, &mut declined).await;
        assert_eq!(sent.frame.peer, Some(NONE));
        let mut drain = pin!(one.running.drain(DrainConfig::default()));
        assert!(
            goes_on(&binding, drain.as_mut()).await,
            "the drain missed a call on its link"
        );
        let fenced = Err(Declined::Fenced(Duration::ZERO));
        assert!(<H::Binding as Binding>::Channels::try_send(&receipt, fenced).is_ok());
        let again = pin!(heard(&binding, &mut taken));
        let Either::Right((again, _)) = select(drain.as_mut(), again).await else {
            unreachable!("a drain that waits for the call it sends again");
        };
        assert!(
            goes_on(&binding, drain.as_mut()).await,
            "the drain missed a call that came back to it"
        );
        assert!(<H::Binding as Binding>::Channels::try_send(&real, again).is_ok());
        assert_eq!(drain.await, Drained::default());
    };
    let mut answers = in_turn(&[TWO], Located::At(LATER));
    let answering = async {
        while let Some((by, answer)) = <H::Binding as Binding>::Channels::recv(&mut seeking).await {
            let _asker_gone = <H::Binding as Binding>::Channels::try_send(&answer, answers(by));
        }
    };
    let both = async {
        matches!(
            select(pin!(join(calling, draining)), pin!(answering)).await,
            Either::Left(_)
        )
    };
    let ended = ended_within(&binding, PATIENCE, both).await;
    assert_eq!(ended, Some(true), "the scenario waited in vain");
    assert_eq!(yard.turn().await, (LATER, ASTRAY, Ran::Stow(ITEM)));
    assert!(yard.stays_quiet().await, "it ran twice");
}

/// A call that a draining silo sent on is declined for good. What its drain
/// returns once the silo's link takes the notice for the caller, or refuses it
/// unless it `takes` it, and how many such notices left. The drain goes on
/// until then.
async fn declined_for_good<H: Harness>(binding: H::Binding, takes: bool) -> (Drained, usize) {
    let mut yard = Yard::new::<H>(binding.clone());
    let (wire, mut carried) = <H::Binding as Binding>::Channels::channel(Capacity::Unbounded);
    yard.taps.push((TWO, wire));
    let (wire, mut told) = <H::Binding as Binding>::Channels::channel(Capacity::Unbounded);
    yard.taps.push((NONE, wire));
    let (hold, mut holding) = <H::Binding as Binding>::Channels::channel(Capacity::Unbounded);
    yard.hold = Some(hold);
    let one = yard.start(ONE, &[HERE], Some(TWO)).await;
    let none = yard.start(NONE, &[], Some(ONE)).await;
    let draining = async {
        // The link takes what it is given until the call is on its way: such as
        // word to the caller's silo of where the grain lives.
        let sending = async {
            let (sent, receipt) = heard(&binding, &mut carried).await;
            assert_eq!(sent.frame.peer, Some(NONE));
            let mut drain = Box::pin(one.running.drain(DrainConfig::default()));
            assert!(
                goes_on(&binding, drain.as_mut()).await,
                "the drain missed a call on its link"
            );
            (drain, receipt)
        };
        let taking = async {
            while let Some(decide) = <H::Binding as Binding>::Channels::recv(&mut holding).await {
                let _link_gone = <H::Binding as Binding>::Channels::try_send(&decide, true);
            }
        };
        let Either::Left(((mut drain, receipt), _)) = select(pin!(sending), pin!(taking)).await
        else {
            unreachable!("the link of the silo is there");
        };
        let busy = Err(Declined::Busy);
        assert!(<H::Binding as Binding>::Channels::try_send(&receipt, busy).is_ok());
        let notice = pin!(heard(&binding, &mut holding));
        let Either::Right((decide, _)) = select(drain.as_mut(), notice).await else {
            unreachable!("a drain that waits for the notice");
        };
        assert!(
            goes_on(&binding, drain.as_mut()).await,
            "the drain missed the notice for the caller"
        );
        assert!(<H::Binding as Binding>::Channels::try_send(&decide, takes).is_ok());
        drain.await
    };
    let calling = none.call(Hosting::Pinned, ASTRAY, ITEM);
    let drained = async {
        match select(pin!(draining), pin!(calling)).await {
            Either::Left((drained, _)) => Some(drained),
            Either::Right(_) => None,
        }
    };
    let drained = ended_within(&binding, PATIENCE, drained).await.flatten();
    assert!(drained.is_some(), "the scenario waited in vain");
    let sent = core::iter::from_fn(|| <H::Binding as Binding>::Channels::try_recv(&mut told));
    let notices = sent.filter(|(sent, _)| matches!(sent.frame.header.kind, Kind::NoReply(..)));
    (drained.unwrap_or_default(), notices.count())
}

/// A silo that drains waits until its link took the notice for the caller of a
/// call that it sent on, and that was declined for good.
///
/// Fails when the drain does not count that notice.
pub async fn drains_wait_for_the_notice_that_a_call_sent_on_failed<H: Harness>(
    binding: H::Binding,
) {
    let told = declined_for_good::<H>(binding, true).await;
    assert_eq!(told, (Drained::default(), 1));
}

/// Such a drain is cut short when the link refuses the notice.
///
/// Fails when the drain listens for lost replies only until the first of its
/// waits for them ended.
pub async fn drains_are_cut_short_when_the_notice_of_a_failed_call_is_lost<H: Harness>(
    binding: H::Binding,
) {
    let cut_short = Drained {
        cut_short: true,
        ..Drained::default()
    };
    let told = declined_for_good::<H>(binding, false).await;
    assert_eq!(told, (cut_short, 0));
}

/// While the directory names to each of the two silos the other, they rest
/// between their questions.
///
/// Fails when they pass a message to and fro without a pause.
pub async fn draining_silos_rest_before_a_message_is_passed_again<H: Harness>(binding: H::Binding) {
    for sent in [Sent::Post, Sent::Call, Sent::PeerCall] {
        let parting = Parting::new::<H>(binding.clone(), false).await;
        let config = DrainConfig::default();
        let locate = |by| Located::At(if by == ONE { TWO } else { ONE });
        let passed = parting.passes(sent, locate, config).await;
        assert_eq!(passed.end, End::Lost(Loss::Drained), "{sent:?}");
        let rests = usize::try_from(SHORT.as_millis() / RETRY.as_millis()).unwrap_or(usize::MAX);
        let asked = passed.asked.len();
        assert!(asked > rests / 2, "{sent:?}: given up after {asked}");
        assert!(asked <= (rests + 2) * QUESTIONS, "{sent:?}: {asked}");
    }
}

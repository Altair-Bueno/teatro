//! A scenario for a silo that does not drain, and leaves it to the directory
//! where to place a virtual grain, while that one names to it the silo that
//! drains and to the silo that drains this one.

use core::pin::pin;

use futures_util::future::Either;
use futures_util::future::select;

use super::ASTRAY;
use super::Binding;
use super::CallError;
use super::Capacity;
use super::Channels as _;
use super::Client;
use super::Depot;
use super::DrainConfig;
use super::Drained;
use super::Future;
use super::GrainId;
use super::HERE;
use super::Harness;
use super::KioskApi;
use super::Kiosks;
use super::Located;
use super::NONE;
use super::ONE;
use super::Occupy;
use super::PATIENCE;
use super::Ran;
use super::Relief;
use super::SpawnLocal;
use super::StallApi;
use super::Stow;
use super::TWO;
use super::Yard;
use super::ended_within;
use super::heard;
use super::join;

/// What is sent to the grain.
const ITEM: u32 = 7;

/// A message for the grain that [`ONE`] runs as it begins to drain.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Sent {
    /// One way, from [`ONE`], while the grain retires.
    Post,
    /// One way, from [`NONE`], which reaches [`ONE`] once it drained.
    LatePost,
    /// A call of [`ONE`], while the grain retires.
    Call,
    /// A call of [`NONE`], while the grain retires.
    PeerCall,
}

/// Send `sent` as [`ONE`] is `draining`, letting its grain go. Tells what the
/// drain returned and what the caller heard.
async fn send<B: Binding + SpawnLocal>(
    sent: Sent,
    [one, none]: [Client<Depot<B>>; 2],
    draining: impl Future<Output = Drained>,
    release: Relief<B>,
) -> (Drained, Option<Result<u32, CallError>>) {
    let stall = GrainId::<StallApi>::new(ASTRAY);
    let kiosk = GrainId::<KioskApi>::new(ASTRAY);
    if sent == Sent::LatePost {
        drop(release);
        let drained = draining.await;
        assert!(none.post_local(&kiosk, Stow(ITEM)).await.is_ok());
        return (drained, None);
    }
    let sending = async {
        let call = match sent {
            Sent::Post | Sent::LatePost => {
                assert!(one.post_local(&stall, Stow(ITEM)).await.is_ok());
                None
            }
            Sent::Call => one.request_local(&stall, Stow(ITEM)).await.ok(),
            Sent::PeerCall => none.request_local(&kiosk, Stow(ITEM)).await.ok(),
        };
        drop(release);
        match call {
            Some(call) => Some(call.reply().await),
            None => None,
        }
    };
    // The grain hears of the drain first, before the message comes.
    join(draining, sending).await
}

/// Have [`ONE`], which drains, send `sent` on to [`TWO`], which does not: the
/// directory names each of them to the other. It runs there once.
async fn runs_where_it_arrives<B: Binding + SpawnLocal + Clone>(mut yard: Yard<B>, sent: Sent) {
    let binding = yard.binding.clone();
    let (seeks, mut seeking) = B::Channels::channel(Capacity::Unbounded);
    yard.kiosks = Kiosks::Virtual;
    yard.seeks = Some(seeks);
    let one = yard.start(ONE, &[HERE], None).await;
    yard.prefers_own = false;
    let _two = yard.start(TWO, &[], None).await;
    yard.seeks = None;
    yard.kiosks = Kiosks::Elsewhere;
    let none = yard.start(NONE, &[], Some(ONE)).await;
    let grain = GrainId::<StallApi>::new(ASTRAY);
    assert!(one.client.post_local(&grain, Occupy).await.is_ok());
    let release = heard(&binding, &mut yard.busy.1).await;

    let draining = one.running.drain(DrainConfig::default());
    let sending = send(sent, [one.client, none.client], draining, release);
    let ending = async {
        let turn = pin!(B::Channels::recv(&mut yard.turns));
        let loss = pin!(B::Channels::recv(&mut yard.losses));
        match select(turn, loss).await {
            Either::Left((turn, _)) => Ok(turn),
            Either::Right((loss, _)) => Err(loss),
        }
    };
    let answering = async {
        while let Some((by, answer)) = B::Channels::recv(&mut seeking).await {
            let named = if by == ONE { TWO } else { ONE };
            let _asker_gone = B::Channels::try_send(&answer, Located::At(named));
        }
    };
    let work = join(sending, ending);
    let ended = match select(
        pin!(ended_within(&binding, PATIENCE * 2, work)),
        pin!(answering),
    )
    .await
    {
        Either::Left((ended, _)) => ended,
        Either::Right(_) => None,
    };
    let ran = Ok(Some((TWO, ASTRAY, Ran::Stow(ITEM))));
    let told = matches!(sent, Sent::Call | Sent::PeerCall).then_some(Ok(ITEM));
    let expected = ((Drained::default(), told), ran);
    assert_eq!(ended, Some(expected), "{sent:?}");
    assert!(yard.stays_quiet().await, "{sent:?}: it ran twice");
}

/// A message that a draining silo sends on runs once on the silo it reaches,
/// though the directory still names the draining one there, and the drain
/// ends clean.
///
/// Fails when that silo asks the directory where to place the grain, instead
/// of claiming it.
pub async fn messages_sent_on_by_a_draining_silo_run_where_they_arrive<H: Harness>(
    binding: H::Binding,
) {
    for sent in [Sent::LatePost, Sent::Post, Sent::Call, Sent::PeerCall] {
        runs_where_it_arrives(Yard::new::<H>(binding.clone()), sent).await;
    }
}

//! Scenarios for how often a message is offered to the activations of its
//! grain.

use core::fmt;
use core::future::Future;
use core::future::ready;
use core::pin::pin;
use core::task::Poll;
use core::time::Duration;

use teatro::GrainId;
use teatro_silo::Binding;
use teatro_silo::Capacity;
use teatro_silo::Channels;
use teatro_silo::Client;
use teatro_silo::LocalTask;
use teatro_silo::Silo as _;
use teatro_silo::SpawnLocal;

use super::Add;
use super::CounterApi;
use super::Harness;
use super::Kit;
use super::RESPONSE_TIMEOUT;
use super::count;
use super::once;

pub(crate) mod one_silo;

/// How long the counters of the scenarios may idle.
const IDLE: Duration = Duration::from_millis(1);

type Sender<B, T> = <<B as Binding>::Channels as Channels>::Sender<T>;

type Receiver<B, T> = <<B as Binding>::Channels as Channels>::Receiver<T>;

/// `B` with an executor that runs what a silo starts with, and hands back
/// every task its spawner offers, saying so on `refused`.
pub(super) struct Refusing<B: Binding> {
    inner: B,
    refused: Sender<B, ()>,
}

impl<B: Binding> Refusing<B> {
    pub(super) fn new(inner: B) -> (Self, Receiver<B, ()>) {
        let (refused, refusals) = B::Channels::channel(Capacity::Unbounded);
        (Self { inner, refused }, refusals)
    }
}

impl<B: Binding + Clone> Clone for Refusing<B> {
    fn clone(&self) -> Self {
        Self {
            inner: self.inner.clone(),
            refused: self.refused.clone(),
        }
    }
}

impl<B: Binding> fmt::Debug for Refusing<B> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("Refusing")
    }
}

impl<B: Binding> Binding for Refusing<B> {
    type Channels = B::Channels;
    type Handles = B::Handles;
    type Sleep = B::Sleep;

    fn now(&self) -> Duration {
        self.inner.now()
    }

    fn sleep(&self, duration: Duration) -> B::Sleep {
        self.inner.sleep(duration)
    }

    fn since_epoch(&self) -> Option<Duration> {
        self.inner.since_epoch()
    }

    fn end(&self) -> impl Future<Output = ()> {
        self.inner.end()
    }
}

impl<B: Binding + SpawnLocal> SpawnLocal for Refusing<B> {
    fn spawn_local(&self, task: LocalTask) -> Result<(), LocalTask> {
        self.inner.spawn_local(task)
    }

    fn offer_local(&self, task: LocalTask) -> impl Future<Output = Result<(), LocalTask>> {
        let _test_gone = B::Channels::try_send(&self.refused, ());
        ready(Err(task))
    }
}

/// A message whose sender comes too late for more activations than it may
/// be offered to, each having retired as nothing came for it, reaches its
/// grain once.
pub async fn messages_outlast_activations_that_idle_out<H: Harness>(binding: H::Binding) {
    let silo = Kit::start(binding.clone(), Some(IDLE));
    let client = &Client::new(&silo);
    let counter = GrainId::<CounterApi>::new(1);
    let mut post = pin!(client.post_local(&counter, Add(1)));
    let mut posted = Poll::Pending;
    for _activation in 0..=silo.config().resolve_attempts.get() {
        if posted.is_pending() {
            posted = once(&mut post).await;
            binding.sleep(IDLE * 10).await;
        }
    }
    let posted = match posted {
        Poll::Ready(posted) => posted,
        Poll::Pending => post.await,
    };
    assert!(posted.is_ok(), "a grain with nothing wrong refused");
    assert_eq!(count(client, 1).await, Ok(1));
}

/// A message to a grain whose activations retire before its late sender
/// reaches them is handed back once its time ran out.
pub async fn messages_missing_idle_activations_end_at_the_deadline<H: Harness>(
    binding: H::Binding,
) {
    let client = Client::new(&Kit::start(binding.clone(), Some(IDLE)));
    let counter = GrainId::<CounterApi>::new(1);
    let mut post = pin!(client.post_local(&counter, Add(1)));
    assert!(once(&mut post).await.is_pending());
    binding.sleep(RESPONSE_TIMEOUT).await;
    let posted = once(&mut post).await;
    assert!(
        matches!(posted, Poll::Ready(Err(_))),
        "the sender goes on past its deadline"
    );
}

/// A message to a grain none of whose activations starts is handed back
/// after as many as it may be offered to, whether or not activations of
/// the grain may idle out.
pub async fn grains_that_never_start_refuse_after_every_attempt<H: Harness>(binding: H::Binding) {
    for idle in [None, Some(RESPONSE_TIMEOUT * 100)] {
        let (refusing, mut refusals) = Refusing::new(binding.clone());
        let silo = Kit::start(refusing, idle);
        let client = &Client::new(&silo);
        let counter = GrainId::<CounterApi>::new(1);
        let mut post = pin!(client.post_local(&counter, Add(1)));
        for _activation in 0..silo.config().resolve_attempts.get() {
            assert!(once(&mut post).await.is_pending(), "given up early");
            let refused = <H::Binding as Binding>::Channels::recv(&mut refusals).await;
            assert_eq!(refused, Some(()));
        }
        let posted = once(&mut post).await;
        assert!(
            matches!(posted, Poll::Ready(Err(_))),
            "offered to more activations than allowed, idling out after {idle:?}"
        );
    }
}

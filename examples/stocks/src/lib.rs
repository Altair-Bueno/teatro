//! The two grains: a `Stock` per ticker symbol, which caches its price and
//! wakes itself to refresh it, and the slow `Exchange` it asks.

use core::future::Future;
use core::future::ready;
use core::time::Duration;

use teatro::Dispatch;
use teatro::Interfaces;
use teatro::Message;
use teatro::grain::Activation;
use teatro::grain::Grain;
use teatro::grain::GrainId;
use teatro::grain::Handle;
use teatro::grain::Pinned;
use teatro::grain::Query;
use teatro::grain::Virtual;
use teatro::messaging::CallError;
use teatro::messaging::CallInto;
use teatro::messaging::NoReply;
use teatro::messaging::Outcome;
use teatro::placement::Anywhere;
use teatro::system::reminder::ReminderName;
use teatro::system::reminder::Schedule;
use teatro::system::reminder::SetReminder;
use xxhash_rust::xxh64::xxh64;

/// How often a watched stock asks the exchange for a new quote.
pub const REFRESH_EVERY: Duration = Duration::from_secs(1);

/// After this many refreshes with nobody asking, a stock stops refreshing.
pub const FORGET_AFTER: u32 = 3;

/// The name of the reminder that refreshes a stock.
pub const REFRESH: ReminderName = ReminderName::new("refresh");

/// A price the exchange gave.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Quote {
    /// Which quote of its symbol this is, counting from 1.
    pub number: u64,
    /// The price.
    pub cents: u64,
    /// How long the exchange took to give it.
    pub took: Duration,
}

/// What callers know of a `Stock`: its key is the ticker symbol.
#[teatro::interface(
    name = "example.stock",
    version = 1,
    key = String,
    placement = Anywhere,
    derive(Debug, Clone, PartialEq, Eq),
    mailbox(derive(Clone)),
)]
pub trait StockApi {
    /// The cached quote, or `None` before the first one arrived.
    fn price() -> Option<Quote>;
    /// The answer of the exchange. Only the silo delivers it.
    #[accepts]
    #[outcome(Fetch)]
    fn fetched(_: Fetched);
    /// Stop refreshing and tell how many fetches have no answer yet.
    fn stop() -> u64;
}

/// What a `Stock` sends itself through its reminder. Being private, no caller
/// can send it.
#[teatro::interface(private, derive(Debug, Clone, PartialEq, Eq), mailbox(derive(Clone)))]
pub trait StockReminders {
    /// Time for a new quote.
    #[message(name = "example.stock.refresh")]
    fn refresh();
}

/// The answer to a [`Fetch`], as a message of the stock that asked.
#[derive(Debug, Clone, PartialEq, Eq, Message)]
#[message(name = "example.stock.fetched", reply = ())]
pub struct Fetched(pub Result<Quote, CallError>);

impl Outcome<Fetch> for Fetched {
    // Nothing more is needed to tell the answers apart.
    type Context = ();
}

impl From<((), Result<Quote, CallError>)> for Fetched {
    fn from(((), quote): ((), Result<Quote, CallError>)) -> Self {
        Self(quote)
    }
}

/// One ticker symbol: the last quote and whether anybody still wants it.
#[derive(Debug, Default, Clone, Dispatch, Interfaces)]
#[interfaces(StockReminders)]
pub struct Stock {
    quote: Option<Quote>,
    // Quotes asked of the exchange so far.
    fetches: u64,
    // Whether the refresh reminder is set.
    watching: bool,
    // Refreshes since a caller last asked for the price.
    unasked: u32,
    // Fetches the exchange has not answered yet.
    open: u64,
}

impl Grain for Stock {
    type Interface = StockApi;
    type Error = NoReply;
}

impl Virtual for Stock {}

impl<C> Handle<Price, C> for Stock
where
    C: SetReminder<Self>,
{
    async fn handle(&mut self, _: Price, cx: &mut C) -> Result<Option<Quote>, NoReply> {
        self.unasked = 0;
        if !self.watching {
            // Due at once, so the first fetch does not wait for a period.
            let schedule = Schedule::every(REFRESH_EVERY).starting_after(Duration::ZERO);
            cx.remind(REFRESH, schedule, Refresh)
                .await
                .map_err(|_not_set| NoReply)?;
            self.watching = true;
        }
        Ok(self.quote)
    }
}

impl<C> Handle<Refresh, C> for Stock
where
    C: SetReminder<Self>
        + Activation<Interface = StockApi>
        + CallInto<ExchangeApi, Fetch, StockApi, Fetched>,
{
    async fn handle(&mut self, _: Refresh, cx: &mut C) -> Result<(), NoReply> {
        // Fired just before the reminder was forgotten: nobody wants a quote.
        if !self.watching {
            return Ok(());
        }
        if self.unasked >= FORGET_AFTER {
            cx.forget(REFRESH).await.map_err(|_not_forgotten| NoReply)?;
            self.watching = false;
            return Ok(());
        }
        self.unasked += 1;
        self.fetches += 1;
        let me = cx.id().clone();
        let exchange = GrainId::<ExchangeApi>::new(me.key().clone());
        let fetch = Fetch {
            number: self.fetches,
        };
        // Not awaited here: awaiting the reply would hold this turn, and so
        // every reader, for as long as the exchange takes. The answer comes
        // back as `Fetched`, a turn of its own.
        cx.call_into(&exchange, fetch, &me, ())
            .await
            .map_err(|_undelivered| NoReply)?;
        self.open += 1;
        Ok(())
    }
}

impl<C> Handle<Stop, C> for Stock
where
    C: SetReminder<Self>,
{
    async fn handle(&mut self, _: Stop, cx: &mut C) -> Result<u64, NoReply> {
        if self.watching {
            cx.forget(REFRESH).await.map_err(|_not_forgotten| NoReply)?;
            self.watching = false;
        }
        Ok(self.open)
    }
}

impl<C> Handle<Fetched, C> for Stock
where
    C: Send,
{
    fn handle(
        &mut self,
        Fetched(answer): Fetched,
        _: &mut C,
    ) -> impl Future<Output = Result<(), NoReply>> + Send {
        self.open = self.open.saturating_sub(1);
        // Without an answer the old quote stays. An answer that was overtaken
        // by a later one is dropped.
        if let Ok(quote) = answer
            && self.quote.is_none_or(|old| old.number < quote.number)
        {
            self.quote = Some(quote);
        }
        ready(Ok(()))
    }
}

/// What a stock knows of the exchange. Its key is the ticker symbol.
#[teatro::interface(
    name = "example.exchange",
    version = 1,
    key = String,
    placement = Anywhere,
    derive(Debug, Clone, PartialEq, Eq),
)]
pub trait ExchangeApi {
    /// Quote number `number` of the symbol.
    #[query]
    fn fetch(number: u64) -> Quote;
    /// Answered once the quotes asked before it have been given.
    fn settle();
}

/// The simulated exchange, an outside resource the silo is wired to. Its
/// prices are a random walk that depends on the seed, the symbol and the
/// quote's number alone.
#[derive(Debug, Dispatch)]
pub struct Exchange {
    /// Another seed, other prices.
    pub seed: u64,
    /// How long each quote takes.
    pub latency: Duration,
}

impl Grain for Exchange {
    type Interface = ExchangeApi;
    type Error = NoReply;
}

impl Pinned for Exchange {}

// A query, so that quotes are fetched side by side.
impl<C> Query<Fetch, C> for Exchange
where
    C: Activation<Interface = ExchangeApi> + Send,
{
    fn query(
        &self,
        Fetch { number }: Fetch,
        cx: &mut C,
    ) -> impl Future<Output = Result<Quote, NoReply>> + Send {
        let cents = walk(self.seed, cx.id().key(), number);
        let latency = self.latency;
        async move {
            let started = tokio::time::Instant::now();
            tokio::time::sleep(latency).await;
            Ok(Quote {
                number,
                cents,
                took: started.elapsed(),
            })
        }
    }
}

// Not a query, so this turn waits for the queries the exchange is running.
impl<C> Handle<Settle, C> for Exchange
where
    C: Send,
{
    fn handle(&mut self, _: Settle, _: &mut C) -> impl Future<Output = Result<(), NoReply>> + Send {
        ready(Ok(()))
    }
}

// A start between 100.00 and 500.00, then steps of at most 2.00 up or down.
fn walk(seed: u64, symbol: &str, steps: u64) -> u64 {
    const STEP: u64 = 200;
    let symbol = xxh64(symbol.as_bytes(), seed);
    (1..=steps).fold(10_000 + symbol % 40_000, |cents, step| {
        let up = xxh64(&step.to_le_bytes(), symbol) % (2 * STEP + 1);
        (cents + up).saturating_sub(STEP)
    })
}

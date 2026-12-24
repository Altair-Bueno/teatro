//! A silo with the exchange and the stocks, and a reader that prints a table
//! of prices once a second.

use core::error::Error;
use core::time::Duration;
use std::io::Write as _;
use std::io::stdout;
use std::time::Instant;

use stocks::Exchange;
use stocks::ExchangeApi;
use stocks::Price;
use stocks::Quote;
use stocks::Settle;
use stocks::Stock;
use stocks::StockApi;
use stocks::Stop;
use teatro::grain::GrainId;
use teatro::system::spawn::SpawnApi;
use teatro_silo::binding::SendTask;
use teatro_silo::clock::ClockApi;
use teatro_silo::clock::ClockConfig;
use teatro_silo::cluster::Standalone;
use teatro_silo::host::Host;
use teatro_silo::host::HostConfig;
use teatro_silo::host::Stored;
use teatro_silo::host::StoredConfig;
use teatro_silo::lifecycle::Boot;
use teatro_silo::lifecycle::DrainConfig;
use teatro_silo::reminder::ReminderHosts;
use teatro_silo::reminder::RemindersConfig;
use teatro_silo::shared;
use teatro_silo::silo::Client;
use teatro_silo::silo::Silo;
use teatro_silo::silo::SiloConfig;
use teatro_silo::store::MemoryStores;
use teatro_tokio::Tokio;
use tokio::time::interval;

// The symbols that are followed. The last one is left alone for a while.
const SYMBOLS: [&str; 3] = ["ACME", "GLOBEX", "HOOLI"];
// The rounds in which nobody asks for the last symbol.
const IGNORED: core::ops::RangeInclusive<u32> = 4..=9;
const ROUNDS: u32 = 12;
const ROUND: Duration = Duration::from_secs(1);
// The exchange: its prices and how slow it is.
const SEED: u64 = 7;
const LATENCY: Duration = Duration::from_millis(300);
// A stock that receives nothing for this long is retired from memory.
const IDLE: Duration = Duration::from_secs(2);

struct Node {
    binding: Tokio,
    config: SiloConfig,
    spawner: Host<SpawnApi<SendTask>, Self>,
    exchange: Host<ExchangeApi, Self>,
    stocks: Stored<Stock, Self>,
    // Reminders take two more hosts: the grains that keep them, and the clock
    // that wakes those.
    reminders: ReminderHosts<StockApi, Self>,
    clock: Host<ClockApi<teatro_silo::binding::Shared>, Self>,
}

impl Silo for Node {
    type Binding = Tokio;
    type Cluster = Standalone;

    fn binding(&self) -> &Tokio {
        &self.binding
    }

    fn config(&self) -> &SiloConfig {
        &self.config
    }
}

teatro_silo::routes!(Node {
    SpawnApi<SendTask> => spawner,
    ExchangeApi => exchange,
    stored StockApi as Stock => stocks,
    SetReminderApi<StockApi, _> => reminders,
    ClockApi<teatro_silo::binding::Shared> => clock,
});

#[tokio::main]
async fn main() -> Result<(), Box<dyn Error + Send + Sync>> {
    let mut boot = Boot::new();
    let exchange = Exchange {
        seed: SEED,
        latency: LATENCY,
    };
    let idle = HostConfig::builder().idle(Some(IDLE)).build();
    let node: &'static Node = Box::leak(Box::new(Node {
        binding: Tokio::current()?,
        config: SiloConfig::default(),
        spawner: shared::spawner(&mut boot, HostConfig::default()),
        exchange: shared::pin_all(&mut boot, HostConfig::default(), exchange),
        stocks: shared::host_stored(
            &mut boot,
            StoredConfig::builder().grains(idle).build(),
            MemoryStores,
        ),
        reminders: shared::host_reminders(&mut boot, RemindersConfig::default(), MemoryStores),
        clock: shared::clock(&mut boot, ClockConfig::default()),
    }));
    let running = boot.start(node)?;

    let client = Client::new(node);
    let mut out = stdout();
    writeln!(out, "round  symbol   price  quote   read took  fetch took")?;
    let mut rounds = interval(ROUND);
    for round in 1..=ROUNDS {
        rounds.tick().await;
        for symbol in SYMBOLS {
            if symbol == SYMBOLS[2] && IGNORED.contains(&round) {
                writeln!(out, "{round:>5}  {symbol:<7}  (nobody asks)")?;
                continue;
            }
            let started = Instant::now();
            let quote = price(client, symbol).await?;
            let read = started.elapsed();
            writeln!(out, "{}", row(round, symbol, quote, read))?;
        }
    }

    // A reminder kept in memory is lost with the silo, and so is the answer to
    // a fetch still on its way. Stop both, so that nothing is left to lose.
    for symbol in SYMBOLS {
        stop(client, symbol).await?;
    }
    let drained = running.drain(DrainConfig::default()).await;
    if !drained.is_clean() {
        return Err(format!("the silo did not drain cleanly: {drained:?}").into());
    }
    writeln!(out, "Silo drained.")?;
    Ok(())
}

// Forget the stock's reminder and wait until every fetch it sent is answered.
async fn stop(client: Client<Node>, symbol: &str) -> Result<(), Box<dyn Error + Send + Sync>> {
    let stock = GrainId::<StockApi>::new(symbol.to_owned());
    let exchange = GrainId::<ExchangeApi>::new(symbol.to_owned());
    while client.request(&stock, Stop).await?.reply().await? > 0 {
        // The exchange answers this once it has given its quotes. An answer may
        // still be on its way to the stock then, so ask the stock again.
        client.request(&exchange, Settle).await?.reply().await?;
    }
    Ok(())
}

async fn price(
    client: Client<Node>,
    symbol: &str,
) -> Result<Option<Quote>, Box<dyn Error + Send + Sync>> {
    let stock = GrainId::<StockApi>::new(symbol.to_owned());
    let pending = client.request(&stock, Price).await?;
    Ok(pending.reply().await?)
}

fn row(round: u32, symbol: &str, quote: Option<Quote>, read: Duration) -> String {
    let read = format!("{} us", read.as_micros());
    match quote {
        Some(Quote {
            number,
            cents,
            took,
        }) => {
            let price = format!("{}.{:02}", cents / 100, cents % 100);
            let took = format!("{} ms", took.as_millis());
            format!("{round:>5}  {symbol:<7}{price:>7}  {number:>5}  {read:>10}  {took:>10}")
        }
        None => format!("{round:>5}  {symbol:<7}      -      -  {read:>10}           -"),
    }
}

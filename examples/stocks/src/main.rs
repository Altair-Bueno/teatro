//! A silo with the exchange and the stocks, and a reader that logs their prices
//! once a second.

use core::error::Error;
use core::time::Duration;
use std::time::Instant;

use stocks::Exchange;
use stocks::ExchangeApi;
use stocks::Quote;
use stocks::Stock;
use stocks::StockApi;
use teatro_silo::host::HostConfig;
use teatro_silo::host::StoredConfig;
use teatro_silo::lifecycle::DrainConfig;
use teatro_silo::part::Clock;
use teatro_silo::part::Pinned;
use teatro_silo::part::Reminders;
use teatro_silo::part::SiloOf;
use teatro_silo::part::Stored;
use teatro_silo::silo::Client;
use teatro_silo::store::MemoryStores;
use teatro_tokio::Tokio;
use tokio::time::interval;
use tracing::info;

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

teatro_silo::silo! {
    struct Node on Tokio {
        exchange: pinned ExchangeApi => Exchange,
        stocks: stored StockApi as Stock in MemoryStores,
        // Reminders, and the clock that wakes the grains that keep them.
        reminders: reminders StockApi in MemoryStores,
        clock: clock,
    }
}

type Failure = Box<dyn Error + Send + Sync>;

#[tokio::main]
async fn main() -> Result<(), Failure> {
    tracing_subscriber::fmt()
        .compact()
        .without_time()
        .with_target(false)
        .init();

    let exchange = Exchange {
        seed: SEED,
        latency: LATENCY,
    };
    let idle = HostConfig::builder().idle(Some(IDLE)).build();
    let node = Node {
        exchange: Pinned::new(exchange),
        stocks: Stored::new(MemoryStores).with(StoredConfig::builder().grains(idle).build()),
        reminders: Reminders::new(MemoryStores),
        clock: Clock::default(),
    };
    let running = node.start(Tokio::current()?)?;

    let ran = run(running.client()).await;

    let drained = running.drain(DrainConfig::default()).await;
    ran?;
    if !drained.is_clean() {
        return Err(format!("the silo did not drain cleanly: {drained:?}").into());
    }
    info!("silo drained");
    Ok(())
}

// Log the prices once a round, then stop every stock.
async fn run(client: Client<SiloOf<Node>>) -> Result<(), Failure> {
    let mut rounds = interval(ROUND);
    for round in 1..=ROUNDS {
        rounds.tick().await;
        for symbol in SYMBOLS {
            if symbol == SYMBOLS[2] && IGNORED.contains(&round) {
                info!(round, symbol, "nobody asks");
                continue;
            }
            let started = Instant::now();
            let quote = client.grain::<StockApi>(symbol).price().await?;
            let read = started.elapsed();
            report(round, symbol, quote, read);
        }
    }

    // A reminder kept in memory is lost with the silo, and the drain would say
    // so. It does wait for the fetches still on their way.
    for symbol in SYMBOLS {
        client.grain::<StockApi>(symbol).stop().await?;
    }
    Ok(())
}

fn report(round: u32, symbol: &str, quote: Option<Quote>, read: Duration) {
    let read_us = read.as_micros();
    if let Some(Quote {
        number,
        cents,
        took,
    }) = quote
    {
        let price = format!("{}.{:02}", cents / 100, cents % 100);
        info!(
            round,
            symbol,
            %price,
            quote = number,
            read_us,
            fetch_ms = took.as_millis(),
            "priced"
        );
    } else {
        info!(round, symbol, read_us, "no price yet");
    }
}

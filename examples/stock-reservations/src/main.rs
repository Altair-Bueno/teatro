//! A silo whose `Stock` grains are behind a persistent channel, and a program
//! that sends it orders one way. Kill it at any time and run it again: the
//! orders it had not worked through are still in the channel's log.

extern crate alloc;

use alloc::collections::BTreeSet;
use core::error::Error;
use core::num::NonZeroUsize;
use core::time::Duration;
use std::fs;
use std::fs::File;
use std::io::Write as _;
use std::path::Path;

use clap::Parser;
use stock_reservations::Books;
use stock_reservations::INITIAL_UNITS;
use stock_reservations::Ledger;
use stock_reservations::Reserve;
use stock_reservations::Stock;
use stock_reservations::StockApi;
use teatro::grain::GrainId;
use teatro::system::log::Lines;
use teatro::system::log::LogApi;
use teatro_postcard::Postcard;
use teatro_silo::channel::ReplayConfig;
use teatro_silo::lifecycle::DrainConfig;
use teatro_silo::part::Channel;
use teatro_silo::part::Pinned;
use teatro_silo::part::SiloOf;
use teatro_silo::part::Stored;
use teatro_silo::part::Undelivered;
use teatro_silo::silo::Client;
use teatro_tokio::Tokio;
use teatro_turso::Database;
use teatro_turso::DatabaseApi;
use teatro_turso::DatabaseConfig;
use teatro_turso::LogConfig;
use teatro_turso::MessageLog;
use teatro_turso::TursoConfig;
use teatro_turso::TursoStore;
use tracing::error;
use tracing::info;

// Where the grains, the channel's log and the sender's notes are kept.
const DATA: &str = ".data/stock-reservations";

const PRODUCTS: [&str; 3] = ["apples", "pears", "plums"];

// How many orders the channel hands a grain at a time. A grain answers nothing
// else until it ran them all, so fewer let the program follow more closely.
const ORDERS_PER_ATTEMPT: NonZeroUsize = NonZeroUsize::MIN.saturating_add(7);

// How often the program looks at how far the silo is.
const PROGRESS_EVERY: Duration = Duration::from_millis(200);

type Failure = Box<dyn Error + Send + Sync>;

/// Send stock orders one way, or go on with those an earlier run left.
#[derive(Parser)]
struct Args {
    /// Forget earlier runs and send this many orders. Without it, nothing is
    /// sent and the orders of the last run are finished.
    #[arg(long, value_name = "ORDERS")]
    send: Option<u32>,
    /// Abort the process once this many orders are counted, as a crash would.
    #[arg(long, value_name = "ORDERS")]
    crash_after: Option<usize>,
}

teatro_silo::silo! {
    struct Node on Tokio {
        // With `through outbox`, one-way messages for `Stock` grains are stored
        // in the channel's log before their sender hears `Ok`.
        stocks: stored StockApi => Stock in TursoStore<Postcard> through outbox,
        // The SQLite database the state is stored in.
        database: pinned DatabaseApi => Database,
        // The persistent channel, which keeps its messages encoded, and the log
        // it keeps them in.
        outbox: channel in Postcard,
        log: pinned LogApi => MessageLog,
        // Told of a message that the channel cannot deliver.
        lost: undelivered,
    }
}

#[tokio::main]
async fn main() -> Result<(), Failure> {
    tracing_subscriber::fmt()
        .compact()
        .without_time()
        .with_target(false)
        .init();

    let args = Args::parse();
    let data = Path::new(DATA);
    match args.send {
        Some(_) if data.exists() => fs::remove_dir_all(data)?,
        None if !data.exists() => {
            return Err("nothing to finish: send some orders first, with --send 300".into());
        }
        _ => {}
    }
    fs::create_dir_all(data)?;

    let database = Database::open(&format!("{DATA}/stock.db"), &DatabaseConfig::default()).await?;
    let log = MessageLog::open(&format!("{DATA}/log.db"), &LogConfig::default()).await?;
    let store = TursoStore::new(Postcard, &TursoConfig::default());

    let replay = ReplayConfig::builder().entries(ORDERS_PER_ATTEMPT);
    let node = Node {
        stocks: Stored::new(store),
        database: Pinned::new(database),
        outbox: Channel::new(Postcard).with(replay.build()),
        log: Pinned::new(log),
        lost: Undelivered::new(|lost| error!(?lost, "undelivered")),
    };
    let running = node.start(Tokio::current()?)?;

    let ran = run(&running.client(), &args).await;

    let drained = running.drain(DrainConfig::default()).await;
    ran?;
    if !drained.is_clean() {
        return Err(format!("the silo did not drain cleanly: {drained:?}").into());
    }
    info!("silo drained");
    Ok(())
}

// Send the orders asked for, wait for the silo to work through them and check
// the books.
async fn run(client: &Client<SiloOf<Node>>, args: &Args) -> Result<(), Failure> {
    // One byte for each order the channel said `Ok` to, so that the next run
    // knows how many there must be.
    let notes = Path::new(DATA).join("sent");
    if let Some(orders) = args.send {
        info!(orders, "sending one way");
        send(client, orders, &notes).await?;
        info!(orders, "all sent");
    }
    // There are no notes if the run that sends was killed before it made them.
    let sent = u32::try_from(fs::metadata(&notes).map_or(0, |notes| notes.len()))?;

    let books = follow(client, sent, args.crash_after).await?;
    for (product, ledger) in PRODUCTS.iter().zip(&books) {
        info!(
            product,
            accepted = ledger.accepted.len(),
            rejected = ledger.rejected.len(),
            units_left = ledger.left,
            "books"
        );
    }
    check(&books, sent)?;
    info!(sent, "every order counted exactly once");
    Ok(())
}

// The orders are numbered from 1, go to the products in turn, and ask for one
// to three units.
const fn units_of(order: u32) -> u32 {
    (order - 1) / 3 % 3 + 1
}

fn product_of(order: u32) -> &'static str {
    let turn = usize::try_from(order - 1).unwrap_or_default();
    PRODUCTS[turn % PRODUCTS.len()]
}

/// Send `orders` orders, noting each one that was taken.
async fn send(client: &Client<SiloOf<Node>>, orders: u32, notes: &Path) -> Result<(), Failure> {
    let mut notes = File::create(notes)?;
    for order in 1..=orders {
        let units = units_of(order);
        // One way: `Ok` says the channel stored the message, not that it ran.
        client
            .grain::<StockApi>(product_of(order))
            .post(Reserve { order, units })
            .await
            .map_err(|undelivered| undelivered.error())?;
        notes.write_all(b".")?;
    }
    Ok(())
}

/// Report how far the silo is until the channel holds nothing more, and
/// return the books.
async fn follow(
    client: &Client<SiloOf<Node>>,
    sent: u32,
    crash_after: Option<usize>,
) -> Result<Vec<Ledger>, Failure> {
    let mut before = None;
    loop {
        // Asked in this order, so that the books hold whatever left the log.
        let waiting = waiting(client).await?;
        let books = books(client).await?;
        let counted: usize = books.iter().map(Ledger::orders).sum();
        if before != Some(counted) {
            info!(counted, sent, "orders counted");
            before = Some(counted);
        }
        if crash_after.is_some_and(|after| counted >= after) {
            info!("crashing now");
            std::process::abort();
        }
        if waiting == 0 {
            return Ok(books);
        }
        tokio::time::sleep(PROGRESS_EVERY).await;
    }
}

/// How many messages the channel's log still holds.
async fn waiting(client: &Client<SiloOf<Node>>) -> Result<usize, Failure> {
    // One line for each grain that has messages waiting.
    let lines = Lines {
        after: None,
        limit: NonZeroUsize::MIN.saturating_add(PRODUCTS.len()),
    };
    let pending = client.request(&GrainId::<LogApi>::new(()), lines).await?;
    let page = pending.reply().await?;
    Ok(page.lines.iter().map(|line| line.entries).sum())
}

/// The books of each product, in the order of `PRODUCTS`.
async fn books(client: &Client<SiloOf<Node>>) -> Result<Vec<Ledger>, Failure> {
    // Every grain is asked before any is awaited, as each answers only between
    // two attempts.
    let mut asked = Vec::new();
    for product in PRODUCTS {
        asked.push(client.grain::<StockApi>(product).request(Books).await?);
    }
    let mut books = Vec::new();
    for pending in asked {
        books.push(pending.await?);
    }
    Ok(books)
}

/// That no order is missing or counted twice, and no unit sold twice.
fn check(books: &[Ledger], sent: u32) -> Result<(), Failure> {
    let mut counted = BTreeSet::new();
    let mut twice = 0;
    for ledger in books {
        for &order in ledger.accepted.iter().chain(&ledger.rejected) {
            if !counted.insert(order) {
                twice += 1;
            }
        }
    }
    // An order stored just as the process was killed may be in the books
    // without a note of it.
    let last = counted.last().copied().unwrap_or(0).max(sent);
    let missing = usize::try_from(last)? - counted.len();
    if missing > 0 || twice > 0 {
        return Err(format!("MISMATCH: {missing} orders missing, {twice} counted twice").into());
    }
    for (product, ledger) in PRODUCTS.iter().zip(books) {
        let sold: u32 = ledger.accepted.iter().map(|&order| units_of(order)).sum();
        if ledger.left + sold != INITIAL_UNITS {
            return Err(format!("MISMATCH: the units of {product} do not add up").into());
        }
    }
    Ok(())
}

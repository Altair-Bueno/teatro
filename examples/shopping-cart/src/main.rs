//! A silo that hosts the grains of the shop, stored in a `SQLite` file, and a
//! web server that shows them.

pub mod web;

#[cfg(test)]
mod tests;

use core::error::Error;
use core::net::SocketAddr;
use core::num::NonZeroUsize;
use std::env;
use std::fs;
use std::path::Path;

use shopping_cart::Cart;
use shopping_cart::CartApi;
use shopping_cart::Product;
use shopping_cart::ProductApi;
use shopping_cart::Session;
use shopping_cart::SessionApi;
use shopping_cart::User;
use shopping_cart::UserApi;
use teatro_postcard::Postcard;
use teatro_silo::host::Capacity;
use teatro_silo::host::PoolConfig;
use teatro_silo::lifecycle::DrainConfig;
use teatro_silo::lifecycle::Running;
use teatro_silo::part::Blocking;
use teatro_silo::part::Pinned;
use teatro_silo::part::SiloOf;
use teatro_silo::part::Stored;
use teatro_silo::silo::Client;
use teatro_tokio::Tokio;
use teatro_turso::Database;
use teatro_turso::DatabaseApi;
use teatro_turso::DatabaseConfig;
use teatro_turso::TursoConfig;
use teatro_turso::TursoStore;
use tokio::net::TcpListener;
use tokio::signal::ctrl_c;
use tracing::error;
use tracing::info;

// Where the web server listens, unless the first argument says otherwise.
const ADDRESS: &str = "127.0.0.1:3000";

// Where the grains are kept: in the repository's ignored `.data`, from
// wherever the program is run.
const DATABASE: &str = concat!(env!("CARGO_MANIFEST_DIR"), "/../../.data/shopping-cart.db");

/// The settings of the shop.
#[derive(Debug, Clone, Copy, bon::Builder)]
pub struct Config {
    /// How many passwords are hashed at once. Each hash takes about 19 MiB of
    /// memory while it runs, so 4 take about 76 MiB.
    #[builder(default = NonZeroUsize::MIN.saturating_add(3))]
    pub hashes: NonZeroUsize,
    /// How many hashes wait for one of those. Past that, a request waits for a
    /// place until the response timeout and is then refused.
    #[builder(default = Capacity::from_const(64))]
    pub waiting: Capacity,
}

impl Default for Config {
    fn default() -> Self {
        Self::builder().build()
    }
}

teatro_silo::silo! {
    /// The silo: the process that hosts grains. It runs their turns on tokio.
    pub struct Node on Tokio {
        /// The one connection to the database file.
        database: pinned DatabaseApi => Database,
        /// The carts, in that database, as are the grains below.
        carts: stored CartApi => Cart in TursoStore<Postcard>,
        /// The stock of each product.
        products: stored ProductApi => Product in TursoStore<Postcard>,
        /// The password of each name.
        users: stored UserApi => User in TursoStore<Postcard>,
        /// The logins.
        sessions: stored SessionApi => Session in TursoStore<Postcard>,
        /// Where passwords are hashed, a few at once.
        blocking: blocking,
    }
}

/// Start the silo, with its grains kept in the database file at `path`.
async fn start(
    path: &str,
    config: &Config,
) -> Result<Running<SiloOf<Node>>, Box<dyn Error + Send + Sync>> {
    let database = Database::open(path, &DatabaseConfig::default()).await?;
    let store = TursoStore::new(Postcard, &TursoConfig::default());
    let pool = PoolConfig::builder()
        .members(config.hashes)
        .mailbox(config.waiting)
        .build();
    let node = Node {
        database: Pinned::new(database),
        carts: Stored::new(store.clone()),
        products: Stored::new(store.clone()),
        users: Stored::new(store.clone()),
        sessions: Stored::new(store),
        blocking: Blocking::new(config.hashes).with(pool),
    };
    Ok(node.start(Tokio::current()?)?)
}

/// Show the shop on `listener` until Ctrl-C.
async fn serve(
    client: Client<SiloOf<Node>>,
    listener: TcpListener,
) -> Result<(), Box<dyn Error + Send + Sync>> {
    let router = web::router(client).await?;
    info!(address = %listener.local_addr()?, "Shop open");

    // On Ctrl-C the server takes no new requests and finishes those it has.
    axum::serve(listener, router)
        .with_graceful_shutdown(async {
            // If the signal cannot be waited for, close the shop.
            if let Err(error) = ctrl_c().await {
                error!(%error, "cannot wait for Ctrl-C");
            }
        })
        .await?;
    Ok(())
}

#[tokio::main]
async fn main() -> Result<(), Box<dyn Error + Send + Sync>> {
    tracing_subscriber::fmt()
        .compact()
        .without_time()
        .with_target(false)
        .init();

    let address: SocketAddr = env::args().nth(1).as_deref().unwrap_or(ADDRESS).parse()?;
    // Taken before anything starts, so that a busy port ends the program here.
    let listener = TcpListener::bind(address).await?;

    if let Some(directory) = Path::new(DATABASE).parent() {
        fs::create_dir_all(directory)?;
    }
    let running = start(DATABASE, &Config::default()).await?;
    // Nothing between here and the drain may return.
    let served = serve(running.client(), listener).await;

    // Draining lets every grain finish and save before the program ends.
    let drained = running.drain(DrainConfig::default()).await;
    served?;
    if !drained.is_clean() {
        return Err(format!("the silo did not drain cleanly: {drained:?}").into());
    }
    info!("silo drained");
    Ok(())
}

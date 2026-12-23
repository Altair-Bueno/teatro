use alloc::string::String;
use alloc::sync::Arc;
use core::error::Error as _;
use core::future::Future;
use core::time::Duration;

use etcd_client::Client;
use etcd_client::ConnectOptions;
use etcd_client::GetOptions;
use etcd_client::GetResponse;
use etcd_client::Txn;
use etcd_client::TxnResponse;
use etcd_client::WatchOptions;
use etcd_client::WatchStream;
use futures_util::StreamExt as _;
use futures_util::stream::FuturesUnordered;

use crate::Error;
use crate::timer::Timer;

/// Which requests the directory may send again when it cannot tell whether
/// etcd carried them out.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Repeat {
    /// Only one that never left. A request sent before may still arrive, at
    /// any time until its connection is gone, and so after the repeated one
    /// and after whatever the silo did next. This is for those that would
    /// then do harm.
    Unsent,
    /// One that got no answer as well: arriving twice, and late, it changes
    /// nothing that shows. The one exception is revoking the lease of an
    /// earlier incarnation that still runs, as `supersede` says.
    Unanswered,
    /// As `Unanswered`, and one a member refused for want of a leader. This
    /// is for opening watches, the only requests that require one.
    Opening,
}

/// What etcd answers a request that requires a leader on a member that has
/// none.
const NO_LEADER: &str = "etcdserver: no leader";

/// Where a try of a request goes.
#[derive(Debug, Clone, Copy)]
enum Via<'a> {
    /// Any member, on the connections all requests share.
    Shared,
    /// The member at this endpoint, on a connection made for this try.
    Fresh(&'a str),
}

/// The tries a request has left. Those on the shared connections come first
/// while tries fail unsent, since they skip members still being connected
/// to. But a member that refuses may be met again on each of them, so those
/// after them name their member, each once.
struct Tries<'a> {
    shared: usize,
    members: core::slice::Iter<'a, String>,
}

impl<'a> Tries<'a> {
    fn next(&mut self, unsent: bool) -> Option<Via<'a>> {
        if unsent && let Some(left) = self.shared.checked_sub(1) {
            self.shared = left;
            return Some(Via::Shared);
        }
        self.members.next().map(|member| Via::Fresh(member))
    }
}

/// How one kind of request reaches the members.
#[derive(Clone)]
struct Way {
    /// On connections to all of them.
    shared: Client,
    /// How to connect to one of them anew.
    options: ConnectOptions,
}

/// The etcd members a silo asks.
///
/// tonic spreads requests over connections to all of them at random and says
/// neither which one took a request nor which are in order, so a request
/// that failed is tried again here.
///
/// Watches have connections of their own, as they ask etcd for a member with
/// a leader: one cut off from the others then refuses to open them and ends
/// those it has, where it would stay silent. Other requests must not ask
/// that, as they wait out an election instead of failing.
#[derive(Clone)]
pub(crate) struct Members {
    requests: Arc<Way>,
    watches: Arc<Way>,
    endpoints: Arc<[String]>,
    timeout: Duration,
    timer: Timer,
}

impl Members {
    /// Reach the members at `endpoints`, each request taking up to
    /// `timeout`. With credentials, one of them has to authenticate the
    /// silo first, once for watches and once for the rest, which it may do
    /// any number of times.
    pub(crate) async fn connect(
        endpoints: &[String],
        options: ConnectOptions,
        timeout: Duration,
        timer: Timer,
    ) -> Result<Self, Error> {
        let way = |repeat, options| Self::way(endpoints, options, repeat, timeout, &timer);
        let requests = way(Repeat::Unanswered, options.clone()).await?;
        let watches = way(Repeat::Opening, options.with_require_leader(true)).await?;
        Ok(Self {
            requests: Arc::new(requests),
            watches: Arc::new(watches),
            endpoints: endpoints.into(),
            timeout,
            timer,
        })
    }

    async fn way(
        endpoints: &[String],
        options: ConnectOptions,
        repeat: Repeat,
        timeout: Duration,
        timer: &Timer,
    ) -> Result<Way, Error> {
        let mut tries = Tries {
            shared: 0,
            members: endpoints.iter(),
        };
        let first = tries.next(false).ok_or_else(|| {
            Error::Etcd(etcd_client::Error::InvalidArgs(String::from(
                "empty endpoints",
            )))
        })?;
        let options = &options;
        let connecting = async |via: Via<'_>| match via {
            Via::Shared => Client::connect(endpoints, Some(options.clone())).await,
            Via::Fresh(member) => {
                let client = Client::connect([member], Some(options.clone())).await?;
                for other in endpoints.iter().filter(|other| *other != member) {
                    client.add_endpoint(other).await?;
                }
                Ok(client)
            }
        };
        let patience = share(timeout, endpoints.len());
        let connected = persist(timer, patience, repeat, first, tries, connecting);
        let shared = within(timer, timeout, connected).await?;
        Ok(Way {
            shared,
            options: options.clone(),
        })
    }

    /// The answer to `request`, tried again as far as `repeat` allows until
    /// the request timeout has passed for all tries together. With a single
    /// endpoint it is tried once.
    ///
    /// A request that may be repeated goes to one member after the other, on
    /// connections of their own, whenever none has answered for a while; the
    /// first answer counts. The tries before go on meanwhile, as etcd may
    /// only be slow.
    pub(crate) fn ask<T, R>(
        &self,
        repeat: Repeat,
        request: impl Fn(Client) -> R,
    ) -> impl Future<Output = Result<T, Error>>
    where
        R: Future<Output = Result<T, etcd_client::Error>>,
    {
        self.ask_over(&self.requests, repeat, request)
    }

    async fn ask_over<T, R>(
        &self,
        way: &Way,
        repeat: Repeat,
        request: impl Fn(Client) -> R,
    ) -> Result<T, Error>
    where
        R: Future<Output = Result<T, etcd_client::Error>>,
    {
        let several = self.endpoints.len() > 1;
        let tries = Tries {
            shared: self.endpoints.len().saturating_sub(1),
            members: if several {
                self.endpoints.iter()
            } else {
                [].iter()
            },
        };
        let request = &request;
        let asking = |via: Via<'_>| {
            let fresh = match via {
                Via::Shared => None,
                Via::Fresh(member) => Some(String::from(member)),
            };
            async move {
                let client = match fresh {
                    None => way.shared.clone(),
                    Some(member) => Client::connect([member], Some(way.options.clone())).await?,
                };
                request(client).await
            }
        };
        let patience = share(self.timeout, self.endpoints.len().saturating_add(1));
        let answered = persist(&self.timer, patience, repeat, Via::Shared, tries, asking);
        within(&self.timer, self.timeout, answered).await
    }

    /// What `key` holds, or the keys `options` select. A read may always be
    /// repeated.
    pub(crate) async fn get(
        &self,
        key: String,
        options: Option<GetOptions>,
    ) -> Result<GetResponse, Error> {
        self.ask(Repeat::Unanswered, |mut client| {
            let (key, options) = (key.clone(), options.clone());
            async move { client.get(key, options).await }
        })
        .await
    }

    pub(crate) async fn txn(&self, repeat: Repeat, txn: Txn) -> Result<TxnResponse, Error> {
        self.ask(repeat, |mut client| {
            let txn = txn.clone();
            async move { client.txn(txn).await }
        })
        .await
    }

    /// Opens a watch, which etcd forgets with its stream, so opening may be
    /// repeated. The watch ends once its member has been without a leader
    /// for a few election timeouts.
    ///
    /// It reads `key` first: etcd does not refuse a watch asked for with an
    /// expired token but cancels it, while it refuses the read, and the
    /// client then logs in again. With several members the read and the watch
    /// may go to different ones, and the watch still be cancelled. Whoever
    /// keeps it then watches anew.
    pub(crate) async fn watch(
        &self,
        key: String,
        options: WatchOptions,
    ) -> Result<WatchStream, Error> {
        self.ask_over(&self.watches, Repeat::Opening, |mut client| {
            let (key, options) = (key.clone(), options.clone());
            async move {
                let read = GetOptions::new().with_count_only();
                client.get(key.clone(), Some(read)).await?;
                client.watch(key, Some(options)).await
            }
        })
        .await
    }
}

/// How long to wait for an answer before going on to the next of `tries`
/// tries: the last one then has as long to answer as each had alone.
fn share(timeout: Duration, tries: usize) -> Duration {
    timeout / u32::try_from(tries).unwrap_or(u32::MAX).max(1)
}

/// The first answer `attempt` gets, starting with `first` and going on with
/// `tries` as `repeat` allows, and when nothing came for `patience`.
async fn persist<'a, T, R>(
    timer: &Timer,
    patience: Duration,
    repeat: Repeat,
    first: Via<'a>,
    mut tries: Tries<'a>,
    attempt: impl Fn(Via<'a>) -> R,
) -> Result<T, etcd_client::Error>
where
    R: Future<Output = Result<T, etcd_client::Error>>,
{
    let mut running = FuturesUnordered::new();
    running.push(attempt(first));
    loop {
        let next = match timer.timeout(patience, running.next()).await {
            Some(Some(Err(error))) => {
                let unsent = never_connected(&error);
                let again = unsent
                    || match repeat {
                        Repeat::Unsent => false,
                        Repeat::Unanswered => broken(&error),
                        Repeat::Opening => broken(&error) || leaderless(&error),
                    };
                if !again {
                    return Err(error);
                }
                let next = tries.next(unsent);
                if next.is_none() && running.is_empty() {
                    return Err(error);
                }
                #[cfg(feature = "tracing")]
                tracing::warn!(target: "teatro::cluster", %error, "an etcd member failed a request");
                next
            }
            Some(Some(Ok(answer))) => return Ok(answer),
            Some(None) | None => match repeat {
                Repeat::Unsent => None,
                Repeat::Unanswered | Repeat::Opening => tries.next(false),
            },
        };
        running.extend(next.map(&attempt));
    }
}

async fn within<T>(
    timer: &Timer,
    timeout: Duration,
    request: impl Future<Output = Result<T, etcd_client::Error>>,
) -> Result<T, Error> {
    let answer = timer
        .timeout(timeout, request)
        .await
        .ok_or(Error::Timeout)
        .and_then(|answer| answer.map_err(Error::Etcd));
    #[cfg(feature = "tracing")]
    if let Err(error) = &answer {
        tracing::warn!(target: "teatro::cluster", %error, "etcd request failed");
    }
    answer
}

/// Whether the connection failed under the request, which etcd may have
/// carried out. An error etcd answered with has no source.
fn broken(error: &etcd_client::Error) -> bool {
    matches!(error, etcd_client::Error::GRpcStatus(status) if status.source().is_some())
}

/// Whether the request failed because connecting to a member did, so that it
/// was never sent.
fn never_connected(error: &etcd_client::Error) -> bool {
    let etcd_client::Error::GRpcStatus(status) = error else {
        return false;
    };
    core::iter::successors(status.source(), |&error| error.source())
        .any(|error| error.downcast_ref::<tonic::ConnectError>().is_some())
}

/// Whether the member refused the request because it has no leader.
fn leaderless(error: &etcd_client::Error) -> bool {
    matches!(error, etcd_client::Error::GRpcStatus(status) if status.message() == NO_LEADER)
}

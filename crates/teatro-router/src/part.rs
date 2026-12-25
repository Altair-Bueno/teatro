//! The borders as fields of a silo written with [`silo!`](teatro_silo::silo!):
//! [`Sessions`] for a silo that serves outside peers, [`Border`] for a silo on
//! one thread, such as an [edge](crate::local).
//!
//! The silo routes `AuthenticateApi` of [`authenticate`](crate::authenticate)
//! and `AuthorizeApi` of [`authorize`](crate::authorize) for its border to plugs
//! of its own. The plug for JSON Web Tokens also reads the time of day from the
//! silo, to tell an expired token.
//!
//! ```
//! use std::sync::Arc;
//! use std::time::{Duration, SystemTime};
//! use teatro_silo::part::Pinned;
//! use teatro::time::Clock;
//! use teatro_router::authenticate::AuthenticateApi;
//! use teatro_router::authorize::{AuthorizeApi, GrantsFromSubject};
//! use teatro_router::border::{Exports, RouterConfig, SessionsApi};
//! use teatro_router::part::Sessions;
//! use teatro_router_jsonwebtoken::{TokenAuthenticator, TokenAuthenticatorConfig};
//! use teatro_silo::part::SiloOf;
//! use teatro_tokio::{Tokio, TokioChannels};
//!
//! /// Names the border.
//! pub struct Home;
//!
//! teatro_silo::silo! {
//!     struct Node on Tokio {
//!         authenticate: pinned AuthenticateApi<Home> => TokenAuthenticator<Home>,
//!         authorize: pinned AuthorizeApi<Home> => GrantsFromSubject<Home>,
//!         sessions: hosted SessionsApi<TokioChannels, Home> by Sessions<SiloOf<Node>, Home>,
//!     }
//! }
//!
//! impl Clock for SiloOf<Node> {
//!     type Instant = Duration;
//!     fn now(&self) -> Duration {
//!         SystemTime::UNIX_EPOCH.elapsed().unwrap_or_default()
//!     }
//! }
//!
//! # #[tokio::main(flavor = "current_thread")]
//! # async fn main() -> Result<(), Box<dyn std::error::Error>> {
//! let exports = Arc::new(Exports::<SiloOf<Node>>::new());
//! let tokens = TokenAuthenticatorConfig::builder()
//!     .keys(Vec::new())
//!     .issuers(Vec::new())
//!     .audiences(Vec::new())
//!     .build();
//! let node = Node {
//!     authenticate: Pinned::new(TokenAuthenticator::new(tokens)),
//!     authorize: Pinned::new(GrantsFromSubject::new()),
//!     sessions: Sessions::new(RouterConfig::default(), &exports),
//! };
//! let _running = node.start(Tokio::current()?)?;
//! # Ok(())
//! # }
//! ```

use alloc::sync::Arc;
use core::convert::Infallible;
use core::marker::PhantomData;

use derive_where::derive_where;
use teatro_silo::Boot;
use teatro_silo::Channels;
use teatro_silo::Flavor;
use teatro_silo::Host;
use teatro_silo::HostConfig;
use teatro_silo::Route;
use teatro_silo::SharedRoute;
use teatro_silo::Silo;
use teatro_silo::SpawnLocal;
use teatro_silo::part::Part;

use crate::authenticate::AuthenticateApi;
use crate::authorize::AuthorizeApi;
use crate::config::LocalBorderConfig;
use crate::config::RouterConfig;
use crate::exports::Answer;
use crate::exports::ChannelsOf;
use crate::exports::Exports;
use crate::local::LocalBorderApi;
use crate::local::LocalExports;
use crate::local::pin_border;
use crate::session::Report;
use crate::session::SessionsApi;
use crate::session::pin_sessions;

/// The sessions of the border `B` of the silo `S`, for a `hosted` field:
/// opened as [`pin_sessions`] does, which says what to watch out for.
#[derive_where(Debug, Clone)]
pub struct Sessions<S: Silo, B> {
    config: RouterConfig,
    hosted: HostConfig,
    exports: Arc<Exports<S>>,
    border: PhantomData<fn() -> B>,
}

impl<S: Silo, B> Sessions<S, B> {
    /// Proxy what `exports` lists, with the default mailboxes.
    #[must_use]
    pub fn new(config: RouterConfig, exports: &Arc<Exports<S>>) -> Self {
        Self {
            config,
            hosted: HostConfig::default(),
            exports: Arc::clone(exports),
            border: PhantomData,
        }
    }

    /// The same with the mailboxes of `hosted`.
    #[must_use]
    pub const fn with(mut self, hosted: HostConfig) -> Self {
        self.hosted = hosted;
        self
    }
}

impl<S, B: 'static, F: Flavor> Part<S, F> for Sessions<S, B>
where
    S: crate::front::Border<B> + SharedRoute<SessionsApi<ChannelsOf<S>, B>>,
    <ChannelsOf<S> as Channels>::Sender<Answer>: Send + Sync,
    <ChannelsOf<S> as Channels>::Sender<Report<ChannelsOf<S>>>: Send + Sync,
    <ChannelsOf<S> as Channels>::Receiver<Report<ChannelsOf<S>>>: Send + Sync,
    <ChannelsOf<S> as Channels>::Sender<Infallible>: Send + Sync,
    <ChannelsOf<S> as Channels>::Receiver<Infallible>: Send,
{
    type Grain = ();
    type Hosted = Host<SessionsApi<ChannelsOf<S>, B>, S>;

    fn open(self, boot: &mut Boot<S>) -> Self::Hosted {
        pin_sessions::<B, S>(boot, self.hosted, self.config, &self.exports)
    }
}

/// The [`LocalBorder`](crate::local::LocalBorder) of the border `B` of the silo
/// `S`, for a `hosted` field: opened as [`pin_border`] does.
#[derive_where(Debug)]
pub struct Border<S: Silo, B> {
    config: LocalBorderConfig,
    hosted: HostConfig,
    exports: LocalExports<S>,
    of: PhantomData<fn() -> B>,
}

impl<S: Silo, B> Border<S, B> {
    /// Let through what `exports` lists, with the default settings.
    #[must_use]
    pub fn new(exports: LocalExports<S>) -> Self {
        Self {
            config: LocalBorderConfig::builder().build(),
            hosted: HostConfig::default(),
            exports,
            of: PhantomData,
        }
    }

    /// The same with the settings of `config`.
    #[must_use]
    pub const fn with(mut self, config: LocalBorderConfig) -> Self {
        self.config = config;
        self
    }

    /// The same with the mailbox of `hosted`.
    #[must_use]
    pub const fn hosted(mut self, hosted: HostConfig) -> Self {
        self.hosted = hosted;
        self
    }
}

impl<S, B: 'static, F: Flavor> Part<S, F> for Border<S, B>
where
    S: Silo<Binding: SpawnLocal> + Route<AuthenticateApi<B>> + Route<AuthorizeApi<B>>,
{
    type Grain = ();
    type Hosted = Host<LocalBorderApi<ChannelsOf<S>, B>, S>;

    fn open(self, boot: &mut Boot<S>) -> Self::Hosted {
        pin_border::<B, S>(boot, self.hosted, self.config, self.exports)
    }
}

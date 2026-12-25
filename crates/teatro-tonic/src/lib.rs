//! gRPC links between teatro silos, on tonic.
//!
//! Use this crate when the silos of a cluster reach each other over a
//! network. A silo also needs a directory, which tells where each grain
//! lives; the example below takes the one of `teatro-etcd`. One silo alone
//! needs neither.
//!
//! # Two silos
//!
//! Each run of this program is one silo. Start it twice, with two addresses,
//! such as `127.0.0.1:7001` and `127.0.0.1:7002`, next to an etcd. The
//! directory gives the lamp to one of them, and both reach it there.
//!
//! ```no_run
//! use core::time::Duration;
//!
//! use bytes::Bytes;
//! use serde::Deserialize;
//! use serde::Serialize;
//! use teatro::LocalDispatch;
//! use teatro::grain::Grain;
//! use teatro::grain::LocalHandle;
//! use teatro::grain::LocalQuery;
//! use teatro::grain::Virtual;
//! use teatro::interface;
//! use teatro::messaging::NoReply;
//! use teatro::placement::Anywhere;
//! use teatro_etcd::EtcdCluster;
//! use teatro_etcd::EtcdConfig;
//! use teatro_postcard::Postcard;
//! use teatro_silo::ClusterConfig;
//! use teatro_silo::DrainConfig;
//! use teatro_silo::part::Stored;
//! use teatro_silo::store::MemoryStores;
//! use teatro_tokio::Tokio;
//! use teatro_tonic::Listener;
//! use teatro_tonic::Peer;
//! use teatro_tonic::TonicConfig;
//! use teatro_tonic::TonicLink;
//! use tokio::runtime::Handle as Runtime;
//!
//! // Messages that cross silos are encoded, so they derive serde's traits.
//! #[interface(
//!     name = "doc.lamp",
//!     version = 1,
//!     key = u8,
//!     placement = Anywhere,
//!     derive(Debug, Clone, Serialize, Deserialize),
//! )]
//! pub trait LampApi {
//!     fn switch(on: bool);
//!     #[query]
//!     fn lit() -> bool;
//! }
//!
//! #[derive(Clone, Default, LocalDispatch)]
//! pub struct Lamp(bool);
//!
//! impl Grain for Lamp {
//!     type Interface = LampApi;
//!     type Error = NoReply;
//! }
//!
//! impl Virtual for Lamp {}
//!
//! impl<C> LocalHandle<Switch, C> for Lamp {
//!     async fn handle(&mut self, Switch { on }: Switch, _: &mut C) -> Result<(), NoReply> {
//!         self.0 = on;
//!         Ok(())
//!     }
//! }
//!
//! impl<C> LocalQuery<Lit, C> for Lamp {
//!     async fn query(&self, _: Lit, _: &mut C) -> Result<bool, NoReply> {
//!         Ok(self.0)
//!     }
//! }
//!
//! // Links over gRPC and a directory in etcd.
//! type Grpc = EtcdCluster<Postcard, Bytes, Peer, TonicLink, Listener>;
//!
//! teatro_silo::silo! {
//!     struct Node on Tokio in Grpc {
//!         lamps: stored LampApi => Lamp in MemoryStores,
//!     }
//! }
//!
//! #[tokio::main]
//! async fn main() -> Result<(), Box<dyn core::error::Error>> {
//!     let address = std::env::args().nth(1).ok_or("give an address")?;
//!     let settings = TonicConfig::builder().bind(address.parse()?).build();
//!     let etcd_config = EtcdConfig::builder()
//!         .endpoints(vec!["http://127.0.0.1:2379".to_owned()])
//!         .build();
//!     let binding = Tokio::new(Runtime::current());
//!     let seed = teatro_tokio::seed().map_err(|error| error.to_string())?;
//!
//!     // Listen first: the address names this silo to the cluster.
//!     let links = teatro_tonic::listen(&settings, seed)?;
//!     let config = ClusterConfig::default();
//!     let cluster =
//!         teatro_etcd::join(links, &binding, Postcard, seed, config, &etcd_config).await?;
//!
//!     let node = Node { cluster, lamps: Stored::new(MemoryStores) };
//!     // Serves the other silos from here on, until it drained.
//!     let running = node.start(binding)?;
//!
//!     let mut lamp = running.client().grain::<LampApi>(1_u8);
//!     lamp.switch(true).await?;
//!
//!     // Stay a member for a while, so that the other silo can join.
//!     tokio::time::sleep(Duration::from_secs(60)).await;
//!     let drained = running.drain(DrainConfig::default()).await;
//!     if !drained.is_clean() {
//!         eprintln!("the drain was not clean: {drained:?}");
//!     }
//!     Ok(())
//! }
//! ```
//!
//! [`MemoryStores`](teatro_silo::MemoryStores) keeps state in one silo, so a
//! grain that moves starts afresh. Share a store to keep it.
//!
//! # The pieces
//!
//! [`listen`] opens the links and their listener with one call. What it returns
//! is a [`Linked`](teatro_silo::cluster::Linked), half of a
//! [`Membership`](teatro_silo::cluster::Membership), and any directory
//! completes it. One by one:
//!
//! - Bind a [`Listener`] first. It tells the silo's own address as a [`Peer`]:
//!   the URI it answers at and a random incarnation, so that peers still
//!   addressing an earlier run of the silo are refused.
//! - Pin a [`TonicLink`] as the links of the silo, and name the silo with that
//!   peer when it joins.
//! - A silo that joins with a `Membership` serves its listener [until it
//!   drained](teatro_silo::lifecycle#tasks-beside-the-silo), and reports its
//!   drains. To do that yourself, spawn [`Listener::serve`] once the silo
//!   started, or [`Listener::serve_local`] when the grains stay on one thread.
//!   Silos of both kinds reach each other.
//! - Clusters using these links carry [`Bytes`](bytes::Bytes) buffers between
//!   peers.
//! - The server also answers the gRPC health service, and
//!   [`Listener::report_drains`] makes it report not serving while the silo
//!   drains. A server that stops waits for the requests still open. When it
//!   runs beside the silo, the drain first ends the watches on the health of
//!   the server and of its link service, so only a client that watches a
//!   service you added through [`Listener::health`] holds up the end of a
//!   drain: until the drain's window ends, or for a response timeout when it
//!   has none. So does a peer that vanished without closing its connection,
//!   until [`keepalive`](TonicConfig::keepalive) finds out.
//! - [`TonicConfig`] sets addresses, sizes and timeouts. How many one-way
//!   messages may be on their way to a peer at once is
//!   [`ClusterConfig::in_flight`](teatro_silo::ClusterConfig::in_flight).
//!
//! # Delivery
//!
//! The link hands each frame to a task that delivers it. Frames are refused
//! for a while after a peer could not be reached. The silo hears how a frame
//! fared once the peer answered, which it does once the grain's mailbox took
//! it, or for a call a little later, as below. A frame is sent again only when
//! connecting to the peer failed, or the peer said it did not take it; one
//! whose connection broke may have arrived.
//! When the peer restarted since the frame was addressed, the silo also
//! forgets that the grain lived there.
//!
//! The answer to a call brings its reply when the server has it within
//! [`TonicConfig::answer_within`] of the call being taken, so that a quick call
//! costs one request. Otherwise the answer is empty, and the reply is a request
//! of its own to the caller's server, as it is when the caller gave up on the
//! request. A reply too large for an answer goes that way too, and fails there.
//! A call another silo sent on for its caller is answered empty. A reply that
//! left in an answer counts as sent once the server has it for tonic to write:
//! nobody confirms that it arrived, not even to a
//! [drain](teatro_silo::Running::drain). A caller whose response was lost
//! hears that there is [no reply](teatro::messaging::CallError::NoReply) within
//! its timeout, and the call is not sent again.
//!
//! The [trace context](teatro::system::link::TraceContext) of a frame
//! travels as `traceparent` metadata of its request.
//!
//! # TLS
//!
//! Needs the feature `tls`. Set `TonicConfig::tls` to a `Tls`: what the
//! server presents and trusts, and what the links trust and present. For
//! mutual TLS, give the server a client CA and the links an identity. Unless
//! [`TonicConfig::advertise`] gives another, the advertised URI then starts
//! with `https://`.
//!
//! By default (`Senders::Certified`) a frame counts as sent by the silo it
//! names only when the client certificate of its connection is valid for the
//! host of that silo's endpoint, by DNS name or IP address. Frames of clients
//! without a certificate are refused. So each silo's certificate must name
//! the host the others reach it at. The certificate binds the host only:
//! silos sharing a host can still send as each other. `Senders::Named` takes
//! the sender's word, as without TLS.
//!
//! # Borders
//!
//! A silo at the border of its cluster serves peers outside it with
//! `Listener::serve_outside` (feature `tls`). Their frames go to a handler
//! and never to the silo's ingress.
//!
//! A border answers a call only once it has its reply, and the link hands
//! that reply to its silo. The link takes nothing but a reply, or that there
//! is none, to the very call it sent: the border may be hostile.
//!
//! - A call takes no place among those `in_flight` bounds. Its request ends
//!   once the message's time to live
//!   ([`Message::TTL`](teatro::grain::Message::TTL)) ran out, or, if it has
//!   none, the silo's
//!   [`response_timeout`](teatro_silo::SiloConfig::response_timeout).
//! - A one-way message keeps its place until it is answered or its time to live
//!   ran out. Without one, a border that never answers keeps its place for
//!   ever, and holds up the messages to that border.
//! - The outcome of a [`call_into`](teatro::messaging::LocalCallInto) goes to
//!   the grain the frame named. Its request has no limit, even with a time to
//!   live, so a border that never answers holds its place.
//! - When a connection breaks, or a status is not the router's, the grain of a
//!   `call_into` hears that there is [no
//!   reply](teatro::messaging::CallError::NoReply), and
//!   [`Silo::undelivered`](teatro_silo::Silo::undelivered) hears of the
//!   message.
//! - A [drain](teatro_silo::Running::drain) waits for the request of a one-way
//!   message or of a `call_into` that is still open, and is [cut
//!   short](teatro_silo::Drained::cut_short) if no answer came in time: if the
//!   silo then stops, the outcome of the `call_into` is lost. An outcome that
//!   arrives while the silo is fenced or draining is sent to the grain again.
//! - Only the silo that made a call can take its reply this way. A silo outside
//!   must call a border itself: a call that another silo of its cluster sent on
//!   to the border may run, and its caller hears that it has no reply.
//! - Whether a call [was refused](teatro::messaging::CallError::Refused), and
//!   so never ran, is the word of the grain's host. A border that says so of a
//!   call that ran has its caller make it again.
//! - A reply from a border is input from outside the cluster. Decoding the
//!   reply types sent through one must not panic, whatever the bytes, and a
//!   type that holds itself needs a limit to how deep it may nest.
//!
//! # Features
//!
//! - `tls`: TLS between silos, and serving peers outside the cluster.
//! - `tracing`: spans through the `tracing` crate.

#![expect(
    clippy::redundant_pub_crate,
    reason = "rustc's unreachable_pub asks for pub(crate) on crate-internal items"
)]

#[cfg(feature = "tls")]
extern crate alloc;

mod config;
mod link;
mod membership;
#[cfg(feature = "tls")]
mod outside;
mod server;
mod wire;

#[expect(
    clippy::pedantic,
    clippy::nursery,
    clippy::std_instead_of_core,
    clippy::clone_on_ref_ptr,
    clippy::as_conversions,
    unnameable_types,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    unreachable_pub,
    unused_qualifications,
    reason = "generated by tonic"
)]
mod proto {
    tonic::include_proto!("teatro.link.v1");
}

#[cfg(feature = "tls")]
pub use config::Senders;
#[cfg(feature = "tls")]
pub use config::Tls;
pub use config::TonicConfig;
pub use link::TonicLink;
pub use membership::listen;
#[cfg(feature = "tls")]
pub use outside::ClientCertificates;
#[cfg(feature = "tls")]
pub use outside::NotTaken;
#[cfg(feature = "tls")]
pub use outside::Outside;
#[cfg(feature = "tls")]
pub use outside::OutsideConfig;
pub use server::Listener;
pub use server::ServeError;
pub use wire::Peer;

//! Run one grain's turns against a scripted context.
//!
//! A [`Stage`] holds a grain and runs one turn per message. Before a turn
//! runs, the test says what the grain is expected to ask of its context, in
//! order, and what each request gets back; anything else fails the test.
//!
//! ```ignore
//! let mut stage = Stage::<Installation>::new(InstallationId(1));
//! stage
//!     .on(SetDevicePower { device: DeviceId(9), power: Power::On })
//!     .sends(&GrainId::<DeviceApi>::new(DeviceId(9)), SetPower { power: Power::On })
//!     .replies(())
//!     .run();
//! ```
//!
//! # Pinning the wire
//!
//! A message is known on the wire by the hash of its name and an interface
//! by the hash of its name and of the interfaces it is generic over, so
//! renaming one, or the module of a private interface, leaves silos of
//! another version unable to recognise it, and changing the type, order or
//! number of a field leaves them reading other bytes. Nothing fails until
//! the versions meet. [`WireCatalog`] and [`Encodings`] write both as text
//! that a snapshot of the [`insta`](https://insta.rs) crate keeps in the
//! repository, so that the change fails a test with a readable diff:
//!
//! ```ignore
//! #[test]
//! fn the_wire_keeps_its_identity() {
//!     insta::assert_snapshot!(
//!         WireCatalog::new()
//!             .interface::<InstallationApi>()
//!             .interface::<DeviceApi>()
//!             .render()
//!     );
//! }
//!
//! #[test]
//! fn the_wire_keeps_its_encoding() {
//!     let encodings = Encodings::new(CodecCheck::builder().codec(Postcard).build())
//!         .sample("set power", &SetPower { power: Power::On });
//!     insta::assert_snapshot!(encodings.render());
//! }
//! ```
//!
//! The crate that runs them needs `insta` as a dev-dependency. The first run
//! writes `*.snap.new` files; `cargo insta review` accepts them, or
//! `INSTA_UPDATE=always cargo test` writes the snapshots outright, and the
//! `.snap` files are committed. A deliberate change is accepted the same
//! way, in the commit that makes it. With `CI` set, or `INSTA_UPDATE=no`, a
//! missing or changed snapshot only fails the test.

#![no_std]
#![expect(
    clippy::redundant_pub_crate,
    reason = "rustc's unreachable_pub asks for pub(crate) on crate-internal items"
)]

extern crate alloc;

mod context;
mod expect;
mod host;
mod script;
mod snapshot;
mod stage;
mod wire;

pub use context::StageCx;
pub use script::Due;
pub use script::Effect;
pub use script::Kind;
pub use snapshot::Encodings;
pub use snapshot::WireCatalog;
pub use stage::Drive;
pub use stage::Fired;
pub use stage::Local;
pub use stage::Ran;
pub use stage::Shared;
pub use stage::Slot;
pub use stage::Stage;
pub use stage::Turn;
pub use wire::Carries;
pub use wire::CarriesMail;
pub use wire::CarriesRequest;
pub use wire::CodecCheck;
pub use wire::CodecPlacement;
pub use wire::Unchecked;

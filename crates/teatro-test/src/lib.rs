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
mod stage;
mod wire;

pub use context::StageCx;
pub use script::Due;
pub use script::Effect;
pub use script::Kind;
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

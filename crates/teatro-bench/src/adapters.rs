//! [`Channels`](teatro_silo::Channels) over third-party channel crates.
//!
//! None of them has a reservation that gives its room back when dropped, so
//! [`Emulated`] builds one from a second queue holding a token per free slot.

mod async_channel;
mod emulated;
mod loole;
mod rechanneled;

pub use self::async_channel::AsyncChannel;
pub use self::emulated::Backend;
pub use self::emulated::Emulated;
pub use self::emulated::Permit;
pub use self::emulated::Receiver;
pub use self::emulated::Sender;
pub use self::loole::Loole;
pub use self::rechanneled::Rechanneled;

use alloc::format;
use alloc::string::String;
use alloc::vec::Vec;
use core::fmt;
use core::fmt::Write as _;

use teatro_core::InterfaceId;
use teatro_core::runtime::Catalog;
use teatro_core::runtime::Codec;
use teatro_core::runtime::Encode;
use teatro_core::runtime::Fingerprint;
use teatro_core::runtime::MessageInfo;
use teatro_core::runtime::Reach;

use crate::wire::CodecCheck;

/// The wire identity of a set of interfaces, as text a snapshot file keeps:
/// each interface with its fingerprint and version, and each of its messages
/// with its fingerprint, its kind and its name. A rename of an interface or
/// a message, or a change of what a message is, changes the text.
///
/// Interfaces and messages are listed sorted by name, so the text does not
/// change with the order they are declared or registered in.
///
/// ```ignore
/// let wire = WireCatalog::new()
///     .interface::<InstallationApi>()
///     .interface::<DeviceApi>()
///     .render();
/// insta::assert_snapshot!(wire);
/// ```
///
/// A test that fails prints the difference. Whoever means the change runs
/// `cargo insta review`, or the tests with `INSTA_UPDATE=always`, and
/// commits the snapshot file; CI sets `CI` or `INSTA_UPDATE=no`, and then a
/// missing or changed snapshot only fails.
#[derive(Debug, Clone, Default)]
pub struct WireCatalog {
    interfaces: Vec<Listed>,
}

#[derive(Debug, Clone)]
struct Listed {
    id: InterfaceId,
    fingerprint: Fingerprint,
    messages: &'static [MessageInfo],
}

impl WireCatalog {
    /// A catalog of no interfaces.
    #[must_use]
    pub const fn new() -> Self {
        Self {
            interfaces: Vec::new(),
        }
    }

    /// List interface `I` and its messages.
    #[must_use]
    pub fn interface<I: Catalog>(mut self) -> Self {
        self.interfaces.push(Listed {
            id: InterfaceId::of::<I>(),
            fingerprint: Fingerprint::interface::<I>(),
            messages: I::MESSAGES,
        });
        self
    }

    /// The text of the catalog.
    #[must_use]
    pub fn render(&self) -> String {
        let mut interfaces: Vec<(String, &Listed)> = self
            .interfaces
            .iter()
            .map(|listed| (named(&listed.id), listed))
            .collect();
        interfaces.sort_by_key(|(name, listed)| (name.clone(), listed.fingerprint.get()));
        let mut text = String::new();
        for (name, listed) in interfaces {
            let _ = writeln!(
                text,
                "{name} v{} {}",
                listed.id.version(),
                hex(listed.fingerprint.get())
            );
            let mut messages: Vec<&MessageInfo> = listed.messages.iter().collect();
            messages.sort_by_key(|message| (message.name(), message.fingerprint().get()));
            for message in messages {
                let _ = writeln!(
                    text,
                    "  {} {:<7} {}",
                    hex(message.fingerprint().get()),
                    kind(message),
                    message.name()
                );
            }
        }
        text
    }
}

impl fmt::Display for WireCatalog {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.render())
    }
}

fn hex(hash: u64) -> String {
    format!("{hash:016x}")
}

fn named(id: &InterfaceId) -> String {
    let mut name = String::from(id.name());
    if let Some((first, rest)) = id.params().split_first() {
        name.push('<');
        name.push_str(&named(first));
        for param in rest {
            name.push(',');
            name.push_str(&named(param));
        }
        name.push('>');
    }
    name
}

fn kind(message: &MessageInfo) -> &'static str {
    match message.reach() {
        Reach::SiloOnly => "on-silo",
        Reach::Outcome => "outcome",
        Reach::Request if message.read() => "query",
        Reach::Request if message.replies() => "request",
        Reach::Request => "one-way",
    }
}

/// The bytes a codec writes for sample values, as text a snapshot file
/// keeps: one line per sample, its label and its encoding in hex.
///
/// A fingerprint is a hash of names only; a change of a field's type, order
/// or number changes the bytes that follow it and nothing else, so a silo
/// running the other version decodes something else or fails. Sample
/// every message and reply a silo sends with a value that sets every field
/// to something different.
///
/// ```ignore
/// let encodings = Encodings::new(CodecCheck::builder().codec(Postcard).build())
///     .sample("set power on", &SetDevicePower { device: DeviceId(9), power: Power::On })
///     .sample("power", &Some(Power::Off));
/// insta::assert_snapshot!(encodings.render());
/// ```
///
/// The bytes of a sample that cannot be encoded within the frame limit are
/// replaced by why, so the snapshot shows it.
///
/// Codecs that write field names, such as JSON, see a renamed field in the
/// text; a positional codec, as postcard is, does not, so a field renamed
/// where the types stay put is no wire change for it.
#[derive(Debug, Clone)]
pub struct Encodings<D> {
    check: CodecCheck<D>,
    samples: Vec<(String, Result<Vec<u8>, String>)>,
}

impl<D: Codec<Error: fmt::Debug>> Encodings<D> {
    /// No samples yet, to encode with the codec of `check` within its frame
    /// limit.
    #[must_use]
    pub const fn new(check: CodecCheck<D>) -> Self {
        Self {
            check,
            samples: Vec::new(),
        }
    }

    /// Encode `value` and list it as `label`.
    #[must_use]
    pub fn sample<T: ?Sized>(mut self, label: &str, value: &T) -> Self
    where
        D: Encode<T>,
    {
        let bytes = self.check.encode("the sample", label, |buf| {
            self.check.codec.encode(value, buf)
        });
        self.samples.push((String::from(label), bytes));
        self
    }

    /// The text of the samples, in the order they were added.
    #[must_use]
    pub fn render(&self) -> String {
        let mut text = String::new();
        for (label, bytes) in &self.samples {
            let _ = match bytes {
                Ok(bytes) if bytes.is_empty() => writeln!(text, "{label}: (empty)"),
                Ok(bytes) => {
                    let _ = write!(text, "{label}: ");
                    for byte in bytes {
                        let _ = write!(text, "{byte:02x}");
                    }
                    writeln!(text)
                }
                Err(why) => writeln!(text, "{label}: {why}"),
            };
        }
        text
    }
}

impl<D: Codec<Error: fmt::Debug>> fmt::Display for Encodings<D> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.render())
    }
}

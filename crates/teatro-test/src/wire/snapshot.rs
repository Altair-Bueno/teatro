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

use super::CodecCheck;

/// The wire identity of a set of interfaces, as text a snapshot keeps: each
/// interface with its version and fingerprint, and each of its messages with
/// its fingerprint, kind and name, sorted by name. See
/// [pinning the wire](crate::wire#pinning-the-wire).
///
/// ```no_run
/// # use teatro::interface;
/// # use teatro::placement::Anywhere;
/// use teatro_test::wire::WireCatalog;
/// # #[interface(name = "doc.lamp", version = 1, key = u8, placement = Anywhere)]
/// # trait LampApi {
/// #     fn switch(on: bool);
/// # }
///
/// insta::assert_snapshot!(WireCatalog::new().interface::<LampApi>().render());
/// ```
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

/// The bytes a codec writes for sample values, as text a snapshot keeps: one
/// line per sample, its label and its encoding in hex. A sample that cannot be
/// encoded within the frame limit shows why instead. See
/// [pinning the wire](crate::wire#pinning-the-wire).
///
/// A codec that writes field names, such as JSON, shows a renamed field. A
/// positional codec, such as postcard, does not.
///
/// ```
/// use teatro_postcard::Postcard;
/// use teatro_test::wire::CodecCheck;
/// use teatro_test::wire::Encodings;
///
/// let check = CodecCheck::builder().codec(Postcard).build();
/// let encodings = Encodings::new(check).sample("on", &true);
/// assert_eq!(encodings.render(), "on: 01\n");
/// ```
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

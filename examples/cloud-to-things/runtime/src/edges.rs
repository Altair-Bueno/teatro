//! The edges a cloud is told of.

use alloc::borrow::ToOwned as _;
use alloc::collections::BTreeMap;
use alloc::format;
use alloc::string::String;
use alloc::vec::Vec;
use core::future::Future;
use core::str::FromStr;

use cloud_to_things_api::DeviceId;
use cloud_to_things_api::InstallationId;

/// One edge: its name, where the cloud reaches it, and its devices.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct EdgeSpec {
    /// The name in the identity of the edge's certificate.
    pub name: String,
    /// The `https` URI of the edge's border.
    pub address: String,
    /// Its devices, and the installation each belongs to.
    pub devices: Vec<(DeviceId, InstallationId)>,
}

/// Written as `NAME,URI,DEVICE...`, a device as `NUMBER` or
/// `NUMBER@INSTALLATION`, in installation 1 when it names none:
/// `edge-1,https://127.0.0.1:7101,1,2@3`.
impl FromStr for EdgeSpec {
    type Err = String;

    fn from_str(written: &str) -> Result<Self, String> {
        let mut parts = written.split(',');
        let (Some(name), Some(address)) = (parts.next(), parts.next()) else {
            return Err("an edge is written NAME,URI,DEVICE...".to_owned());
        };
        let number = |text: &str| {
            text.parse::<u64>()
                .map_err(|error| format!("{text:?} is no number: {error}"))
        };
        let devices = parts
            .map(|device| {
                let (device, installation) = device.split_once('@').unwrap_or((device, "1"));
                Ok((
                    DeviceId(number(device)?),
                    InstallationId(number(installation)?),
                ))
            })
            .collect::<Result<Vec<_>, String>>()?;
        Self::new(name, address, devices)
    }
}

impl EdgeSpec {
    /// The edge `name` at `address`, with `devices`.
    ///
    /// # Errors
    ///
    /// When [`check_name`] refuses the name, the address is no `https` URI or
    /// there is no device.
    pub fn new(
        name: &str,
        address: &str,
        devices: Vec<(DeviceId, InstallationId)>,
    ) -> Result<Self, String> {
        check_name(name)?;
        if !address.starts_with("https://") {
            return Err(format!("{address:?} is no https URI"));
        }
        if devices.is_empty() {
            return Err("an edge needs a device".to_owned());
        }
        Ok(Self {
            name: name.to_owned(),
            address: address.to_owned(),
            devices,
        })
    }
}

/// Whether `edge` can be had beside `others`: the one check of a silo, as it
/// starts and as it runs.
fn check<'a>(
    others: impl IntoIterator<Item = &'a EdgeSpec>,
    edge: &EdgeSpec,
) -> Result<(), String> {
    for other in others {
        if other.name == edge.name {
            return Err(format!(
                "the edge {} is given twice, at {} and at {}",
                edge.name, other.address, edge.address
            ));
        }
        let held = |(device, _): &&(DeviceId, InstallationId)| {
            other.devices.iter().any(|(held, _)| held == device)
        };
        if let Some((device, _)) = edge.devices.iter().find(held) {
            return Err(format!(
                "device {} is both {}'s and {}'s",
                device.0, other.name, edge.name
            ));
        }
    }
    Ok(())
}

/// The names of the files of a directory of certificates that are no edge's.
const TAKEN: [&str; 2] = ["ca", "cloud"];

/// Whether an edge can be called `name`, which names its certificate's files
/// too.
///
/// # Errors
///
/// When it is empty, holds anything but ASCII letters, digits, `-` and `_`,
/// or is `ca` or `cloud`.
pub fn check_name(name: &str) -> Result<(), String> {
    let plain = |c: char| c.is_ascii_alphanumeric() || c == '-' || c == '_';
    if name.is_empty() {
        Err("an edge needs a name".to_owned())
    } else if !name.chars().all(plain) {
        Err(format!(
            "an edge's name is letters, digits, - and _, not {name:?}"
        ))
    } else if TAKEN.iter().any(|taken| name.eq_ignore_ascii_case(taken)) {
        Err(format!("no edge can be called {name}: that file is taken"))
    } else {
        Ok(())
    }
}

/// The edges a cloud silo means to have, by name: each known, or removed. The
/// silo records an edge here before it changes anything else, and derives its
/// tables from the whole record, so that any later change completes one that
/// failed half way.
#[derive(Debug, Clone, Default)]
pub struct Intended(BTreeMap<String, Option<EdgeSpec>>);

impl Intended {
    /// The edges a silo starts with.
    ///
    /// # Errors
    ///
    /// When a name is given twice, or [`set`](Self::set) refuses an edge.
    pub fn of(edges: impl IntoIterator<Item = EdgeSpec>) -> Result<Self, String> {
        edges
            .into_iter()
            .try_fold(Self::default(), |mut intended, edge| {
                check(intended.known(), &edge)?;
                intended.set(edge)?;
                Ok(intended)
            })
    }

    /// Record `edge`, in place of the one of its name if there is one.
    ///
    /// # Errors
    ///
    /// When another edge holds one of its devices.
    pub fn set(&mut self, edge: EdgeSpec) -> Result<(), String> {
        let others = || self.known().filter(|known| known.name != edge.name);
        check(others(), &edge)?;
        self.0.insert(edge.name.clone(), Some(edge));
        Ok(())
    }

    /// Record that the edge `name` is removed. Saying so again is no error.
    ///
    /// # Errors
    ///
    /// When no edge of that name was ever recorded.
    pub fn remove(&mut self, name: &str) -> Result<(), String> {
        match self.0.get_mut(name) {
            Some(edge) => {
                *edge = None;
                Ok(())
            }
            None => Err(format!("this silo knows no edge {name}")),
        }
    }

    /// The edges there are.
    pub fn known(&self) -> impl Iterator<Item = &EdgeSpec> {
        self.0.values().flatten()
    }

    /// The names of the edges removed.
    pub fn removed(&self) -> impl Iterator<Item = &str> {
        self.0
            .iter()
            .filter(|(_, edge)| edge.is_none())
            .map(|(name, _)| name.as_str())
    }
}

/// A cloud silo that can be told of its edges while it runs.
pub trait Edges {
    /// Add `edge`, or replace the one of its name, with what its certificate
    /// may do, on this silo alone. Tells what else there is to know, or why it
    /// failed and whether it was recorded.
    fn set_edge(&mut self, edge: EdgeSpec) -> impl Future<Output = Result<String, String>>;

    /// Remove the edge `name` and let its certificate in no more, on this
    /// silo alone. Tells what else there is to know.
    fn remove_edge(&mut self, name: &str) -> impl Future<Output = Result<String, String>>;
}

#[cfg(test)]
mod tests {
    #![expect(clippy::unwrap_used, reason = "tests fail loudly")]

    use alloc::vec;

    use super::*;

    fn edge(written: &str) -> EdgeSpec {
        written.parse().unwrap()
    }

    #[test]
    fn a_name_is_letters_digits_and_dashes_and_neither_of_the_two_taken() {
        for name in ["ca", "cloud", "Cloud", "../ca", "a/b", "a.b", "a b", ""] {
            let written =
                EdgeSpec::new(name, "https://a:1", vec![(DeviceId(1), InstallationId(1))]);
            assert!(written.is_err(), "{name:?}");
        }
        assert!("Edge_1-b,https://a:1,1".parse::<EdgeSpec>().is_ok());
    }

    #[test]
    fn a_name_given_twice_or_a_device_of_two_is_refused_naming_both() {
        let twice = [edge("a,https://a:1,1"), edge("a,https://b:1,2")];
        let told = Intended::of(twice).unwrap_err();
        assert!(
            told.contains("https://a:1") && told.contains("https://b:1"),
            "{told}"
        );

        let shared = [edge("north,https://a:1,1"), edge("south,https://b:1,1")];
        let told = Intended::of(shared).unwrap_err();
        assert!(told.contains("north") && told.contains("south"), "{told}");

        let mut intended = Intended::of([edge("north,https://a:1,1")]).unwrap();
        let told = intended.set(edge("south,https://b:1,1")).unwrap_err();
        assert!(told.contains("north") && told.contains("south"), "{told}");
        assert_eq!(intended.known().count(), 1);
        // Moved: its own devices are not another's.
        assert!(intended.set(edge("north,https://c:1,1")).is_ok());
    }

    #[test]
    fn a_removed_edge_stays_recorded_until_it_is_set_again() {
        let mut intended = Intended::default();
        assert!(intended.remove("a").is_err());
        intended.set(edge("a,https://a:1,1")).unwrap();
        for _again in 0..2 {
            assert!(intended.remove("a").is_ok());
            assert_eq!(intended.known().count(), 0);
            assert_eq!(intended.removed().collect::<Vec<_>>(), ["a"]);
        }
        intended.set(edge("a,https://a:1,1")).unwrap();
        assert_eq!(intended.removed().count(), 0);
    }
}

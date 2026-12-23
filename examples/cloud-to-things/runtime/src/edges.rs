//! The edges a cloud is told of.

use alloc::borrow::ToOwned as _;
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
    /// When the name is empty, the address is no `https` URI or there is no
    /// device.
    pub fn new(
        name: &str,
        address: &str,
        devices: Vec<(DeviceId, InstallationId)>,
    ) -> Result<Self, String> {
        if name.is_empty() {
            return Err("an edge needs a name".to_owned());
        }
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

/// A cloud silo that can be told of its edges while it runs.
pub trait Edges {
    /// Add `edge`, or replace the one of its name, with what its certificate
    /// may do, on this silo alone. Tells what else there is to know.
    fn set_edge(&mut self, edge: EdgeSpec) -> impl Future<Output = Result<String, String>>;

    /// Remove the edge `name` and let its certificate in no more, on this
    /// silo alone. Tells what else there is to know.
    fn remove_edge(&mut self, name: &str) -> impl Future<Output = Result<String, String>>;
}

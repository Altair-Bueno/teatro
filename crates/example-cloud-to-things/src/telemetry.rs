//! What devices measure, and the topic they publish it on.

use serde::Deserialize;
use serde::Serialize;
use teatro::system::Topic;

use crate::api::DeviceId;

/// A temperature measured by a device.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct Reading {
    /// Grows with every reading of the device. Topics do not keep the order
    /// of their items, so subscribers compare it to tell the latest one.
    pub revision: u64,
    /// The temperature, in degrees Celsius.
    pub celsius: i8,
}

/// Readings of every device, one stream per device.
#[derive(Debug)]
pub enum Telemetry {}

impl Topic for Telemetry {
    const NAMESPACE: &'static str = "devices/telemetry";
    type Key = DeviceId;
    type Item = Reading;
}

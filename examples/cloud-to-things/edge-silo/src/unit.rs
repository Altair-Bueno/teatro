//! A simulated HVAC unit, so that edge silos run without hardware.

use core::future::Future;
use core::future::ready;

use cloud_to_things_api::Power;
use cloud_to_things_edge::device;
use cloud_to_things_edge::device::POWER_REGISTER;
use cloud_to_things_edge::device::TEMPERATURE_REGISTER;
use embedded_hal_async::i2c::ErrorKind;
use embedded_hal_async::i2c::ErrorType;
use embedded_hal_async::i2c::I2c;
use embedded_hal_async::i2c::NoAcknowledgeSource;
use embedded_hal_async::i2c::Operation;
use tokio::sync::mpsc::UnboundedSender;

/// Address the simulated unit answers at on its bus.
pub const ADDRESS: u8 = 0x42;

/// An I2C bus with one unit on it. Every reading of its temperature finds
/// the room a degree warmer while the unit runs, and a degree cooler while
/// it does not, within the limits of the room.
#[derive(Debug)]
pub struct SimulatedUnit {
    power: u8,
    celsius: i8,
    coldest: i8,
    warmest: i8,
    switched: UnboundedSender<Power>,
}

impl SimulatedUnit {
    /// A unit that is off, in a room between `coldest`, where it starts,
    /// and `warmest`. It reports every switch on `switched`.
    #[must_use]
    pub const fn new(coldest: i8, warmest: i8, switched: UnboundedSender<Power>) -> Self {
        Self {
            power: 0,
            celsius: coldest,
            coldest,
            warmest,
            switched,
        }
    }

    fn write(&mut self, register: u8, value: u8) -> Result<(), ErrorKind> {
        if register != POWER_REGISTER {
            return Err(ErrorKind::Other);
        }
        let power = device::power(value).map_err(|_fault| ErrorKind::Other)?;
        self.power = value;
        let _nobody_watches = self.switched.send(power);
        Ok(())
    }

    fn read(&mut self, register: u8) -> Result<u8, ErrorKind> {
        match register {
            POWER_REGISTER => Ok(self.power),
            TEMPERATURE_REGISTER => {
                let step = if self.power == device::register(Power::On) {
                    1
                } else {
                    -1
                };
                self.celsius = self
                    .celsius
                    .saturating_add(step)
                    .clamp(self.coldest, self.warmest);
                Ok(self.celsius.cast_unsigned())
            }
            _ => Err(ErrorKind::Other),
        }
    }

    fn run(&mut self, operations: &mut [Operation<'_>]) -> Result<(), ErrorKind> {
        let mut selected = None;
        for operation in operations {
            match operation {
                Operation::Write([register]) => selected = Some(*register),
                Operation::Write([register, value]) => self.write(*register, *value)?,
                Operation::Read([value]) => {
                    *value = self.read(selected.ok_or(ErrorKind::Other)?)?;
                }
                Operation::Write(_) | Operation::Read(_) => return Err(ErrorKind::Other),
            }
        }
        Ok(())
    }
}

impl ErrorType for SimulatedUnit {
    type Error = ErrorKind;
}

impl I2c for SimulatedUnit {
    fn transaction(
        &mut self,
        address: u8,
        operations: &mut [Operation<'_>],
    ) -> impl Future<Output = Result<(), ErrorKind>> {
        ready(if address == ADDRESS {
            self.run(operations)
        } else {
            Err(ErrorKind::NoAcknowledge(NoAcknowledgeSource::Address))
        })
    }
}

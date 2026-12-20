use teatro::GrainInterface;

use crate::StdChannels;

/// Timers delivering requests `Q` to grains of interface `I`, as the
/// [`teatro_silo::Timers`] grain, stopped through [`StdChannels`].
pub type Timers<I, Q = <I as GrainInterface>::Request> = teatro_silo::Timers<I, Q, StdChannels>;

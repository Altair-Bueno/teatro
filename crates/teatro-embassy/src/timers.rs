use teatro::GrainInterface;

use crate::channel::EmbassyChannels;

/// Timers delivering requests `Q` to grains of interface `I`, as the
/// [`teatro_silo::Timers`] grain, stopped through a channel of
/// [`EmbassyChannels`].
pub type Timers<I, Q = <I as GrainInterface>::Request> =
    teatro_silo::Timers<I, Q, EmbassyChannels<1>>;

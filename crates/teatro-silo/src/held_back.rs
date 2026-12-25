//! What keeps a message back while no silo takes it, and the loss that names
//! it once its time ran out.

use core::time::Duration;

use teatro::GrainInterface;

use crate::binding::Silo;
use crate::cluster::Loss;
use crate::context::Declined;
use crate::host::Resolved;

/// What is known of why no silo took a message yet: a drain, once it is known,
/// decides from then on how long the message waits, but the last answer alone
/// names its loss.
#[derive(Debug, Default, Clone, Copy, PartialEq, Eq)]
pub(crate) struct HeldBack {
    /// Whether a drain is known to have left the grain without a host.
    drained: bool,
    /// How long until the claims of the fenced silo lapse that kept the
    /// message back last, or zero when a drain did; `None` when neither did.
    last: Option<Duration>,
}

/// Why a message for a grain that this silo does not route did not leave.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Unrouted {
    /// The directory named this silo, whose ingress declined it.
    Here(Declined),
    /// The directory knew no silo for the grain because of a drain.
    Draining,
    /// The directory knew no silo for the grain.
    Nowhere,
    /// The directory did not answer.
    Silent,
    /// The directory named this silo, whose ingress never got the message.
    Unasked,
}

/// How long a message that waits for claims to lapse `lapse_in` from now
/// sleeps before it is tried again: `floor` at least, but not beyond what is
/// `left` of its time. `None` once nothing is.
pub(crate) fn rest(lapse_in: Duration, floor: Duration, left: Duration) -> Option<Duration> {
    (!left.is_zero()).then(|| lapse_in.max(floor).min(left))
}

impl HeldBack {
    /// What is known of a message that comes back given up as `loss` if its
    /// time runs out, and that waits for a drain if `drained`.
    pub(crate) const fn known(drained: bool, loss: Loss) -> Self {
        let last = if matches!(loss, Loss::Fenced) {
            Some(Duration::from_nanos(1))
        } else if matches!(loss, Loss::Drained) {
            Some(Duration::ZERO)
        } else {
            None
        };
        Self { drained, last }
    }

    /// Whether a drain is known to have left the grain without a host.
    pub(crate) const fn drained(self) -> bool {
        self.drained
    }

    /// The same, but for the drain, which no longer decides how long the
    /// message waits.
    pub(crate) const fn afresh(self) -> Self {
        Self {
            drained: false,
            last: self.last,
        }
    }

    /// Take note of the answer of the grain's activator, if it gave one.
    pub(crate) fn resolved<I, S, R>(&mut self, answer: Option<&Resolved<I, S, R>>)
    where
        I: GrainInterface,
        S: Silo,
        R: 'static,
    {
        match answer {
            Some(Resolved::Fenced(lapse_in)) => {
                self.last = Some((*lapse_in).max(Duration::from_nanos(1)));
            }
            Some(Resolved::Draining | Resolved::Nowhere) => self.drain(),
            Some(Resolved::OnSilo(..) | Resolved::Remote(_) | Resolved::ByName) => self.clear(),
            None => {}
        }
    }

    /// Some silo may take the message: no fence or drain keeps it back now.
    pub(crate) const fn clear(&mut self) {
        self.last = None;
    }

    /// No silo may take the message because of a drain.
    pub(crate) const fn drain(&mut self) {
        self.drained = true;
        self.last = Some(Duration::ZERO);
    }

    /// How long until the claims of the silo that kept the message back last
    /// lapse, zero for a drain; `None` when no fence or drain did.
    pub(crate) const fn last(self) -> Option<Duration> {
        self.last
    }

    /// The loss of the message if its time runs out now, `otherwise` when no
    /// fence or drain kept it back last.
    pub(crate) fn loss(self, otherwise: Loss) -> Loss {
        self.last.map_or(otherwise, Loss::held_back)
    }

    /// How long a message that did not leave as `why` says waits before the
    /// directory is asked for its grain again.
    ///
    /// # Errors
    ///
    /// The loss of the message when waiting does not help, or when it may have
    /// run.
    pub(crate) fn wait_for(&mut self, why: Unrouted) -> Result<Duration, Loss> {
        match why {
            Unrouted::Here(Declined::Fenced(lapse_in)) => {
                self.drained |= lapse_in.is_zero();
                self.last = Some(lapse_in);
                Ok(lapse_in)
            }
            Unrouted::Here(Declined::Full) => Err(Loss::Full),
            Unrouted::Here(Declined::Busy) => Err(Loss::Refused),
            Unrouted::Here(Declined::Unknown) => Err(Loss::Lost),
            Unrouted::Nowhere if !self.drained => Err(Loss::Unserved),
            Unrouted::Draining | Unrouted::Nowhere => {
                self.drain();
                Ok(Duration::ZERO)
            }
            Unrouted::Silent if self.drained => Ok(Duration::ZERO),
            Unrouted::Silent => Err(self.loss(Loss::Unreachable)),
            Unrouted::Unasked => Err(self.loss(Loss::Refused)),
        }
    }
}

#[cfg(test)]
mod tests {
    use alloc::vec::Vec;
    use core::time::Duration;

    use teatro::system::IngressApi;

    use super::HeldBack;
    use super::Unrouted;
    use super::rest;
    use crate::binding::Capacity;
    use crate::binding::Channels as _;
    use crate::cluster::Loss;
    use crate::cluster::Probe;
    use crate::context::Declined;
    use crate::host::ChannelsOf;
    use crate::host::Resolved;

    const LAPSE: Duration = Duration::from_secs(3);

    /// Every order of at most `length` of `choices`, the empty one included.
    fn orders<T: Copy>(choices: &[T], length: usize) -> Vec<Vec<T>> {
        let mut orders = Vec::from([Vec::new()]);
        let mut shorter = 0;
        for _ in 0..length {
            let longer = orders.len();
            for at in shorter..longer {
                for choice in choices {
                    let mut order = orders[at].clone();
                    order.push(*choice);
                    orders.push(order);
                }
            }
            shorter = longer;
        }
        orders
    }

    /// What an activator answers.
    #[derive(Debug, Clone, Copy, PartialEq, Eq)]
    enum Answer {
        /// The fence, whose claims may have lapsed as it answered.
        Fenced(Duration),
        Draining,
        Nowhere,
        /// An activation, whose mailbox closed.
        OnSilo,
        Remote,
        Silent,
    }

    impl Answer {
        fn resolved(self) -> Option<Resolved<IngressApi<Vec<u8>, u8>, Probe>> {
            Some(match self {
                Self::Fenced(lapse_in) => Resolved::Fenced(lapse_in),
                Self::Draining => Resolved::Draining,
                Self::Nowhere => Resolved::Nowhere,
                Self::OnSilo => {
                    let (mailbox, _) = ChannelsOf::<Probe>::channel(Capacity::ONE);
                    Resolved::OnSilo(mailbox, Duration::ZERO)
                }
                Self::Remote => Resolved::Remote(1),
                Self::Silent => return None,
            })
        }
    }

    /// The loss after `answers`, for a message first given up as `known`.
    fn table(known: Loss, answers: &[Answer]) -> Loss {
        match answers.split_last() {
            None => known,
            Some((Answer::Silent, before)) => table(known, before),
            Some((Answer::Fenced(_), _)) => Loss::Fenced,
            Some((Answer::Draining | Answer::Nowhere, _)) => Loss::Drained,
            Some((Answer::OnSilo | Answer::Remote, _)) => Loss::Refused,
        }
    }

    #[test]
    fn the_last_answer_names_the_loss_after_every_order_of_answers() {
        let answers = [
            Answer::Fenced(LAPSE),
            Answer::Fenced(Duration::ZERO),
            Answer::Draining,
            Answer::Nowhere,
            Answer::OnSilo,
            Answer::Remote,
            Answer::Silent,
        ];
        let begins = [
            (HeldBack::default(), Loss::Refused),
            (HeldBack::known(false, Loss::Unreachable), Loss::Refused),
            (HeldBack::known(false, Loss::Refused), Loss::Refused),
            (HeldBack::known(false, Loss::Full), Loss::Refused),
            (HeldBack::known(false, Loss::Fenced), Loss::Fenced),
            (HeldBack::known(true, Loss::Fenced), Loss::Fenced),
            (HeldBack::known(true, Loss::Drained), Loss::Drained),
            (HeldBack::known(true, Loss::Unreachable), Loss::Refused),
            (HeldBack::known(true, Loss::Refused), Loss::Refused),
            (HeldBack::known(true, Loss::Full), Loss::Refused),
        ];
        for (begin, known) in begins {
            for order in orders(&answers, 5) {
                let mut held = begin;
                for answer in &order {
                    held.resolved(answer.resolved().as_ref());
                }
                let loss = held.loss(Loss::Refused);
                assert_eq!(loss, table(known, &order), "{begin:?}: {order:?}");
                let drain = |answer| matches!(answer, &Answer::Draining | &Answer::Nowhere);
                let drained = begin.drained() || order.iter().any(drain);
                assert_eq!(held.drained(), drained, "{begin:?}: {order:?}");
                assert_eq!(held.afresh().loss(Loss::Refused), loss);
            }
        }
    }

    const HERE_FENCED: Unrouted = Unrouted::Here(Declined::Fenced(LAPSE));
    const HERE_DRAINING: Unrouted = Unrouted::Here(Declined::Fenced(Duration::ZERO));
    const FLOOR: Duration = Duration::from_secs(1);

    /// Give a message that this silo does not route, and that has `left` of its
    /// time, each of `answers` in turn, as [`call_unrouted`] does; `None` is
    /// another silo that holds the grain. Tells how many it heard, how long it
    /// waited, and its loss if it was given up.
    ///
    /// [`call_unrouted`]: crate::delivery::Delivery::call_unrouted
    fn unrouted(answers: &[Option<Unrouted>], left: Duration) -> (usize, Duration, Option<Loss>) {
        let mut held = HeldBack::default();
        let mut waited = Duration::ZERO;
        for (heard, answer) in answers.iter().enumerate() {
            let Some(why) = *answer else {
                held.clear();
                continue;
            };
            let wait = match held.wait_for(why) {
                Ok(wait) => wait,
                Err(loss) => return (heard + 1, waited, Some(loss)),
            };
            waited += rest(wait, FLOOR, left.saturating_sub(waited)).unwrap_or_default();
            if waited == left {
                return (heard + 1, waited, Some(held.loss(Loss::Unreachable)));
            }
        }
        (answers.len(), waited, None)
    }

    /// Whether a drain is known once `answers` came.
    fn drain_known(answers: &[Option<Unrouted>]) -> bool {
        answers
            .iter()
            .any(|answer| matches!(answer, Some(HERE_DRAINING | Unrouted::Draining)))
    }

    /// How long a message waits after the last of `answers`; `None` when it is
    /// given up at once.
    fn waits(answers: &[Option<Unrouted>]) -> Option<Duration> {
        match answers.last()? {
            None => Some(Duration::ZERO),
            Some(HERE_FENCED) => Some(LAPSE),
            Some(HERE_DRAINING | Unrouted::Draining) => Some(FLOOR),
            Some(Unrouted::Nowhere | Unrouted::Silent) if drain_known(answers) => Some(FLOOR),
            Some(_) => None,
        }
    }

    /// The fence or the drain that names the loss after `answers`, if one does.
    fn names(answers: &[Option<Unrouted>]) -> Option<Loss> {
        let (last, before) = answers.split_last()?;
        match last {
            Some(HERE_FENCED) => Some(Loss::Fenced),
            Some(HERE_DRAINING | Unrouted::Draining) => Some(Loss::Drained),
            Some(Unrouted::Nowhere) if drain_known(before) => Some(Loss::Drained),
            Some(Unrouted::Silent | Unrouted::Unasked) => names(before),
            _ => None,
        }
    }

    /// Every order of answers to such a message: it waits only for a fence or a
    /// drain, never past its time, is sent no more once it may have run,
    /// and is given up as the table of losses says. Once a drain is known, it
    /// waits as well while no silo hosts the grain or the directory is silent.
    #[test]
    fn unrouted_messages_wait_only_for_a_fence_or_a_drain() {
        let choices = [
            None,
            Some(HERE_FENCED),
            Some(HERE_DRAINING),
            Some(Unrouted::Draining),
            Some(Unrouted::Nowhere),
            Some(Unrouted::Silent),
            Some(Unrouted::Unasked),
            Some(Unrouted::Here(Declined::Busy)),
            Some(Unrouted::Here(Declined::Full)),
            Some(Unrouted::Here(Declined::Unknown)),
        ];
        for order in orders(&choices, 5) {
            for left in [1, 2, 4, 100].map(Duration::from_secs) {
                let (heard, waited, loss) = unrouted(&order, left);
                let (mut asked, mut before_last) = (Duration::ZERO, Duration::ZERO);
                for answered in 1..=heard {
                    before_last = asked;
                    let wait = waits(&order[..answered]);
                    assert!(wait.is_some() || answered == heard, "{order:?}");
                    asked += wait.unwrap_or_default();
                }
                assert!(before_last < left, "{order:?}: tried after its time");
                assert_eq!(waited, asked.min(left), "{order:?}");
                let answers = &order[..heard];
                let given_up = waits(answers).is_none() || asked >= left;
                let expected = answers.last().filter(|_| given_up).map(|last| match last {
                    Some(Unrouted::Nowhere) if !drain_known(answers) => Loss::Unserved,
                    Some(Unrouted::Here(Declined::Unknown)) => Loss::Lost,
                    Some(Unrouted::Here(Declined::Full)) => Loss::Full,
                    Some(Unrouted::Silent) => names(answers).unwrap_or(Loss::Unreachable),
                    _ => names(answers).unwrap_or(Loss::Refused),
                });
                assert_eq!(loss, expected, "{order:?}");
                assert!(loss.is_some() || heard == order.len(), "{order:?}");
            }
        }
    }
}

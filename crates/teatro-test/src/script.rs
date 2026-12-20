use alloc::boxed::Box;
use alloc::collections::VecDeque;
use alloc::format;
use alloc::string::String;
use alloc::vec::Vec;
use core::any::Any;
use core::fmt;

use teatro_system::ReminderName;

/// What a grain asked of its context during a turn.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Effect {
    kind: Kind,
    interface: &'static str,
    message: &'static str,
    target: String,
}

impl Effect {
    pub(crate) fn new(
        kind: Kind,
        interface: &'static str,
        message: &'static str,
        target: &dyn fmt::Debug,
    ) -> Self {
        Self {
            kind,
            interface,
            message,
            target: format!("{target:?}"),
        }
    }

    pub(crate) const fn set_message(&mut self, message: &'static str) {
        self.message = message;
    }

    /// What kind of request the grain made.
    #[must_use]
    pub const fn kind(&self) -> Kind {
        self.kind
    }

    /// Name of the interface the request went to.
    #[must_use]
    pub const fn interface(&self) -> &'static str {
        self.interface
    }

    /// Name of the message sent.
    #[must_use]
    pub const fn message(&self) -> &'static str {
        self.message
    }

    /// The key of the grain the request went to, as `Debug` prints it.
    #[must_use]
    pub fn target(&self) -> &str {
        &self.target
    }
}

impl fmt::Display for Effect {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            f,
            "{} of `{}` to `{}` {}",
            self.kind, self.message, self.interface, self.target
        )
    }
}

/// The kinds of request a grain makes of its context.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
#[non_exhaustive]
pub enum Kind {
    /// A one-way message, through a messenger.
    Send,
    /// A call whose reply the turn may await, through a caller.
    Call,
    /// A call whose outcome arrives later as a message.
    CallInto,
    /// A subscription to a stream.
    Subscribe,
    /// The end of a subscription to a stream.
    Unsubscribe,
    /// A call to a capability on the grain's silo.
    CallLocal,
    /// A call to the capability that shares the grain's key.
    CallColocated,
    /// A reminder set.
    Remind,
    /// A reminder removed.
    Forget,
}

impl fmt::Display for Kind {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(match self {
            Self::Send => "send",
            Self::Call => "call",
            Self::CallInto => "call into",
            Self::Subscribe => "subscription",
            Self::Unsubscribe => "unsubscription",
            Self::CallLocal => "local call",
            Self::CallColocated => "colocated call",
            Self::Remind => "reminder",
            Self::Forget => "forgetting",
        })
    }
}

type Matches<A> = Box<dyn Fn(&A) -> Result<(), String> + Send>;

type Answer<A, R> = Box<dyn FnOnce(A, &mut Timers) -> R + Send>;

/// One expected request: whether a request matches it, and the answer it
/// gets. `A` is what the grain passed, `R` what it gets back.
struct Rule<A, R> {
    matches: Matches<A>,
    answer: Answer<A, R>,
}

struct Expected {
    description: String,
    rule: Box<dyn Any + Send>,
}

type Filter = Box<dyn Fn(&Effect) -> bool + Send>;

/// The requests a turn is expected to make, in order, and the requests it
/// made that went wrong.
#[derive(Default)]
pub(crate) struct Script {
    expected: VecDeque<Expected>,
    accepts: Vec<Filter>,
    failures: Vec<String>,
    pub(crate) timers: Timers,
}

/// A delivery the runtime makes when it is due: a timer or a reminder of
/// the grain, by name.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum Due {
    /// The timer of this name.
    Timer(&'static str),
    /// The reminder of this name.
    Reminder(ReminderName),
}

impl From<&'static str> for Due {
    fn from(name: &'static str) -> Self {
        Self::Timer(name)
    }
}

impl From<ReminderName> for Due {
    fn from(name: ReminderName) -> Self {
        Self::Reminder(name)
    }
}

impl fmt::Display for Due {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Timer(name) => write!(f, "timer `{name}`"),
            Self::Reminder(name) => write!(f, "reminder {name:?}"),
        }
    }
}

/// The timers and reminders expected turns set, each with the request it
/// delivers.
#[derive(Default)]
pub(crate) struct Timers(Vec<(Due, Box<dyn Any + Send>)>);

impl Timers {
    /// Set `due` to deliver `request`, replacing what it delivered before.
    pub(crate) fn start(&mut self, due: Due, request: Box<dyn Any + Send>) {
        self.forget(due);
        self.0.push((due, request));
    }

    /// Unset `due`.
    pub(crate) fn forget(&mut self, due: Due) {
        self.0.retain(|(set, _)| *set != due);
    }

    /// The request `due` delivers, if it was set.
    pub(crate) fn fire(&mut self, due: Due) -> Option<Box<dyn Any + Send>> {
        let at = self.0.iter().position(|(set, _)| *set == due)?;
        Some(self.0.remove(at).1)
    }
}

impl fmt::Debug for Script {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Script")
            .field("expected", &self.expected.len())
            .field("accepts", &self.accepts.len())
            .field("failures", &self.failures)
            .field("timers", &self.timers.0.len())
            .finish()
    }
}

impl Script {
    pub(crate) fn expect<A: 'static, R: 'static>(
        &mut self,
        description: String,
        matches: impl Fn(&A) -> Result<(), String> + Send + 'static,
        answer: impl FnOnce(A) -> R + Send + 'static,
    ) {
        self.expect_with_timers(description, matches, move |args, _| answer(args));
    }

    /// [`expect`](Self::expect) a request whose answer may set a timer.
    pub(crate) fn expect_with_timers<A: 'static, R: 'static>(
        &mut self,
        description: String,
        matches: impl Fn(&A) -> Result<(), String> + Send + 'static,
        answer: impl FnOnce(A, &mut Timers) -> R + Send + 'static,
    ) {
        let rule: Rule<A, R> = Rule {
            matches: Box::new(matches),
            answer: Box::new(answer),
        };
        self.expected.push_back(Expected {
            description,
            rule: Box::new(rule),
        });
    }

    pub(crate) fn accept(&mut self, filter: impl Fn(&Effect) -> bool + Send + 'static) {
        self.accepts.push(Box::new(filter));
    }

    /// Whether the next expected request is `args`.
    pub(crate) fn next_matches<A: 'static, R: 'static>(&self, args: &A) -> bool {
        self.expected
            .front()
            .and_then(|next| next.rule.downcast_ref::<Rule<A, R>>())
            .is_some_and(|rule| (rule.matches)(args).is_ok())
    }

    /// Answer request `args`: with the next expected request if it matches,
    /// with `accepted` if a catch-all accepts it, or else with `refused`,
    /// recording why.
    pub(crate) fn answer<A: 'static, R: 'static>(
        &mut self,
        effect: &Effect,
        args: A,
        accepted: impl FnOnce(A) -> R,
        refused: impl FnOnce(A) -> R,
    ) -> R {
        let next = self
            .expected
            .front()
            .and_then(|next| next.rule.downcast_ref::<Rule<A, R>>())
            .map(|rule| (rule.matches)(&args));
        match next {
            Some(Ok(())) => {
                if let Some(Ok(rule)) = self
                    .expected
                    .pop_front()
                    .map(|next| next.rule.downcast::<Rule<A, R>>())
                {
                    return (rule.answer)(args, &mut self.timers);
                }
                unreachable!("the next rule was just matched")
            }
            _ if self.accepts.iter().any(|accepts| accepts(effect)) => accepted(args),
            Some(Err(why)) => {
                let expected = self.expected.pop_front().map(|next| next.description);
                self.failures.push(format!(
                    "{effect} did not match {}: {why}",
                    expected.unwrap_or_default()
                ));
                refused(args)
            }
            None => {
                self.failures.push(match self.expected.front() {
                    Some(next) => format!("unexpected {effect}, expected {}", next.description),
                    None => format!("unexpected {effect}"),
                });
                refused(args)
            }
        }
    }

    /// Fail the turn with `failure`.
    pub(crate) fn fail(&mut self, failure: String) {
        self.failures.push(failure);
    }

    /// Everything that went wrong in the turn, including the requests it
    /// was expected to make and did not, and forget the turn.
    pub(crate) fn finish(&mut self) -> Vec<String> {
        let mut failures = core::mem::take(&mut self.failures);
        failures.extend(
            self.expected
                .drain(..)
                .map(|missed| format!("expected {}, which never came", missed.description)),
        );
        self.accepts.clear();
        failures
    }
}

/// `()` as `T`, when `T` is `()`: the answer a catch-all gives a request
/// whose reply carries nothing.
pub(crate) fn unit<T: 'static>() -> Option<T> {
    let unit: Box<dyn Any> = Box::new(());
    unit.downcast().ok().map(|unit| *unit)
}

/// Compare what a grain passed with what the test expected.
pub(crate) fn equal<T: PartialEq + fmt::Debug>(
    what: &str,
    got: &T,
    expected: &T,
) -> Result<(), String> {
    if got == expected {
        Ok(())
    } else {
        Err(format!("{what} was {got:?}, expected {expected:?}"))
    }
}

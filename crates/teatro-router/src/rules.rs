use alloc::vec::Vec;
use core::convert::Infallible;
use core::future::Future;
use core::future::ready;
use core::marker::PhantomData;

use derive_where::derive_where;
use teatro::Dispatch;
use teatro::Grain;
use teatro::LocalDispatch;
use teatro::LocalQuery;
use teatro::Pinned;
use teatro::Query;

use crate::authorize::Action;
use crate::authorize::AuthorizeApi;
use crate::authorize::Decide;
use crate::authorize::Decision;
use crate::authorize::Grant;
use crate::authorize::Resource;
use crate::identity::Attributes;
use crate::identity::Subject;

/// What subjects with certain attributes may do, in a [`RulePolicyConfig`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Rule {
    /// The attributes a subject must have for the rule to hold, every one of
    /// them with its value. **A rule that lists none holds for every
    /// authenticated peer.**
    pub attributes: Attributes,
    /// What the subject may then do.
    pub grants: Vec<Grant>,
}

impl Rule {
    fn holds(&self, subject: &Subject) -> bool {
        self.attributes
            .0
            .iter()
            .all(|(name, value)| subject.attributes.values(name).any(|has| has == value))
    }
}

/// Settings of a [`RulePolicy`].
#[derive(Debug, Clone, Default, PartialEq, Eq, bon::Builder)]
pub struct RulePolicyConfig {
    /// The rules. A subject gets the grants of every one that holds for it,
    /// in whatever order they are; with none, everything is denied.
    #[builder(default)]
    pub rules: Vec<Rule>,
}

/// The authorisation plug that decides by rules over the subject's attributes:
/// it permits what the rules that hold for the subject grant, and denies
/// everything else.
///
/// It does not read the subject's [`grants`](Subject::grants), which
/// [`GrantsFromSubject`](crate::authorize::GrantsFromSubject) enforces. See
/// [rules over attributes](crate::authorize#rules-over-attributes).
#[derive_where(Debug, Clone, Default, PartialEq, Eq)]
#[derive(LocalDispatch, Dispatch)]
pub struct RulePolicy<B> {
    config: RulePolicyConfig,
    border: PhantomData<fn() -> B>,
}

impl<B: 'static> Grain for RulePolicy<B> {
    type Interface = AuthorizeApi<B>;
    type Error = Infallible;
}

impl<B: 'static> Pinned for RulePolicy<B> {}

impl<B> RulePolicy<B> {
    /// A policy with `config`.
    #[must_use]
    pub const fn new(config: RulePolicyConfig) -> Self {
        Self {
            config,
            border: PhantomData,
        }
    }

    /// The decision for `subject` doing `action` on `resource`.
    #[must_use]
    pub fn decision(&self, subject: &Subject, resource: &Resource, action: Action) -> Decision {
        let holding = self.config.rules.iter().filter(|rule| rule.holds(subject));
        Decision::granted(holding.flat_map(|rule| &rule.grants), resource, action)
    }
}

impl<B: 'static, C> LocalQuery<Decide, C> for RulePolicy<B> {
    fn query(&self, msg: Decide, _: &mut C) -> impl Future<Output = Result<Decision, Infallible>> {
        ready(Ok(self.decision(&msg.subject, &msg.resource, msg.action)))
    }
}

impl<B: 'static, C> Query<Decide, C> for RulePolicy<B> {
    fn query(
        &self,
        msg: Decide,
        _: &mut C,
    ) -> impl Future<Output = Result<Decision, Infallible>> + Send {
        ready(Ok(self.decision(&msg.subject, &msg.resource, msg.action)))
    }
}

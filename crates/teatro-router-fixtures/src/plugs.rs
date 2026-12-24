//! Plugs the scenarios steer: an authenticator answering from a table of
//! tokens, and an authoriser answering per message.

use core::convert::Infallible;
use core::future::Future;
use core::time::Duration;
use std::collections::HashMap;

use teatro::Dispatch;
use teatro::Grain;
use teatro::Pinned;
use teatro::Query;
use teatro_router::authenticate::Attributes;
use teatro_router::authenticate::Authenticate;
use teatro_router::authenticate::AuthenticateApi;
use teatro_router::authenticate::Identity;
use teatro_router::authenticate::Refused;
use teatro_router::authenticate::Subject;
use teatro_router::authorize::AuthorizeApi;
use teatro_router::authorize::Decide;
use teatro_router::authorize::Decision;
use teatro_router::authorize::Grant;
use teatro_router::authorize::KeyRule;
use tokio::sync::mpsc;
use tokio::sync::oneshot;

use crate::silo::Add;
use crate::silo::CounterApi;
use crate::silo::Get;
use crate::silo::Hold;
use crate::silo::Plant;
use crate::silo::Reset;
use crate::silo::call;
use crate::silo::encoded;

/// An authenticator answering from a table of tokens; a token it does not
/// know is refused, and the token `"silent"` is never answered.
#[derive(Dispatch)]
pub struct Table(pub HashMap<Vec<u8>, Subject>);

impl Grain for Table {
    type Interface = AuthenticateApi<Plant>;
    type Error = Infallible;
}

impl Pinned for Table {}

impl<C: Send> Query<Authenticate, C> for Table {
    fn query(
        &self,
        msg: Authenticate,
        _: &mut C,
    ) -> impl Future<Output = Result<Result<Subject, Refused>, Infallible>> + Send {
        let silent = msg.credentials.presented == b"silent";
        let subject = self
            .0
            .get(&msg.credentials.presented)
            .cloned()
            .ok_or(Refused);
        async move {
            if silent {
                core::future::pending::<()>().await;
            }
            Ok(subject)
        }
    }
}

/// What [`Steered`] was asked: the token, and where the test answers.
pub type Asked = (Vec<u8>, oneshot::Sender<Result<Subject, Refused>>);

/// An authenticator that hands every token to the test, which answers it.
#[derive(Dispatch)]
pub struct Steered(pub mpsc::UnboundedSender<Asked>);

impl Grain for Steered {
    type Interface = AuthenticateApi<Plant>;
    type Error = Infallible;
}

impl Pinned for Steered {}

impl<C: Send> Query<Authenticate, C> for Steered {
    fn query(
        &self,
        msg: Authenticate,
        _: &mut C,
    ) -> impl Future<Output = Result<Result<Subject, Refused>, Infallible>> + Send {
        let (answer, answered) = oneshot::channel();
        let _test_gone = self.0.send((msg.credentials.presented, answer));
        async move { Ok(answered.await.unwrap_or(Err(Refused))) }
    }
}

/// A subject of `identity` for counter `device`, with `grants`, good for
/// `renew_after`.
pub fn subject(
    identity: &str,
    device: u32,
    grants: Vec<Grant>,
    renew_after: Option<Duration>,
) -> Subject {
    Subject {
        identity: Identity(identity.as_bytes().to_vec()),
        attributes: Attributes(vec![(b"device".to_vec(), encoded(&device))]),
        grants: Some(grants),
        revision: 0,
        renew_after,
    }
}

/// Everything a device may do with its own counter, and `reset`, which the
/// border does not export.
pub fn device_grants() -> Vec<Grant> {
    let own = || KeyRule::EqualsAttribute(b"device".to_vec());
    vec![
        Grant::call::<CounterApi, Add>(own()),
        Grant::send::<CounterApi, Add>(own()),
        Grant::call::<CounterApi, Get>(KeyRule::Any),
        Grant::call::<CounterApi, Hold>(own()),
        Grant::call::<CounterApi, Reset>(KeyRule::Any),
    ]
}

/// Alice, as [`table`] knows her.
pub fn alice() -> Subject {
    subject("alice", 7, device_grants(), Some(Duration::from_mins(1)))
}

/// The tokens the scenarios use:
/// - `alice`: device 7, every device grant, for a minute;
/// - `narrow`: alice again, who may only read counters;
/// - `short`: alice, for ten seconds;
/// - `bob`: device 8, who may only read counters.
pub fn table() -> Table {
    let minute = Some(Duration::from_mins(1));
    let reads = || vec![Grant::call::<CounterApi, Get>(KeyRule::Any)];
    Table(HashMap::from([
        (b"alice".to_vec(), alice()),
        (b"narrow".to_vec(), subject("alice", 7, reads(), minute)),
        (
            b"short".to_vec(),
            subject("alice", 7, device_grants(), Some(Duration::from_secs(10))),
        ),
        (b"bob".to_vec(), subject("bob", 8, reads(), minute)),
    ]))
}

/// A question to [`Every`]: the key it is about, and where the test answers.
pub type Question = (Option<Vec<u8>>, oneshot::Sender<Decision>);

/// An authoriser that hands every question to the test, which answers it.
#[derive(Dispatch)]
pub struct Every(pub mpsc::UnboundedSender<Question>);

impl Grain for Every {
    type Interface = AuthorizeApi<Plant>;
    type Error = Infallible;
}

impl Pinned for Every {}

impl<C: Send> Query<Decide, C> for Every {
    fn query(
        &self,
        msg: Decide,
        _: &mut C,
    ) -> impl Future<Output = Result<Decision, Infallible>> + Send {
        let (answer, answered) = oneshot::channel();
        let _test_gone = self.0.send((msg.resource.key, answer));
        async move { Ok(answered.await.unwrap_or(Decision::Deny)) }
    }
}

/// An authoriser that answers [`Decision::Challenge`]: at once, or only once
/// it is asked about one message.
#[derive(Debug, Dispatch)]
pub struct Challenging {
    pub keyed: bool,
}

impl Grain for Challenging {
    type Interface = AuthorizeApi<Plant>;
    type Error = Infallible;
}

impl Pinned for Challenging {}

impl<C: Send> Query<Decide, C> for Challenging {
    fn query(
        &self,
        msg: Decide,
        _: &mut C,
    ) -> impl Future<Output = Result<Decision, Infallible>> + Send {
        let decision = if self.keyed && msg.resource.key.is_none() {
            Decision::AskEach
        } else {
            Decision::Challenge
        };
        core::future::ready(Ok(decision))
    }
}

/// Asks to be asked about every message; what it decides about one is the
/// test's to answer.
#[derive(Dispatch)]
pub struct PerKey(pub mpsc::UnboundedSender<oneshot::Sender<Decision>>);

impl Grain for PerKey {
    type Interface = AuthorizeApi<Plant>;
    type Error = Infallible;
}

impl Pinned for PerKey {}

impl<C: Send> Query<Decide, C> for PerKey {
    fn query(
        &self,
        msg: Decide,
        _: &mut C,
    ) -> impl Future<Output = Result<Decision, Infallible>> + Send {
        let (answer, answered) = oneshot::channel();
        if msg.resource.key.is_some() {
            let _test_gone = self.0.send(answer);
        } else {
            let _asker_gone = answer.send(Decision::AskEach);
        }
        async move { Ok(answered.await.unwrap_or(Decision::Deny)) }
    }
}

/// An authoriser that never answers.
#[derive(Debug, Dispatch)]
pub struct Mute;

impl Grain for Mute {
    type Interface = AuthorizeApi<Plant>;
    type Error = Infallible;
}

impl Pinned for Mute {}

impl<C: Send> Query<Decide, C> for Mute {
    fn query(
        &self,
        _: Decide,
        _: &mut C,
    ) -> impl Future<Output = Result<Decision, Infallible>> + Send {
        core::future::pending()
    }
}

/// Knows every peer as alice; the token `"ask"` is the test's to answer.
#[derive(Dispatch)]
pub struct Known(pub mpsc::UnboundedSender<oneshot::Sender<Result<Subject, Refused>>>);

impl Grain for Known {
    type Interface = AuthenticateApi<Plant>;
    type Error = Infallible;
}

impl Pinned for Known {}

impl<C: Send> Query<Authenticate, C> for Known {
    fn query(
        &self,
        msg: Authenticate,
        _: &mut C,
    ) -> impl Future<Output = Result<Result<Subject, Refused>, Infallible>> + Send {
        let (answer, answered) = oneshot::channel();
        if msg.credentials.presented == b"ask" {
            let _test_gone = self.0.send(answer);
        } else {
            let _asker_gone = answer.send(Ok(alice()));
        }
        async move { Ok(answered.await.unwrap_or(Err(Refused))) }
    }
}

/// Permits everything; whether `add` is permitted is the test's to answer.
#[derive(Dispatch)]
pub struct Permitting(pub mpsc::UnboundedSender<oneshot::Sender<Decision>>);

impl Grain for Permitting {
    type Interface = AuthorizeApi<Plant>;
    type Error = Infallible;
}

impl Pinned for Permitting {}

impl<C: Send> Query<Decide, C> for Permitting {
    fn query(
        &self,
        msg: Decide,
        _: &mut C,
    ) -> impl Future<Output = Result<Decision, Infallible>> + Send {
        let (answer, answered) = oneshot::channel();
        if msg.resource.message == call(7, &Add { n: 1 }).header.message {
            let _test_gone = self.0.send(answer);
        } else {
            let _asker_gone = answer.send(Decision::Permit(KeyRule::Any));
        }
        async move { Ok(answered.await.unwrap_or(Decision::Deny)) }
    }
}

/// What [`Polkit`] was asked, and where the test answers.
pub type Check = (Decide, oneshot::Sender<Decision>);

/// An authoriser that stands for a bus with polkit: the test is the policy,
/// and the person it asks.
#[derive(Dispatch)]
pub struct Polkit(pub mpsc::UnboundedSender<Check>);

impl Grain for Polkit {
    type Interface = AuthorizeApi<Plant>;
    type Error = Infallible;
}

impl Pinned for Polkit {}

impl<C: Send> Query<Decide, C> for Polkit {
    fn query(
        &self,
        msg: Decide,
        _: &mut C,
    ) -> impl Future<Output = Result<Decision, Infallible>> + Send {
        let (answer, answered) = oneshot::channel();
        let _test_gone = self.0.send((msg, answer));
        async move { Ok(answered.await.unwrap_or(Decision::Deny)) }
    }
}

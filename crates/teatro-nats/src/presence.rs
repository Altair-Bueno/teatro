use core::fmt;
use core::future::Future;
use core::marker::PhantomData;
use core::num::NonZeroU64;
use core::pin::pin;
use core::time::Duration;
use std::collections::HashSet;

use async_nats::jetstream::consumer::pull::Ordered;
use bytes::Bytes;
use futures_util::StreamExt as _;
use futures_util::future::Either;
use futures_util::future::select;
use teatro::Anywhere;
use teatro::GrainId;
use teatro::runtime::Decode;
use teatro::system::LinkApi;
use teatro::system::Presence;
use teatro::system::Publish;
use teatro::system::Silos;
use teatro::system::TopicApi;
use teatro_silo::ActivatorApi;
use teatro_silo::Awaits;
use teatro_silo::Binding;
use teatro_silo::BufferOf;
use teatro_silo::CallsApi;
use teatro_silo::Client;
use teatro_silo::Envelope;
use teatro_silo::Mail;
use teatro_silo::Mailbox;
use teatro_silo::PeerOf;
use teatro_silo::ReplyReceiver;
use teatro_silo::ReplySender;
use teatro_silo::Resolution;
use teatro_silo::Resolver;
use teatro_silo::Route;
use teatro_silo::SendChannels;
use teatro_silo::Sends;
use teatro_silo::fatal;
use teatro_silo::pace::Pace;

use crate::ledger::Ledger;
use crate::ledger::Outdated;
use crate::ledger::SessionId;
use crate::ledger::record;
use crate::ledger::signature;
use crate::ledger::signed;
use crate::trace;

/// How far the cluster was told about a silo.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Standing {
    /// It joined, which is to be announced, after the revision at which it
    /// `left` before if that is to be announced as well.
    Joining { left: Option<NonZeroU64> },
    /// It joined, which somebody may have heard: it was about to be
    /// announced, and may have been. It still owes `left` as when joining.
    Announcing { left: Option<NonZeroU64> },
    /// It was announced.
    Joined,
    /// It left, which is to be announced.
    Leaving,
}

/// What the directory remembers of a silo, for longer than its session.
///
/// An event is announced under the sequence of the record that says it is
/// due, so it keeps its revision however often and by whomever it is
/// announced, and those of one silo grow. For a silo joining that is the one
/// written just before the first attempt, so a silo whose record says
/// [`Joining`](Standing::Joining) was heard of by nobody in that session.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct Member<'a> {
    standing: Standing,
    session: SessionId,
    peer: &'a [u8],
}

impl<'a> Member<'a> {
    fn encode(&self) -> Bytes {
        let (standing, left) = match self.standing {
            Standing::Joining { left } => (0, left),
            Standing::Joined => (1, None),
            Standing::Leaving => (2, None),
            Standing::Announcing { left } => (3, left),
        };
        let mut value = vec![standing];
        value.extend_from_slice(&left.map_or(0, NonZeroU64::get).to_be_bytes());
        value.extend_from_slice(&signed(self.session, self.peer));
        value.into()
    }

    /// A number stored for a silo [`Joined`](Standing::Joined) or
    /// [`Leaving`](Standing::Leaving) is dropped: none is written for one,
    /// and nothing would announce it from there.
    fn decode(value: &'a [u8]) -> Option<Self> {
        let (standing, value) = value.split_first()?;
        let (left, value) = value.split_first_chunk::<8>()?;
        let left = NonZeroU64::new(u64::from_be_bytes(*left));
        let standing = match standing {
            0 => Standing::Joining { left },
            1 => Standing::Joined,
            2 => Standing::Leaving,
            3 => Standing::Announcing { left },
            _ => return None,
        };
        let (session, peer) = signature(value)?;
        Some(Self {
            standing,
            session,
            peer,
        })
    }
}

/// Remember that silo `me` joined with `session`. If it may have been
/// announced under an earlier one, it left in between.
pub(crate) async fn enroll(
    ledger: &Ledger,
    session: SessionId,
    me: &[u8],
    attempts: u32,
) -> Result<(), async_nats::Error> {
    let subject = ledger.member(me);
    for _ in 0..attempts {
        let found = ledger.read(&subject).await?;
        let mut sequence = found.sequence;
        let before = found.value.as_deref().and_then(Member::decode);
        let left = match before {
            Some(before) if before.session == session => return Ok(()),
            Some(before) => match before.standing {
                Standing::Joining { left } => left,
                Standing::Leaving => NonZeroU64::new(sequence),
                Standing::Announcing { .. } | Standing::Joined => {
                    let leaving = Member {
                        standing: Standing::Leaving,
                        ..before
                    };
                    let written = ledger.write(&subject, sequence, leaving.encode(), None);
                    let Ok(written) = written.await? else {
                        continue;
                    };
                    sequence = written;
                    NonZeroU64::new(sequence)
                }
            },
            None => None,
        };
        let joining = Member {
            standing: Standing::Joining { left },
            session,
            peer: me,
        };
        let written = ledger.write(&subject, sequence, joining.encode(), None);
        if written.await?.is_ok() {
            return Ok(());
        }
    }
    Err("the silo's membership keeps changing".into())
}

/// Forget the silos that left before anybody could have heard of them, unless
/// a silo publishes presence and is about to announce them. The others stay
/// until a silo published that they left.
pub(crate) async fn forget(ledger: &Ledger) -> Result<(), async_nats::Error> {
    let turn = ledger.read(&ledger.publisher()).await?;
    if let Some((publishing, _)) = turn.value.as_deref().and_then(signature)
        && !ledger.ended(publishing).await?
    {
        return Ok(());
    }
    for (subject, found) in ledger.walk("member").await? {
        let Some(member) = found.value.as_deref().and_then(Member::decode) else {
            continue;
        };
        if member.standing == (Standing::Joining { left: None })
            && ledger.ended(member.session).await?
        {
            let _joined_meanwhile = ledger.erase(&subject, Some(found.sequence)).await?;
        }
    }
    Ok(())
}

/// One silo's turn at publishing silo presence on the [`Silos`] topic, from
/// [`NatsDirectory::publisher`](crate::NatsDirectory::publisher).
///
/// Every silo of the cluster may run one, but only one publishes at a time;
/// the others stand by and take over once its session ends. The directory
/// remembers of every silo what was announced, so changes that happen while
/// no silo publishes are announced by the next one that does. So is the
/// leaving of every silo whose joining a subscriber may have heard of,
/// whatever became of the silo that published it. A silo that joined and left
/// while no silo published may be announced as both or not at all.
///
/// An event counts as published once the topic replied to it. Until then the
/// publishing silo tries again every
/// [`retry_every`](crate::DirectoryConfig::retry_every), holding back the
/// events after it. An event may be published more than once, but always
/// under the same [`Presence::revision`], so subscribers drop the repeats.
///
/// A silo left when its session ended, not when it stopped answering: at
/// once if it finished [draining](teatro_silo::Running::drain) or another
/// one took its name, otherwise when the session expires. One whose session
/// lapsed while it kept running leaves and joins again.
///
/// Nothing can be written while the stream has no leader, though its servers
/// may be up. No further change is announced until it has one again. A silo
/// that finishes draining meanwhile tries to end its session for up to a
/// [`lease`](teatro_silo::ClusterConfig::lease), and only if no try succeeds
/// is it told to have left when the session expires. Silos that keep running
/// cannot renew their lease either, and fence once it ends.
pub struct Publisher<P, C> {
    ledger: Ledger,
    me: Bytes,
    codec: C,
    retry_every: Duration,
    pace: Pace,
    recheck_every: Duration,
    peer: PhantomData<fn() -> P>,
}

impl<P, C> fmt::Debug for Publisher<P, C> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Publisher")
            .field("retry_every", &self.retry_every)
            .field("recheck_every", &self.recheck_every)
            .finish_non_exhaustive()
    }
}

/// Whose turn at publishing it is.
enum Turn {
    Mine,
    /// That of the silo with this session, or nobody's as this silo has none.
    Other(Option<SessionId>),
}

/// Whether a message watched tells of a silo joining, or a session ending.
fn matters(message: &async_nats::jetstream::Message, members: &str) -> bool {
    let headers = message.headers.clone().unwrap_or_default();
    let value = record(0, &headers, message.payload.clone()).value;
    if message.subject.starts_with(members) {
        value
            .as_deref()
            .and_then(Member::decode)
            .is_some_and(|member| matches!(member.standing, Standing::Joining { .. }))
    } else {
        value.is_none()
    }
}

impl<P, C> Publisher<P, C> {
    pub(crate) const fn new(
        ledger: Ledger,
        me: Bytes,
        codec: C,
        retry_every: Duration,
        pace: Pace,
        recheck_every: Duration,
    ) -> Self {
        Self {
            ledger,
            me,
            codec,
            retry_every,
            pace,
            recheck_every,
            peer: PhantomData,
        }
    }
}

impl<P: Clone, C: Decode<P>> Publisher<P, C> {
    /// Publish every silo joining or leaving on the silo's [`Silos`] topic
    /// while it is this silo's turn, standing by while it is another's. Spawn
    /// it next to the silo once it started; it runs until dropped. A panic
    /// in it, such as of the codec, ends the process.
    pub async fn publish<S>(self, client: Client<S>)
    where
        P: Clone + Send + 'static,
        S: Route<TopicApi<Silos<P>>> + Sync,
        C: Send,
        Anywhere: Sends<S, TopicApi<Silos<P>>, Publish<Silos<P>>>
            + Awaits<S, TopicApi<Silos<P>>, Publish<Silos<P>>>,
        <S::Binding as Binding>::Channels: SendChannels,
        Envelope<TopicApi<Silos<P>>, S, Mail<TopicApi<Silos<P>>, S>>: Send,
        Envelope<ActivatorApi<TopicApi<Silos<P>>, S, Mail<TopicApi<Silos<P>>, S>>, S>: Send,
        Mailbox<TopicApi<Silos<P>>, S, Mail<TopicApi<Silos<P>>, S>>: Send,
        Mailbox<ActivatorApi<TopicApi<Silos<P>>, S, Mail<TopicApi<Silos<P>>, S>>, S>: Send,
        Resolution<TopicApi<Silos<P>>, S, Mail<TopicApi<Silos<P>>, S>>: Send,
        Resolver<TopicApi<Silos<P>>, S, Mail<TopicApi<Silos<P>>, S>>: Send,
        <S::Binding as Binding>::Sleep: Send,
        ReplySender<S>: Send,
        ReplyReceiver<S>: Send,
        Mailbox<CallsApi<S>, S>: Send,
        Envelope<CallsApi<S>, S>: Send,
        Mailbox<LinkApi<BufferOf<S>, PeerOf<S>>, S>: Send,
        Envelope<LinkApi<BufferOf<S>, PeerOf<S>>, S>: Send,
    {
        let feed = GrainId::<TopicApi<Silos<P>>>::new(());
        let publishing = self.run(|presence| async {
            match client.request(&feed, Publish(presence)).await {
                Ok(awaiting) => awaiting.reply().await.is_ok(),
                Err(_undelivered) => false,
            }
        });
        fatal("the NATS presence publisher", publishing).await;
    }

    /// [`publish`](Self::publish), for a silo keeping its grains on the
    /// current thread. A panic in it, such as of the codec, ends the process.
    pub async fn publish_local<S>(self, client: Client<S>)
    where
        P: Clone + 'static,
        S: Route<TopicApi<Silos<P>>>,
        Anywhere: Sends<S, TopicApi<Silos<P>>, Publish<Silos<P>>>
            + Awaits<S, TopicApi<Silos<P>>, Publish<Silos<P>>>,
    {
        let feed = GrainId::<TopicApi<Silos<P>>>::new(());
        let publishing = self.run(|presence| async {
            match client.request_local(&feed, Publish(presence)).await {
                Ok(awaiting) => awaiting.reply().await.is_ok(),
                Err(_undelivered) => false,
            }
        });
        fatal("the NATS presence publisher", publishing).await;
    }

    async fn run<F: Future<Output = bool>>(&self, tell: impl Fn(Presence<P>) -> F) {
        let mut pace = self.pace.fresh();
        loop {
            match self.bid().await {
                Ok(Turn::Mine) => {
                    if let Err(error) = self.lead(&tell, &mut pace).await {
                        trace::cluster("publishing silo presence", error);
                    }
                }
                Ok(Turn::Other(Some(publishing))) => {
                    match self.stand_by(publishing, &mut pace).await {
                        Ok(()) => continue,
                        Err(error) => trace::cluster("standing by to publish silo presence", error),
                    }
                }
                Ok(Turn::Other(None)) => {}
                Err(error) => trace::cluster("bidding to publish silo presence", error),
            }
            self.ledger.sleep(pace.wait()).await;
        }
    }

    /// Take the turn if it is nobody's. Only a silo in the cluster may.
    async fn bid(&self) -> Result<Turn, async_nats::Error> {
        let me = self.ledger.read(&self.ledger.member(&self.me)).await?;
        let Some(Member { session, .. }) = me.value.as_deref().and_then(Member::decode) else {
            return Ok(Turn::Other(None));
        };
        if self.ledger.ended(session).await? {
            return Ok(Turn::Other(None));
        }
        let turn = self.ledger.publisher();
        let found = self.ledger.read(&turn).await?;
        if let Some((publishing, _)) = found.value.as_deref().and_then(signature) {
            if publishing == session {
                return Ok(Turn::Mine);
            }
            if !self.ledger.ended(publishing).await? {
                return Ok(Turn::Other(Some(publishing)));
            }
        }
        let taken = self
            .ledger
            .write(&turn, found.sequence, signed(session, &self.me), None)
            .await?;
        Ok(match taken {
            Ok(_) => Turn::Mine,
            Err(Outdated) => Turn::Other(None),
        })
    }

    /// Wait until the session `publishing` ends.
    async fn stand_by(
        &self,
        publishing: SessionId,
        pace: &mut Pace,
    ) -> Result<(), async_nats::Error> {
        let session = format!("session.{:016x}", publishing.0);
        let mut changes = self.ledger.watch(&[&session]).await?;
        loop {
            let ended = self.ledger.ended(publishing).await?;
            pace.reset();
            if ended {
                return Ok(());
            }
            self.wake(&mut changes, self.retry_every).await?;
        }
    }

    /// Announce changes for as long as it is this silo's turn.
    async fn lead<F: Future<Output = bool>>(
        &self,
        tell: &impl Fn(Presence<P>) -> F,
        pace: &mut Pace,
    ) -> Result<(), async_nats::Error> {
        let mut changes = self.ledger.watch(&["session.>", "member.>"]).await?;
        while matches!(self.bid().await?, Turn::Mine) {
            if self.announce(tell).await? {
                pace.reset();
                self.wake(&mut changes, self.recheck_every).await?;
            } else {
                self.ledger.sleep(pace.wait()).await;
            }
        }
        Ok(())
    }

    /// Wait for a change that matters, for `limit` at most.
    async fn wake(&self, changes: &mut Ordered, limit: Duration) -> Result<(), async_nats::Error> {
        let members = self.ledger.under("member", "");
        let mut limit = pin!(self.ledger.sleep(limit));
        loop {
            match select(changes.next(), &mut limit).await {
                Either::Left((Some(change), _)) => {
                    if matters(&change?, &members) {
                        return Ok(());
                    }
                }
                Either::Left((None, _)) => return Err("the watch ended".into()),
                Either::Right(_) => return Ok(()),
            }
        }
    }

    /// Tell of every silo whose announcements are behind, and whether nothing
    /// is left to try again.
    async fn announce<F: Future<Output = bool>>(
        &self,
        tell: &impl Fn(Presence<P>) -> F,
    ) -> Result<bool, async_nats::Error> {
        let members = self.ledger.walk("member").await?;
        let running: HashSet<String> = self
            .ledger
            .walk("session")
            .await?
            .into_iter()
            .filter(|(_, session)| session.value.is_some())
            .map(|(subject, _)| subject)
            .collect();
        for (subject, found) in members {
            let Some(member) = found.value.as_deref().and_then(Member::decode) else {
                continue;
            };
            let runs = running.contains(&self.ledger.session(member.session));
            if !self
                .settle(&subject, found.sequence, member, runs, tell)
                .await?
            {
                return Ok(false);
            }
        }
        Ok(true)
    }

    /// Tell what is due of one silo, and whether nothing is left to try again.
    ///
    /// A record that changed before it could be written is left to try again:
    /// another publisher may have changed it and be gone before it told the
    /// topic, and nothing would wake this one. Not so the last erasing: the
    /// record of a silo leaving is changed only by another publisher erasing
    /// it, which leaves nothing to tell, or by the silo joining again, which
    /// wakes this one.
    async fn settle<F: Future<Output = bool>>(
        &self,
        subject: &str,
        mut revision: u64,
        mut member: Member<'_>,
        runs: bool,
        tell: &impl Fn(Presence<P>) -> F,
    ) -> Result<bool, async_nats::Error> {
        let Ok(silo) = self.codec.decode(member.peer) else {
            return Ok(true);
        };
        if let Standing::Joining { left } = member.standing {
            member.standing = Standing::Announcing { left };
            let Ok(written) = self
                .ledger
                .write(subject, revision, member.encode(), None)
                .await?
            else {
                return Ok(false);
            };
            revision = written;
        }
        if let Standing::Announcing { left } = member.standing {
            if let Some(left) = left {
                let before = Presence::Left {
                    silo: silo.clone(),
                    revision: left.get(),
                };
                if !tell(before).await {
                    return Ok(false);
                }
            }
            let joined = Presence::Joined {
                silo: silo.clone(),
                revision,
            };
            if !tell(joined).await {
                return Ok(false);
            }
            member.standing = Standing::Joined;
            let Ok(written) = self
                .ledger
                .write(subject, revision, member.encode(), None)
                .await?
            else {
                return Ok(false);
            };
            revision = written;
        }
        if runs || !self.ledger.ended(member.session).await? {
            return Ok(true);
        }
        if member.standing == Standing::Joined {
            member.standing = Standing::Leaving;
            let Ok(written) = self
                .ledger
                .write(subject, revision, member.encode(), None)
                .await?
            else {
                return Ok(false);
            };
            revision = written;
        }
        let left = Presence::Left { silo, revision };
        if !tell(left).await {
            return Ok(false);
        }
        let _joined_meanwhile = self.ledger.erase(subject, Some(revision)).await?;
        Ok(true)
    }
}

#[cfg(test)]
mod tests {
    use core::num::NonZeroU64;

    use async_nats::jetstream;
    use rstest::rstest;
    use teatro::runtime::Postcard;
    use teatro_fixtures::Nats;
    use teatro_fixtures::nats;
    use teatro_silo::ClusterConfig;
    use teatro_tokio::Tokio;

    use super::Member;
    use super::Standing;
    use super::Turn;
    use crate::DirectoryConfig;
    use crate::NatsDirectory;
    use crate::golden::records;
    use crate::ledger::SessionId;

    /// The publisher of either version reads every silo's record. One that
    /// reads another standing, departure, session or address from these
    /// bytes announces silos that did not join or leave, or misses ones
    /// that did; one that cannot read them skips the silo.
    #[test]
    fn members_keep_their_encoding() {
        let owed = NonZeroU64::new(0x0102_0304_0506_0708);
        let standings = [
            Standing::Joining { left: None },
            Standing::Joining { left: owed },
            Standing::Joined,
            Standing::Leaving,
            Standing::Announcing { left: None },
            Standing::Announcing { left: owed },
        ];
        let lines: Vec<String> = standings
            .into_iter()
            .map(|standing| {
                let member = Member {
                    standing,
                    session: SessionId(0x1112_1314_1516_1718),
                    peer: b"peer",
                };
                let bytes = member.encode();
                assert_eq!(Member::decode(&bytes), Some(member));
                format!("{standing:?}: {}\n", hex::encode(bytes))
            })
            .collect();

        insta::assert_snapshot!(lines.concat());
    }

    /// One silo at a time publishes who joins and leaves. A version with
    /// another subject for the turn elects a publisher of its own beside
    /// this one, and silos hear each event twice.
    #[rstest]
    #[tokio::test]
    async fn the_publisher_keeps_its_record(#[future(awt)] nats: Option<Nats>) {
        let Some(server) = nats else { return };
        let directory = NatsDirectory::<u8, Postcard>::open(
            jetstream::new(server.connect().await),
            &1,
            &Tokio::current().unwrap(),
            Postcard,
            teatro_tokio::seed().unwrap(),
            &ClusterConfig::default(),
            &DirectoryConfig::default(),
        )
        .await
        .unwrap();
        let publisher = directory.publisher();
        assert!(matches!(publisher.bid().await, Ok(Turn::Mine)));
        let own = publisher.ledger.member(&publisher.me);
        let me = publisher.ledger.read(&own).await.unwrap().value.unwrap();
        let session = Member::decode(&me).unwrap().session;

        let kept = records(
            server.connect().await,
            "teatro-directory",
            "teatro.directory.publisher",
            &[(format!("{:016x}", session.0), "<session>")],
        )
        .await;

        insta::assert_snapshot!(kept);
    }

    #[test]
    fn a_member_told_of_owes_no_earlier_departure() {
        let session = SessionId(1);
        for byte in [1, 2] {
            let record = |left: u64| {
                let mut bytes = vec![byte];
                bytes.extend_from_slice(&left.to_be_bytes());
                bytes.extend_from_slice(&crate::ledger::signed(session, b"peer"));
                bytes
            };
            let read = record(7);
            let member = Member::decode(&read).expect("a record that must not be ignored");
            assert_eq!(member.encode(), record(0), "{member:?}");
        }
    }
}

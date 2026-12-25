use core::fmt;
use core::future::Future;
use core::pin::pin;
use core::time::Duration;

use async_nats::HeaderMap;
use async_nats::jetstream::Context as JetStream;
use async_nats::jetstream::consumer::DeliverPolicy;
use async_nats::jetstream::consumer::pull::Ordered;
use async_nats::jetstream::consumer::pull::OrderedConfig;
use async_nats::jetstream::context::CreateStreamError;
use async_nats::jetstream::context::PublishErrorKind;
use async_nats::jetstream::stream;
use async_nats::jetstream::stream::LastRawMessageErrorKind;
use async_nats::jetstream::stream::RetentionPolicy;
use async_nats::jetstream::stream::Stream;
use bytes::Bytes;
use futures_util::StreamExt as _;
use futures_util::future::Either;
use futures_util::future::select;
use teatro::system::ClaimNumber;
use teatro::system::Hosting;
use teatro::system::Sharing;

use crate::config::DirectoryConfig;
use crate::server::OPERATION;
use crate::server::PURGE;
use crate::server::decided;
use crate::server::outdated;
use crate::timer::Timer;

/// The header of what the server leaves where a record expired.
const EXPIRED: &str = "Nats-Marker-Reason";

/// Why the stream of a directory could not be opened.
///
/// See [servers and limits](crate::directory#servers-and-limits).
#[derive(Debug)]
#[non_exhaustive]
pub enum DirectoryError {
    /// The stream could not be reached or created.
    Stream(CreateStreamError),
    /// A stream of that name exists that would lose claims or cannot expire
    /// sessions: it must keep the last message of each subject, and only
    /// that, for as long as it stands, allow message TTLs and direct gets,
    /// and leave markers where messages expired.
    Unsuitable,
    /// The client is connected to a nats-server older than 2.14, which may
    /// lose claims it confirmed where the mark of a released one expires.
    OldServer,
    /// The silo's address cannot be encoded within
    /// [`max_peer_len`](crate::directory::DirectoryConfig::max_peer_len).
    Encode,
    /// The silo's session could not be started.
    Session(async_nats::Error),
}

impl fmt::Display for DirectoryError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(match self {
            Self::Stream(_) => "opening the directory's stream failed",
            Self::Unsuitable => "the stream cannot hold a directory",
            Self::OldServer => "the directory needs nats-server 2.14 or later",
            Self::Encode => "cannot encode the silo's address",
            Self::Session(_) => "starting the silo's session failed",
        })
    }
}

impl core::error::Error for DirectoryError {
    fn source(&self) -> Option<&(dyn core::error::Error + 'static)> {
        match self {
            Self::Stream(error) => Some(error),
            Self::Session(error) => Some(&**error),
            Self::Unsuitable | Self::OldServer | Self::Encode => None,
        }
    }
}

/// Somebody else wrote the record meanwhile.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct Outdated;

/// What a subject holds.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct Record {
    /// The sequence of its last message; zero when it holds none.
    pub(crate) sequence: u64,
    /// Its value, unless it was never written, expired or is gone.
    pub(crate) value: Option<Bytes>,
}

/// Identifies one session of a silo.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub(crate) struct SessionId(pub(crate) u64);

/// What a name says: the session that made it and the address of its silo.
pub(crate) fn signed(session: SessionId, peer: &[u8]) -> Bytes {
    let mut value = session.0.to_be_bytes().to_vec();
    value.extend_from_slice(peer);
    value.into()
}

/// The session and address a [`signed`] value carries.
pub(crate) fn signature(value: &[u8]) -> Option<(SessionId, &[u8])> {
    let (session, peer) = value.split_first_chunk::<8>()?;
    Some((SessionId(u64::from_be_bytes(*session)), peer))
}

/// What an advertisement says: the version it is made at, the session that
/// made it, its state and the address of its silo.
///
/// The state is one byte: 0 when the silo takes the grain and 1 when it
/// drains, plus 2 when [`Sharing::Each`].
pub(crate) fn advertised(
    version: u16,
    session: SessionId,
    drains: bool,
    sharing: Sharing,
    peer: &[u8],
) -> Bytes {
    let mut value = version.to_be_bytes().to_vec();
    value.extend_from_slice(&session.0.to_be_bytes());
    value.push(match (drains, sharing) {
        (false, Sharing::One) => 0,
        (true, Sharing::One) => 1,
        (false, Sharing::Each) => 2,
        (true, Sharing::Each) => 3,
    });
    value.extend_from_slice(peer);
    value.into()
}

/// The version, session, hosting, sharing and address an [`advertised`] value
/// carries, unless its state byte is none of those it writes.
pub(crate) fn advert_of(value: &[u8]) -> Option<(u16, SessionId, Hosting, Sharing, &[u8])> {
    let (version, rest) = value.split_first_chunk::<2>()?;
    let (session, rest) = signature(rest)?;
    let (&state, peer) = rest.split_first()?;
    let (hosting, sharing) = match state {
        0 => (Hosting::Open, Sharing::One),
        1 => (Hosting::Draining, Sharing::One),
        2 => (Hosting::Open, Sharing::Each),
        3 => (Hosting::Draining, Sharing::Each),
        _ => return None,
    };
    Some((
        u16::from_be_bytes(*version),
        session,
        hosting,
        sharing,
        peer,
    ))
}

/// What a claim says: the session that made it, its number and the address
/// of its silo.
pub(crate) fn claimed(session: SessionId, ClaimNumber(number): ClaimNumber, peer: &[u8]) -> Bytes {
    let mut value = session.0.to_be_bytes().to_vec();
    value.extend_from_slice(&number.to_be_bytes());
    value.extend_from_slice(peer);
    value.into()
}

/// The session, number and address a [`claimed`] value carries.
pub(crate) fn claim_of(value: &[u8]) -> Option<(SessionId, ClaimNumber, &[u8])> {
    let (session, rest) = signature(value)?;
    let (number, peer) = rest.split_first_chunk::<8>()?;
    Some((session, ClaimNumber(u64::from_be_bytes(*number)), peer))
}

/// The directory's stream, one record per subject, each written only if it
/// is still what its writer believes.
#[derive(Debug, Clone)]
pub(crate) struct Ledger {
    jetstream: JetStream,
    stream: Stream,
    prefix: String,
    direct_get: String,
    timeout: Duration,
    marker_ttl: Duration,
    resend_every: Duration,
    resend_for: Duration,
    timer: Timer,
}

impl Ledger {
    /// [`request_timeout`](DirectoryConfig::request_timeout).
    pub(crate) const fn timeout(&self) -> Duration {
        self.timeout
    }

    pub(crate) fn now(&self) -> Duration {
        self.timer.now()
    }

    pub(crate) fn sleep(&self, limit: Duration) -> impl Future<Output = ()> + Send + use<> {
        self.timer.sleep(limit)
    }

    pub(crate) async fn open(
        jetstream: JetStream,
        settings: &DirectoryConfig,
        timer: Timer,
    ) -> Result<Self, DirectoryError> {
        let marker_ttl = settings.marker_ttl;
        let found = jetstream.get_stream(settings.stream.as_ref()).await;
        if outdated(&jetstream) {
            return Err(DirectoryError::OldServer);
        }
        let stream = match found {
            Ok(stream) => stream,
            Err(_missing) => jetstream
                .get_or_create_stream(stream::Config {
                    name: settings.stream.clone().into_owned(),
                    subjects: vec![format!("{}.>", settings.prefix)],
                    max_messages_per_subject: 1,
                    num_replicas: settings.replicas,
                    allow_direct: true,
                    allow_message_ttl: true,
                    allow_rollup: true,
                    subject_delete_marker_ttl: Some(marker_ttl),
                    ..Default::default()
                })
                .await
                .map_err(DirectoryError::Stream)?,
        };
        if outdated(&jetstream) {
            return Err(DirectoryError::OldServer);
        }
        let found = &stream.cached_info().config;
        let keeps = found.retention == RetentionPolicy::Limits
            && found.max_age.is_zero()
            && found.max_messages <= 0
            && found.max_bytes <= 0
            && found.max_messages_per_subject == 1;
        let expires = found.allow_message_ttl
            && found
                .subject_delete_marker_ttl
                .is_some_and(|ttl| !ttl.is_zero());
        if !(keeps && expires && found.allow_direct) {
            return Err(DirectoryError::Unsuitable);
        }
        Ok(Self {
            direct_get: format!("{}.DIRECT.GET.{}", settings.api_prefix, settings.stream),
            jetstream,
            stream,
            prefix: settings.prefix.clone().into_owned(),
            timeout: settings.request_timeout,
            marker_ttl,
            resend_every: settings.resend_every,
            resend_for: settings.resend_for,
            timer,
        })
    }

    pub(crate) fn session(&self, SessionId(id): SessionId) -> String {
        format!("{}.session.{id:016x}", self.prefix)
    }

    /// The subject telling which session runs under `name`.
    pub(crate) fn name(&self, name: &str) -> String {
        format!("{}.name.n{}", self.prefix, hex::encode(name))
    }

    /// The subject telling how the silo at `peer` stands in the cluster.
    pub(crate) fn member(&self, peer: &[u8]) -> String {
        format!("{}.member.m{}", self.prefix, hex::encode(peer))
    }

    /// The subject holding the turn at publishing presence.
    pub(crate) fn publisher(&self) -> String {
        format!("{}.publisher", self.prefix)
    }

    /// The subject holding the turn at sweeping.
    pub(crate) fn turn(&self) -> String {
        format!("{}.sweep", self.prefix)
    }

    /// The subjects of `kind`, claims or advertisements, under `rest`.
    pub(crate) fn under(&self, kind: &str, rest: &str) -> String {
        format!("{}.{kind}.{rest}", self.prefix)
    }

    /// What `subject` holds, as the stream's leader knows it.
    pub(crate) async fn read(&self, subject: &str) -> Result<Record, async_nats::Error> {
        match self.stream.get_last_raw_message_by_subject(subject).await {
            Ok(found) => Ok(record(found.sequence, &found.headers, found.payload)),
            Err(error) if error.kind() == LastRawMessageErrorKind::NoMessageFound => Ok(Record {
                sequence: 0,
                value: None,
            }),
            Err(error) => Err(error.into()),
        }
    }

    /// Write `value` to `subject`, for `ttl` if given, if its last message is
    /// still `expected`. Answers the new one.
    pub(crate) async fn write(
        &self,
        subject: &str,
        expected: u64,
        value: Bytes,
        ttl: Option<Duration>,
    ) -> Result<Result<u64, Outdated>, async_nats::Error> {
        let mut headers = HeaderMap::new();
        if let Some(ttl) = ttl {
            headers.insert("Nats-TTL", seconds(ttl));
        }
        self.append(subject, Some(expected), headers, value).await
    }

    /// Mark `subject` as gone, if its last message is still `expected` when
    /// given. The mark expires, and is a purge so that what is written over it
    /// meanwhile stands.
    pub(crate) async fn erase(
        &self,
        subject: &str,
        expected: Option<u64>,
    ) -> Result<Result<u64, Outdated>, async_nats::Error> {
        let mut headers = HeaderMap::new();
        headers.insert(OPERATION, PURGE);
        headers.insert("Nats-TTL", seconds(self.marker_ttl));
        self.append(subject, expected, headers, Bytes::new()).await
    }

    async fn append(
        &self,
        subject: &str,
        expected: Option<u64>,
        mut headers: HeaderMap,
        value: Bytes,
    ) -> Result<Result<u64, Outdated>, async_nats::Error> {
        if let Some(expected) = expected {
            headers.insert("Nats-Expected-Last-Subject-Sequence", expected.to_string());
        }
        let send = || {
            let (subject, headers, value) = (subject.to_owned(), headers.clone(), value.clone());
            async move {
                let sent = self.jetstream.publish_with_headers(subject, headers, value);
                sent.await?.await
            }
        };
        let deadline = self.timer.now().saturating_add(self.resend_for);
        match decided(&self.timer, deadline, self.resend_every, send).await {
            Ok(stored) => Ok(Ok(stored.sequence)),
            Err(error) if error.kind() == PublishErrorKind::WrongLastSequence => Ok(Err(Outdated)),
            Err(error) => Err(error.into()),
        }
    }

    /// Whether `session` ended for good.
    ///
    /// A trace of its end proves it, as no session starts twice. No trace at
    /// all proves nothing, since a server that is no longer the leader may
    /// miss a session: then this ends the session itself, which only
    /// succeeds if it left no trace anywhere, and keeps its silo from
    /// renewing it.
    pub(crate) async fn ended(&self, session: SessionId) -> Result<bool, async_nats::Error> {
        let subject = self.session(session);
        let found = self.read(&subject).await?;
        if found.value.is_some() {
            return Ok(false);
        }
        if found.sequence > 0 || self.erase(&subject, Some(0)).await?.is_ok() {
            return Ok(true);
        }
        // Somebody wrote it meanwhile: its mark, or the session itself.
        let found = self.read(&subject).await?;
        Ok(found.value.is_none() && found.sequence > 0)
    }

    /// End `session`, whatever its silo thinks.
    pub(crate) async fn end(&self, session: SessionId) -> Result<(), async_nats::Error> {
        self.erase(&self.session(session), None).await?.ok();
        Ok(())
    }

    /// End `session`, whose first write, of `value`, was not confirmed, unless
    /// it says something else, as then another silo runs it. If nothing is
    /// there, a mark keeps the write out, should it still arrive.
    pub(crate) async fn disown(
        &self,
        session: SessionId,
        value: &[u8],
        attempts: u32,
    ) -> Result<(), async_nats::Error> {
        let subject = self.session(session);
        for _ in 0..attempts {
            let found = self.read(&subject).await?;
            let ends = match &found.value {
                Some(written) => written == value,
                None => found.sequence == 0,
            };
            if !ends || self.erase(&subject, Some(found.sequence)).await?.is_ok() {
                return Ok(());
            }
        }
        Err("the session keeps changing".into())
    }

    /// Every message written from now on to a subject under one of `kinds`.
    pub(crate) async fn watch(&self, kinds: &[&str]) -> Result<Ordered, async_nats::Error> {
        let consumer = self
            .stream
            .create_consumer(OrderedConfig {
                filter_subjects: kinds
                    .iter()
                    .map(|kind| format!("{}.{kind}", self.prefix))
                    .collect(),
                deliver_policy: DeliverPolicy::New,
                ..Default::default()
            })
            .await?;
        Ok(consumer.messages().await?)
    }

    /// What every subject matching one of `filters` holds, as some server
    /// knows it, which may not be the latest. Subjects holding nothing are
    /// left out.
    pub(crate) async fn glance(
        &self,
        filters: &[String],
    ) -> Result<Vec<(String, Bytes)>, async_nats::Error> {
        let client = self.jetstream.client();
        let inbox = client.new_inbox();
        let mut answers = client.subscribe(inbox.clone()).await?;
        let filters = filters
            .iter()
            .map(|filter| format!("\"{filter}\""))
            .collect::<Vec<_>>()
            .join(",");
        let request = format!("{{\"multi_last\":[{filters}]}}");
        client
            .publish_with_reply(self.direct_get.clone(), inbox, request.into())
            .await?;
        let gather = async {
            let mut found = Vec::new();
            while let Some(answer) = answers.next().await {
                let status = answer.status.map(|status| status.as_u16());
                match status {
                    None | Some(200) => {}
                    Some(404) => return Ok(found),
                    Some(204) => {
                        let pending = answer
                            .headers
                            .as_ref()
                            .and_then(|headers| headers.get("Nats-Num-Pending"));
                        return if pending.is_none_or(|left| left.as_str() == "0") {
                            Ok(found)
                        } else {
                            Err("the lookup found too many records".into())
                        };
                    }
                    Some(status) => {
                        return Err(format!("the lookup failed with status {status}").into());
                    }
                }
                let Some(headers) = answer.headers else {
                    continue;
                };
                let Some(subject) = headers.get("Nats-Subject") else {
                    continue;
                };
                if let Some(value) = record(0, &headers, answer.payload).value {
                    found.push((subject.to_string(), value));
                }
            }
            Err("the client closed".into())
        };
        match select(pin!(gather), self.timer.sleep(self.timeout)).await {
            Either::Left((found, _)) => found,
            Either::Right(_) => Err("the lookup timed out".into()),
        }
    }

    /// Every record under `kind`, in one list.
    pub(crate) async fn walk(
        &self,
        kind: &str,
    ) -> Result<Vec<(String, Record)>, async_nats::Error> {
        let consumer = self
            .stream
            .create_consumer(OrderedConfig {
                filter_subject: format!("{}.{kind}.>", self.prefix),
                deliver_policy: DeliverPolicy::LastPerSubject,
                ..Default::default()
            })
            .await?;
        let mut left = consumer.cached_info().num_pending;
        let mut found = Vec::new();
        if left == 0 {
            return Ok(found);
        }
        let mut messages = consumer.messages().await?;
        while left > 0 {
            let message = match select(messages.next(), self.timer.sleep(self.timeout)).await {
                Either::Left((Some(message), _)) => message?,
                Either::Left((None, _)) => return Err("the list ended early".into()),
                Either::Right(_) => return Err("the list timed out".into()),
            };
            let info = message.info()?;
            let sequence = info.stream_sequence;
            left = info.pending;
            let headers = message.headers.clone().unwrap_or_default();
            found.push((
                message.subject.to_string(),
                record(sequence, &headers, message.payload.clone()),
            ));
        }
        Ok(found)
    }
}

fn seconds(ttl: Duration) -> String {
    let whole = ttl
        .as_secs()
        .saturating_add(u64::from(ttl.subsec_nanos() > 0));
    whole.max(1).to_string()
}

pub(crate) fn record(sequence: u64, headers: &HeaderMap, payload: Bytes) -> Record {
    let gone = headers.get(OPERATION).is_some() || headers.get(EXPIRED).is_some();
    Record {
        sequence,
        value: (!gone).then_some(payload),
    }
}

#[cfg(test)]
mod tests {
    use core::pin::pin;
    use core::time::Duration;

    use async_nats::HeaderMap;
    use async_nats::jetstream;
    use bytes::Bytes;
    use futures_util::future::join_all;
    use futures_util::future::select;
    use rstest::rstest;
    use teatro::system::ClaimNumber;
    use teatro::system::Hosting;
    use teatro::system::Sharing;
    use teatro_fixtures::Nats;
    use teatro_fixtures::nats;
    use teatro_tokio::Tokio;

    use super::Ledger;
    use super::SessionId;
    use super::advert_of;
    use super::advertised;
    use super::claim_of;
    use super::claimed;
    use super::seconds;
    use super::signature;
    use super::signed;
    use crate::directory::DirectoryConfig;
    use crate::timer::Timer;

    /// How many records the glances of the test gather, how many it takes, and
    /// how many writers replace the records meanwhile.
    const SUBJECTS: usize = 200;
    const GLANCES: usize = 100;
    const WRITERS: usize = 8;

    /// Replace each of `subjects`, one after the other, over and over.
    async fn replacing_all(ledger: &Ledger, subjects: &[String]) {
        for subject in subjects.iter().cycle() {
            let value = Bytes::from_static(b"draining");
            let replaced = ledger.append(subject, None, HeaderMap::new(), value).await;
            assert!(matches!(replaced, Ok(Ok(_))), "{replaced:?}");
        }
    }

    #[test]
    fn signatures_read_back_what_was_signed() {
        for peer in [&b""[..], b"\0silo"] {
            let value = signed(SessionId(u64::MAX - 1), peer);
            assert_eq!(signature(&value), Some((SessionId(u64::MAX - 1), peer)));
        }
    }

    #[test]
    fn claims_read_back_what_was_claimed() {
        let (session, number) = (SessionId(u64::MAX - 1), ClaimNumber(7));
        let value = claimed(session, number, b"\0silo");
        assert_eq!(claim_of(&value), Some((session, number, &b"\0silo"[..])));
        assert_eq!(signature(&value).map(|(session, _)| session), Some(session));
    }

    /// The bytes are what silos of other versions wrote and read, where 0 and
    /// 1 are all that was written before advertisements said how they share.
    #[test]
    fn advertisements_keep_their_encoding() {
        let session = SessionId(0x0304_0506_0708_090a);
        for (state, hosting, sharing) in [
            (0, Hosting::Open, Sharing::One),
            (1, Hosting::Draining, Sharing::One),
            (2, Hosting::Open, Sharing::Each),
            (3, Hosting::Draining, Sharing::Each),
        ] {
            let mut value = vec![1, 2, 3, 4, 5, 6, 7, 8, 9, 10, state];
            value.extend_from_slice(b"\0silo");
            let drains = hosting == Hosting::Draining;
            let written = advertised(0x0102, session, drains, sharing, b"\0silo");
            assert_eq!(written, value, "{hosting:?} {sharing:?}");
            let read = Some((0x0102, session, hosting, sharing, &b"\0silo"[..]));
            assert_eq!(advert_of(&value), read, "{state}");
        }
        assert_eq!(advert_of(b"12session.\x04silo"), None);
    }

    #[test]
    fn values_too_short_carry_no_signature() {
        assert_eq!(signature(b"1234567"), None);
        assert_eq!(claim_of(b"123456781234567"), None);
    }

    #[test]
    fn time_to_live_rounds_up_to_whole_seconds_of_at_least_one() {
        assert_eq!(seconds(Duration::ZERO), "1");
        assert_eq!(seconds(Duration::from_millis(1)), "1");
        assert_eq!(seconds(Duration::from_millis(1_001)), "2");
        assert_eq!(seconds(Duration::from_secs(3)), "3");
        assert_eq!(seconds(Duration::MAX), u64::MAX.to_string());
    }

    /// A record replaced while a server gathers what it holds is seen as it was
    /// or as it is, and never left out, nor does it end the list early: a
    /// lookup that missed an advertisement would find nobody to host a grain.
    #[rstest]
    #[tokio::test]
    async fn glances_miss_no_record_replaced_meanwhile(#[future(awt)] nats: Option<Nats>) {
        let Some(server) = nats else { return };
        let ledger = Ledger::open(
            jetstream::new(server.connect().await),
            &DirectoryConfig::default(),
            Timer::new(&Tokio::current().unwrap()),
        )
        .await
        .unwrap();
        let subjects: Vec<_> = (0..SUBJECTS)
            .map(|at| ledger.under("advert", &format!("a.{at}.any")))
            .collect();
        for subject in &subjects {
            let value = Bytes::from_static(b"open");
            let stored = ledger.append(subject, None, HeaderMap::new(), value).await;
            assert!(matches!(stored, Ok(Ok(_))), "{stored:?}");
        }
        let glancing = async {
            for time in 0..GLANCES {
                let found = ledger.glance(&[ledger.under("advert", "a.*.any")]).await;
                let found = found.unwrap().len();
                assert_eq!(found, SUBJECTS, "glance {time}");
            }
        };
        let writers = join_all((0..WRITERS).map(|_| replacing_all(&ledger, &subjects)));
        select(pin!(glancing), pin!(writers)).await;
    }
}

//! The wire identity of what teatro's own interfaces and frames put on the
//! wire, pinned in snapshots: a silo of another version of teatro must
//! recognise every fingerprint and read every byte.
//!
//! Run `cargo insta review` (or the tests with `INSTA_UPDATE=always`) to
//! accept a change that is meant.

use core::num::NonZeroU64;
use core::num::NonZeroU128;
use core::time::Duration;

use serde::Deserialize;
use serde::Serialize;
use teatro::Anywhere;
use teatro::CallError;
use teatro::Refusal;
use teatro::runtime::Fingerprint;
use teatro::system::Continuation;
use teatro::system::Delist;
use teatro::system::Delivery;
use teatro::system::Enlist;
use teatro::system::Frame;
use teatro::system::Header;
use teatro::system::Kind;
use teatro::system::Presence;
use teatro::system::ReminderName;
use teatro::system::Roster;
use teatro::system::Schedule;
use teatro::system::Silos;
use teatro::system::StreamApi;
use teatro::system::Subscribe;
use teatro::system::SubscriberType;
use teatro::system::SubscribersApi;
use teatro::system::Superseded;
use teatro::system::Term;
use teatro::system::Topic;
use teatro::system::TopicApi;
use teatro::system::TraceContext;
use teatro::system::Unsubscribe;
use teatro::system::Wanted;
use teatro_postcard::Postcard;
use teatro_silo::ArmEncoded;
use teatro_silo::Disarm;
use teatro_silo::Due;
use teatro_silo::Firing;
use teatro_silo::FiringConfig;
use teatro_silo::NotArmed;
use teatro_silo::Pacing;
use teatro_silo::RemindersApi;
use teatro_test::wire::CodecCheck;
use teatro_test::wire::Encodings;
use teatro_test::wire::WireCatalog;

enum Chatter {}

impl Topic for Chatter {
    const NAMESPACE: &'static str = "test.system.chatter";
    type Key = u32;
    type Item = u32;
}

#[teatro::interface(
    name = "test.system.listener",
    version = 1,
    key = u32,
    placement = Anywhere,
    derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize),
)]
trait ListenerApi {
    #[callback]
    fn heard(item: u32);
}

impl From<(u8, u32)> for Heard {
    fn from((_, item): (u8, u32)) -> Self {
        Self { item }
    }
}

impl Delivery<Chatter> for Heard {
    type Context = u8;
}

#[test]
fn the_interfaces_of_a_topic_keep_their_fingerprints() {
    let wire = WireCatalog::new()
        .interface::<TopicApi<Chatter>>()
        .interface::<TopicApi<Silos<u8>>>()
        .interface::<StreamApi<Chatter>>()
        .interface::<SubscribersApi<Chatter, ListenerApi, Heard>>()
        .render();

    insta::assert_snapshot!(wire);
}

fn postcard() -> CodecCheck<Postcard> {
    CodecCheck::builder().codec(Postcard).build()
}

fn header(kind: Kind) -> Header {
    Header {
        interface: Fingerprint::from(0x0123_4567_89ab_cdef),
        version: 2,
        message: Fingerprint::from(0xfedc_ba98_7654_3210),
        kind,
        ttl: Some(Duration::new(30, 5)),
        waits: Some(Duration::new(2, 7)),
        leave: Some(Duration::new(1, 9)),
        hops: 1,
        trace: Some(TraceContext {
            trace: NonZeroU128::MIN.saturating_add(0x0102_0304_0506_0708_090a_0b0c_0d0e_0f0f),
            span: NonZeroU64::MIN.saturating_add(0x1112_1314_1516_1717),
            flags: 1,
        }),
    }
}

fn frame(kind: Kind) -> Frame<Vec<u8>, u8> {
    Frame {
        header: header(kind),
        key: vec![7],
        payload: vec![1, 2, 3],
        continuation: Some(Continuation {
            interface: Fingerprint::from(0x1111_2222_3333_4444),
            version: 3,
            key: vec![8],
            message: Fingerprint::from(0x5555_6666_7777_8888),
            context: vec![9, 9],
            wanted: Wanted::Reply,
        }),
        peer: Some(4),
        id: None,
    }
}

fn acknowledged() -> Frame<Vec<u8>, u8> {
    let mut frame = frame(Kind::Send);
    if let Some(continuation) = &mut frame.continuation {
        continuation.wanted = Wanted::Acknowledgement;
    }
    frame
}

#[test]
fn frames_keep_their_encoding() {
    let encodings = [
        Kind::Send,
        Kind::Call(1),
        Kind::Reply(1),
        Kind::NoReply(1, CallError::Refused(Refusal::Other)),
        Kind::NoReply(1, CallError::Refused(Refusal::Full)),
        Kind::NoReply(1, CallError::NoReply),
        Kind::Outcome,
        Kind::NoOutcome(CallError::Refused(Refusal::Other)),
        Kind::NoOutcome(CallError::Refused(Refusal::Full)),
        Kind::NoOutcome(CallError::NoReply),
        Kind::Moved,
    ]
    .into_iter()
    .fold(Encodings::new(postcard()), |encodings, kind| {
        encodings.sample(&format!("{kind:?}"), &frame(kind))
    })
    .sample("wanting an acknowledgement", &acknowledged())
    .sample(
        "bare frame",
        &Frame::<Vec<u8>, u8> {
            header: Header {
                ttl: None,
                waits: None,
                leave: None,
                trace: None,
                ..header(Kind::Send)
            },
            key: vec![],
            payload: vec![],
            continuation: None,
            peer: None,
            id: None,
        },
    );

    insta::assert_snapshot!(encodings.render());
}

#[test]
fn the_messages_of_a_topic_keep_their_encoding() {
    let encodings = Encodings::new(postcard())
        .sample("publish", &teatro::system::Publish::<Chatter>(300))
        .sample(
            "enlist",
            &Enlist(SubscriberType::of::<Chatter, ListenerApi, Heard>()),
        )
        .sample(
            "delist",
            &Delist(SubscriberType::of::<Chatter, ListenerApi, Heard>()),
        )
        .sample(
            "subscribe",
            &Subscribe {
                subscriber: 5_u32,
                context: 6_u8,
            },
        )
        .sample("unsubscribe", &Unsubscribe { subscriber: 5_u32 })
        .sample("roster", &Roster::<u32, u8>::default())
        .sample("roster reply", &vec![(5_u32, 6_u8), (7, 8)]);

    insta::assert_snapshot!(encodings.render());
}

#[test]
fn what_silos_and_reminders_store_or_publish_keeps_its_encoding() {
    let encodings = Encodings::new(postcard())
        .sample(
            "silo joined",
            &Presence::Joined {
                silo: 3_u8,
                revision: 300,
            },
        )
        .sample(
            "silo left",
            &Presence::Left {
                silo: 3_u8,
                revision: 300,
            },
        )
        .sample("lease term", &Term(300))
        .sample("silo superseded", &Superseded)
        .sample("reminder once", &Schedule::once(Duration::new(60, 7)))
        .sample("reminder every", &Schedule::every(Duration::new(60, 7)))
        .sample("reminder name", &ReminderName::new("water the plants"));

    insta::assert_snapshot!(encodings.render());
}

#[test]
fn the_interface_of_reminder_grains_keeps_its_fingerprints() {
    let wire = WireCatalog::new()
        .interface::<RemindersApi<ListenerApi>>()
        .render();

    insta::assert_snapshot!(wire);
}

/// The table they are stored with is pinned by a test of `teatro-silo`.
#[test]
fn the_messages_of_reminder_grains_keep_their_encoding() {
    let firings = FiringConfig::builder()
        .retry_every(Duration::from_secs(1))
        .retry_max(Duration::from_secs(300))
        .ack_wait(Duration::from_secs(30))
        .build();
    let arm = ArmEncoded {
        name: ReminderName::new("water the plants"),
        schedule: Schedule::every(Duration::new(3600, 0)).starting_after(Duration::new(60, 7)),
        ttl: Some(Duration::new(5, 9)),
        pacing: Pacing::FixedDelay,
        firings,
        message: 0x0123_4567_89ab_cdef,
        payload: vec![1, 2, 3],
    };
    let encodings = Encodings::new(postcard())
        .sample("arm encoded", &arm)
        .sample(
            "disarm",
            &Disarm {
                name: ReminderName::new("water the plants"),
            },
        )
        .sample("due", &Due)
        .sample(
            "firing",
            &Firing {
                name: ReminderName::new("water the plants"),
                armed: 300,
                number: 301,
            },
        )
        .sample("not armed", &NotArmed);

    insta::assert_snapshot!(encodings.render());
}

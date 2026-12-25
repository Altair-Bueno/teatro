//! A stage checking its codec fails the turns whose messages, keys or
//! replies could not cross a silo, naming what could not, and leaves alone
//! what never crosses one.

use core::future::Future;
use core::future::ready;
use core::time::Duration;

use serde::Deserialize;
use serde::Deserializer;
use serde::Serialize;
use teatro::Anywhere;
use teatro::Grain;
use teatro::GrainId;
use teatro::Interfaces;
use teatro::LocalCaller;
use teatro::LocalDispatch;
use teatro::LocalHandle;
use teatro::LocalMessenger;
use teatro::NoReply;
use teatro::SiloOnly;
use teatro::Virtual;
use teatro::system::LocalSetReminder;
use teatro::system::ReminderName;
use teatro::system::Schedule;
use teatro::system::SetReminderApi;
use teatro::system::Start;
use teatro_postcard::Postcard;
use teatro_test::Stage;
use teatro_test::wire::CodecCheck;

/// Serialises, but never deserialises.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
struct OneWay;

impl<'de> Deserialize<'de> for OneWay {
    fn deserialize<D: Deserializer<'de>>(_: D) -> Result<Self, D::Error> {
        Err(serde::de::Error::custom("one way only"))
    }
}

#[teatro::interface(
    name = "test.codec.crier",
    version = 1,
    key = u8,
    placement = Anywhere,
    derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize),
)]
trait CrierApi {
    /// Shout "hear ye" `times` times at crier `to`.
    fn cry(to: u8, times: u8);
    /// Take `words` from another crier.
    fn hear(words: String);
    /// Repeat everything heard so far.
    fn repeat() -> String;
    /// Take what never decodes.
    fn post(letter: OneWay);
    /// Ask crier `to` to repeat what it heard.
    fn ask(to: u8);
    /// Remind itself to take what never decodes.
    fn remember();
    /// Remember a note that never leaves the silo.
    #[silo_only]
    fn note(scrap: Scrap);
}

/// A note longer than any frame of the tests.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
struct Scrap(String);

#[derive(Debug, Default, LocalDispatch, Interfaces)]
#[interfaces]
struct Crier {
    heard: String,
}

impl Grain for Crier {
    type Interface = CrierApi;
    type Error = NoReply;
}

impl Virtual for Crier {}

impl<C: LocalMessenger<CrierApi, Hear>> LocalHandle<Cry, C> for Crier {
    async fn handle(&mut self, Cry { to, times }: Cry, cx: &mut C) -> Result<(), NoReply> {
        let words = "hear ye ".repeat(usize::from(times));
        cx.send(&GrainId::new(to), Hear { words })
            .await
            .map_err(|_| NoReply)
    }
}

impl<C> LocalHandle<Hear, C> for Crier {
    fn handle(
        &mut self,
        Hear { words }: Hear,
        _: &mut C,
    ) -> impl Future<Output = Result<(), NoReply>> {
        self.heard.push_str(&words);
        ready(Ok(()))
    }
}

impl<C> LocalHandle<Repeat, C> for Crier {
    fn handle(
        &mut self,
        Repeat: Repeat,
        _: &mut C,
    ) -> impl Future<Output = Result<String, NoReply>> {
        ready(Ok(self.heard.clone()))
    }
}

impl<C> LocalHandle<Post, C> for Crier {
    fn handle(
        &mut self,
        Post { .. }: Post,
        _: &mut C,
    ) -> impl Future<Output = Result<(), NoReply>> {
        ready(Ok(()))
    }
}

impl<C> LocalHandle<Note, C> for Crier {
    fn handle(
        &mut self,
        Note { scrap }: Note,
        _: &mut C,
    ) -> impl Future<Output = Result<(), NoReply>> {
        self.heard.push_str(&scrap.0);
        ready(Ok(()))
    }
}

fn crier() -> Stage<Crier, (), CodecCheck<Postcard>> {
    Stage::new(1).codec_check(
        CodecCheck::builder()
            .codec(Postcard)
            .frame_limit(16)
            .build(),
    )
}

#[test]
fn messages_within_the_frame_limit_pass() {
    let mut stage = crier();

    stage
        .on(Cry { to: 2, times: 1 })
        .sends(
            &GrainId::<CrierApi>::new(2),
            Hear {
                words: String::from("hear ye "),
            },
        )
        .replies(())
        .run();
}

#[test]
#[should_panic(
    expected = "the message `kit::codec::Hear` cannot be encoded within the frame limit of 16 bytes"
)]
fn a_message_sent_over_the_frame_limit_fails_the_turn() {
    let words = "hear ye ".repeat(3);
    crier()
        .on(Cry { to: 2, times: 3 })
        .sends(&GrainId::<CrierApi>::new(2), Hear { words })
        .replies(())
        .run();
}

#[test]
#[should_panic(
    expected = "the message `kit::codec::Hear` cannot be encoded within the frame limit of 16 bytes"
)]
fn a_message_received_over_the_frame_limit_fails_the_turn() {
    crier()
        .on(Hear {
            words: String::from("hear ye, hear ye, hear ye"),
        })
        .replies(())
        .run();
}

#[test]
#[should_panic(
    expected = "the reply `alloc::string::String` cannot be encoded within the frame limit of 16 bytes"
)]
fn a_reply_over_the_frame_limit_fails_the_turn() {
    let mut stage = crier();
    for _ in 0..3 {
        stage
            .on(Hear {
                words: String::from("hear ye"),
            })
            .replies(())
            .run();
    }
    stage.on(Repeat).run();
}

#[test]
#[should_panic(expected = "the message `kit::codec::Post` does not decode from its encoding")]
fn a_message_that_does_not_decode_back_fails_the_turn() {
    crier().on(Post { letter: OneWay }).replies(()).run();
}

#[test]
fn silo_only_messages_are_not_checked() {
    let mut stage = crier();

    stage
        .on(Note {
            scrap: Scrap(String::from("a note far longer than any frame")),
        })
        .replies(())
        .run();
}

impl<C: LocalCaller<CrierApi, Repeat>> LocalHandle<Ask, C> for Crier {
    async fn handle(&mut self, Ask { to }: Ask, cx: &mut C) -> Result<(), NoReply> {
        let pending = cx
            .call(&GrainId::new(to), Repeat)
            .await
            .map_err(|_| NoReply)?;
        self.heard = pending.await?;
        Ok(())
    }
}

const LETTER: ReminderName = ReminderName::new("letter");

impl<C: LocalSetReminder<Self>> LocalHandle<Remember, C> for Crier {
    async fn handle(&mut self, Remember: Remember, cx: &mut C) -> Result<(), NoReply> {
        cx.remind(
            LETTER,
            Schedule::once(Duration::ZERO),
            Post { letter: OneWay },
        )
        .await?;
        Ok(())
    }
}

#[test]
#[should_panic(
    expected = "the reply `alloc::string::String` cannot be encoded within the frame limit of 16 bytes"
)]
fn a_reply_to_a_call_over_the_frame_limit_fails_the_turn() {
    crier()
        .on(Ask { to: 2 })
        .calls(
            &GrainId::<CrierApi>::new(2),
            Repeat,
            Ok("hear ye ".repeat(3)),
        )
        .replies(())
        .run();
}

#[test]
#[should_panic(expected = "the message `test.codec.crier.post` does not decode from its encoding")]
fn a_reminder_whose_message_does_not_decode_back_fails_the_turn() {
    crier()
        .on(Remember)
        .sets_reminder(LETTER, Schedule::once(Duration::ZERO))
        .replies(())
        .run();
}

#[test]
#[should_panic(expected = "the codec check cannot see the message of reminder")]
fn a_reminder_a_catch_all_accepts_fails_the_turn() {
    crier().on(Remember).accepts(|_| true).replies(()).run();
}

#[test]
#[should_panic(expected = "the codec check cannot see the message of reminder")]
fn a_reminder_expected_as_a_call_on_the_silo_fails_the_turn() {
    type CrierReminder = SetReminderApi<CrierApi, <Crier as Interfaces>::Mailbox>;
    type CrierStart = Start<CrierApi, <Crier as Interfaces>::Mailbox>;
    crier()
        .on(Remember)
        .calls_on_silo_where::<CrierReminder, CrierStart>(
            &(GrainId::new(1), LETTER),
            |_| true,
            Ok(()),
        )
        .replies(())
        .run();
}

/// A capability on its silo, whose messages no codec encodes.
#[teatro::interface(name = "test.codec.lantern", version = 1, key = u8, placement = SiloOnly)]
trait LanternApi {
    /// Light the lantern with `flame`.
    fn light(flame: Flame) -> u8;
}

/// What no codec encodes.
#[derive(Debug)]
struct Flame(&'static str);

#[derive(Debug, Default, LocalDispatch)]
struct Lantern;

impl Grain for Lantern {
    type Interface = LanternApi;
    type Error = NoReply;
}

impl<C> LocalHandle<Light, C> for Lantern {
    fn handle(
        &mut self,
        Light { flame }: Light,
        _: &mut C,
    ) -> impl Future<Output = Result<u8, NoReply>> {
        ready(Ok(u8::try_from(flame.0.len()).unwrap_or(u8::MAX)))
    }
}

#[test]
fn capabilities_on_their_silo_are_not_checked() {
    Stage::<Lantern>::new(1)
        .codec_check(CodecCheck::builder().codec(Postcard).frame_limit(1).build())
        .on(Light {
            flame: Flame("a flame far longer than any frame"),
        })
        .replies(33)
        .run();
}

//! A stage checking its codec fails the turns whose messages, keys or
//! replies could not cross a silo, naming what could not, and leaves alone
//! what never crosses one.

use core::future::Future;
use core::future::ready;

use serde::Deserialize;
use serde::Deserializer;
use serde::Serialize;
use teatro::Anywhere;
use teatro::Dispatch;
use teatro::Grain;
use teatro::GrainId;
use teatro::Handle;
use teatro::Messenger;
use teatro::NoReply;
use teatro::Virtual;
use teatro::runtime::Postcard;
use teatro_test::CodecCheck;
use teatro_test::Stage;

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
    /// Remember a note that never leaves the silo.
    #[local]
    fn note(scrap: Scrap);
}

/// A note longer than any frame of the tests.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
struct Scrap(String);

#[derive(Debug, Default, Dispatch)]
struct Crier {
    heard: String,
}

impl Grain for Crier {
    type Interface = CrierApi;
    type Error = NoReply;
}

impl Virtual for Crier {}

impl<C: Messenger<CrierApi, Hear> + Send> Handle<Cry, C> for Crier {
    async fn handle(&mut self, Cry { to, times }: Cry, cx: &mut C) -> Result<(), NoReply> {
        let words = "hear ye ".repeat(usize::from(times));
        cx.send(&GrainId::new(to), Hear { words })
            .await
            .map_err(|_| NoReply)
    }
}

impl<C: Send> Handle<Hear, C> for Crier {
    fn handle(
        &mut self,
        Hear { words }: Hear,
        _: &mut C,
    ) -> impl Future<Output = Result<(), NoReply>> + Send {
        self.heard.push_str(&words);
        ready(Ok(()))
    }
}

impl<C: Send> Handle<Repeat, C> for Crier {
    fn handle(
        &mut self,
        Repeat: Repeat,
        _: &mut C,
    ) -> impl Future<Output = Result<String, NoReply>> + Send {
        ready(Ok(self.heard.clone()))
    }
}

impl<C: Send> Handle<Post, C> for Crier {
    fn handle(
        &mut self,
        Post { .. }: Post,
        _: &mut C,
    ) -> impl Future<Output = Result<(), NoReply>> + Send {
        ready(Ok(()))
    }
}

impl<C: Send> Handle<Note, C> for Crier {
    fn handle(
        &mut self,
        Note { scrap }: Note,
        _: &mut C,
    ) -> impl Future<Output = Result<(), NoReply>> + Send {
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
    expected = "the message `codec::Hear` cannot be encoded within the frame limit of 16 bytes"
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
    expected = "the message `codec::Hear` cannot be encoded within the frame limit of 16 bytes"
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
#[should_panic(expected = "the message `codec::Post` does not decode from its encoding")]
fn a_message_that_does_not_decode_back_fails_the_turn() {
    crier().on(Post { letter: OneWay }).replies(()).run();
}

#[test]
fn local_messages_are_not_checked() {
    let mut stage = crier();

    stage
        .on(Note {
            scrap: Scrap(String::from("a note far longer than any frame")),
        })
        .replies(())
        .run();
}

//! What `Hello` does with its messages, each turn run on a stage.

use hello_world::Greet;
use hello_world::Greetings;
use hello_world::Hello;
use teatro_postcard::Postcard;
use teatro_test::Stage;
use teatro_test::wire::CodecCheck;

#[test]
fn a_greeting_names_the_grain_and_is_counted() {
    let mut stage = Stage::<Hello>::new("Alice".to_owned())
        // Fails the test if a message or reply could not cross silos.
        .codec_check(CodecCheck::builder().codec(Postcard).build());

    stage
        .on(Greet)
        .replies("Hello, Alice! This is greeting #1.".to_owned())
        .run();
    stage
        .on(Greet)
        .replies("Hello, Alice! This is greeting #2.".to_owned())
        .run();

    stage.on(Greetings).replies(2).only_reads().run();
}

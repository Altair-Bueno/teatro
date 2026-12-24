//! What `User` does with its messages, each turn run on a stage.

use chat_room::Chat;
use chat_room::Heard;
use chat_room::Inbox;
use chat_room::Join;
use chat_room::Leave;
use chat_room::Line;
use chat_room::Show;
use chat_room::TerminalApi;
use chat_room::User;
use chat_room::UserApi;
use teatro::grain::GrainId;
use teatro_test::Stage;

#[test]
fn joining_and_leaving_change_the_subscription_to_the_room() {
    let mut stage = Stage::<User>::new("bob".to_owned());
    let me = GrainId::<UserApi>::new("bob".to_owned());
    let room = "rust".to_owned();

    stage
        .on(Join { room: room.clone() })
        .subscribes::<Chat, Heard, _>(room.clone(), &me, room.clone())
        .replies(())
        .run();
    stage
        .on(Leave { room: room.clone() })
        .unsubscribes::<Chat, Heard, _>(room, &me)
        .replies(())
        .run();
}

#[test]
fn a_line_heard_is_shown_and_kept() {
    let mut stage = Stage::<User>::new("bob".to_owned());
    let room = "rust".to_owned();
    let line = Line {
        from: "alice".to_owned(),
        text: "hi".to_owned(),
    };

    stage
        .on(Heard {
            room: room.clone(),
            line: line.clone(),
        })
        .calls_on_silo::<TerminalApi, _>(
            &(),
            Show {
                user: "bob".to_owned(),
                room: room.clone(),
                line: line.clone(),
            },
            Ok(()),
        )
        .replies(())
        .run();

    stage
        .on(Inbox)
        .replies(vec![(room, line)])
        .only_reads()
        .run();
}

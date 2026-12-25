//! A silo that hosts the chat, and a prompt to act as its users.

#![allow(
    clippy::unused_async_trait_impl,
    reason = "teaching code: every handler is a plain `async fn`"
)]

use core::error::Error;
use core::iter::once;
use core::ops::ControlFlow;
use core::time::Duration;
use std::io::Write as _;
use std::io::stdout;

use chat_room::Chat;
use chat_room::Heard;
use chat_room::Line;
use chat_room::Show;
use chat_room::TerminalApi;
use chat_room::User;
use chat_room::UserApi;
use chat_room::UserRef;
use teatro::Dispatch;
use teatro::grain::Grain;
use teatro::grain::Handle;
use teatro::messaging::NoReply;
use teatro::system::topic::Publish;
use teatro::system::topic::TopicApi;
use teatro_silo::lifecycle::DrainConfig;
use teatro_silo::part::Pinned;
use teatro_silo::part::SiloOf;
use teatro_silo::part::Stored;
use teatro_silo::part::Topic;
use teatro_silo::silo::Client;
use teatro_silo::store::MemoryStores;
use teatro_tokio::Tokio;
use tokio::sync::mpsc;
use tokio::sync::mpsc::UnboundedReceiver;
use tokio::sync::mpsc::UnboundedSender;
use tracing::info;

/// How long `/wait` waits for lines still on their way to their users.
const WAIT: Duration = Duration::from_millis(200);

const HELP: &str = "\
/as NAME          act as a user
/join ROOM        receive what is said in a room
/leave ROOM       stop receiving it
/say ROOM TEXT    say something in a room
/read             list what the user received so far
/wait             give lines on their way time to arrive
/quit             stop";

// How users reach the terminal: a grain pinned to this silo sends the prompt
// what they receive, so the library knows nothing about terminals.
#[derive(Dispatch)]
struct Terminal {
    events: UnboundedSender<String>,
}

impl Grain for Terminal {
    type Interface = TerminalApi;
    type Error = NoReply;
}

impl teatro::grain::Pinned for Terminal {}

impl<C> Handle<Show, C> for Terminal {
    async fn handle(&mut self, Show { user, room, line }: Show, _: &mut C) -> Result<(), NoReply> {
        let sent = self.events.send(received(&user, &room, &line));
        sent.map_err(|_closed| NoReply)
    }
}

/// How a line that `user` received in `room` is shown.
fn received(user: &str, room: &str, line: &Line) -> String {
    format!("[{user}] #{room} {}: {}", line.from, line.text)
}

teatro_silo::silo! {
    struct Node on Tokio {
        users: stored UserApi => User in MemoryStores,
        terminal: pinned TerminalApi => Terminal,
        // The rooms. Every type of grain that may listen is named here, not by
        // publishers.
        chat: topic Chat to [UserApi with Heard] in MemoryStores,
    }
}

type Failure = Box<dyn Error + Send + Sync>;

#[tokio::main]
async fn main() -> Result<(), Failure> {
    tracing_subscriber::fmt()
        .compact()
        .without_time()
        .with_target(false)
        .init();
    // What users receive, on its way to the prompt.
    let (events, mut shown) = mpsc::unbounded_channel();
    let node = Node {
        users: Stored::new(MemoryStores),
        terminal: Pinned::new(Terminal { events }),
        chat: Topic::new(MemoryStores),
    };
    let running = node.start(Tokio::current()?)?;

    let ran = run(running.client(), &mut shown).await;

    let drained = running.drain(DrainConfig::default()).await;
    // What users received while the silo drained.
    let printed = core::iter::from_fn(|| shown.try_recv().ok())
        .try_for_each(|line| writeln!(stdout(), "{line}"));
    ran?;
    printed?;
    if !drained.is_clean() {
        return Err(format!("the silo did not drain cleanly: {drained:?}").into());
    }
    info!("silo drained");
    Ok(())
}

/// Run the commands typed, and print what users receive meanwhile.
async fn run(
    client: Client<SiloOf<Node>>,
    shown: &mut UnboundedReceiver<String>,
) -> Result<(), Failure> {
    // The user the commands act as.
    let mut acting = None;
    // A command that no grain answered ends the program.
    example_prompt::run(
        "> ".to_owned(),
        HELP,
        shown,
        async |input: &str| match command(&client, &mut acting, input).await {
            Ok(ControlFlow::Continue(answer)) => ControlFlow::Continue(answer),
            Ok(ControlFlow::Break(())) => ControlFlow::Break(Ok(())),
            Err(failed) => ControlFlow::Break(Err(failed)),
        },
    )
    .await?
    .unwrap_or(Ok(()))
}

/// Run one command of the user `acting`: what to answer, or a break to stop.
async fn command<'c>(
    client: &'c Client<SiloOf<Node>>,
    acting: &mut Option<UserRef<&'c Client<SiloOf<Node>>>>,
    input: &str,
) -> Result<ControlFlow<(), String>, Failure> {
    let (command, rest) = split(input);
    let answer = match (command, rest, acting.as_mut()) {
        ("/quit", "", _) => return Ok(ControlFlow::Break(())),
        ("/wait", "", _) => {
            tokio::time::sleep(WAIT).await;
            String::new()
        }
        ("/as", name, _) if !name.is_empty() => {
            *acting = Some(client.grain::<UserApi>(name));
            String::new()
        }
        ("/join" | "/leave" | "/say" | "/read", _, None) => {
            "Say who you are first: /as NAME".to_owned()
        }
        ("/join", room, Some(user)) if !room.is_empty() => {
            user.join(room.to_owned()).await?;
            String::new()
        }
        ("/leave", room, Some(user)) if !room.is_empty() => {
            user.leave(room.to_owned()).await?;
            String::new()
        }
        ("/say", said, Some(user)) => match split(said) {
            (_, "") => HELP.to_owned(),
            (room, text) => {
                // The publisher: it names a room and no listener.
                let line = Line {
                    from: user.id().key().clone(),
                    text: text.to_owned(),
                };
                let mut room = client.grain::<TopicApi<Chat>>(room);
                room.publish(Publish(line)).await?;
                String::new()
            }
        },
        ("/read", "", Some(user)) => {
            let inbox = user.inbox().await?;
            let name = user.id().key();
            let count = format!("{name} received {} lines.", inbox.len());
            let lines = inbox.iter().map(|(room, line)| received(name, room, line));
            once(count).chain(lines).collect::<Vec<_>>().join("\n")
        }
        _ => HELP.to_owned(),
    };
    Ok(ControlFlow::Continue(answer))
}

/// The first word of `input` and what follows it.
fn split(input: &str) -> (&str, &str) {
    let input = input.trim();
    let (first, rest) = input.split_once(' ').unwrap_or((input, ""));
    (first, rest.trim_start())
}

//! A silo that hosts the chat, and a prompt to act as its users.

use core::error::Error;
use core::future::Future;
use core::future::ready;
use core::iter::once;
use core::ops::ControlFlow;
use core::time::Duration;
use std::io::Write as _;
use std::io::stdout;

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
use teatro::Dispatch;
use teatro::grain::Grain;
use teatro::grain::GrainId;
use teatro::grain::Handle;
use teatro::grain::Pinned;
use teatro::messaging::NoReply;
use teatro::system::spawn::SpawnApi;
use teatro::system::topic::Publish;
use teatro::system::topic::SubscribersApi;
use teatro::system::topic::TopicApi;
use teatro_silo::binding::SendTask;
use teatro_silo::cluster::Standalone;
use teatro_silo::host::Host;
use teatro_silo::host::HostConfig;
use teatro_silo::host::Stored;
use teatro_silo::host::StoredConfig;
use teatro_silo::lifecycle::Boot;
use teatro_silo::lifecycle::DrainConfig;
use teatro_silo::shared;
use teatro_silo::silo::Client;
use teatro_silo::silo::Cx;
use teatro_silo::silo::Silo;
use teatro_silo::silo::SiloConfig;
use teatro_silo::store::MemoryStores;
use teatro_silo::topic::Subscribers;
use teatro_silo::topic::TopicConfig;
use teatro_silo::topic::TopicHosts;
use teatro_tokio::Tokio;
use tokio::sync::mpsc;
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

impl Pinned for Terminal {}

impl Handle<Show, Cx<Node, TerminalApi>> for Terminal {
    fn handle(
        &mut self,
        Show { user, room, line }: Show,
        _: &mut Cx<Node, TerminalApi>,
    ) -> impl Future<Output = Result<(), NoReply>> + Send {
        let sent = self.events.send(received(&user, &room, &line));
        ready(sent.map_err(|_closed| NoReply))
    }
}

/// How a line that `user` received in `room` is shown.
fn received(user: &str, room: &str, line: &Line) -> String {
    format!("[{user}] #{room} {}: {}", line.from, line.text)
}

// The subscribers of type `User` to a room: the topic's list of who listens.
type UserSubscribers = SubscribersApi<Chat, UserApi, Heard>;

struct Node {
    binding: Tokio,
    config: SiloConfig,
    spawner: Host<SpawnApi<SendTask>, Self>,
    users: Stored<User, Self>,
    terminal: Host<TerminalApi, Self>,
    // What the topic is made of, and the list of users listening to each room.
    chat: TopicHosts<Chat, Self>,
    listeners: Stored<Subscribers<Chat, UserApi, Heard>, Self>,
}

impl Silo for Node {
    type Binding = Tokio;
    type Cluster = Standalone;

    fn binding(&self) -> &Tokio {
        &self.binding
    }

    fn config(&self) -> &SiloConfig {
        &self.config
    }
}

teatro_silo::routes!(Node {
    SpawnApi<SendTask> => spawner,
    stored UserApi = User => users,
    TerminalApi => terminal,
    topic Chat => chat,
    stored UserSubscribers = Subscribers<Chat, UserApi, Heard> => listeners,
});

#[tokio::main]
async fn main() -> Result<(), Box<dyn Error + Send + Sync>> {
    tracing_subscriber::fmt()
        .compact()
        .without_time()
        .with_target(false)
        .init();
    // What users receive, on its way to the prompt.
    let (events, mut shown) = mpsc::unbounded_channel();
    let mut boot = Boot::new();
    let (chat, listeners) = shared::topic(&mut boot, TopicConfig::default(), MemoryStores)
        // Every type of grain that may listen is named here, not by publishers.
        .subscriber::<UserApi, Heard>(StoredConfig::default())
        .finish();
    let node: &'static Node = Box::leak(Box::new(Node {
        binding: Tokio::current()?,
        config: SiloConfig::default(),
        spawner: shared::spawner(&mut boot, HostConfig::default()),
        users: shared::host_stored(&mut boot, StoredConfig::default(), MemoryStores),
        terminal: shared::pin_all(&mut boot, HostConfig::default(), Terminal { events }),
        chat,
        listeners,
    }));
    let running = boot.start(node)?;

    let client = Client::new(node);
    // The user the commands act as.
    let mut acting = None;
    let stopped =
        example_prompt::run(
            "> ".to_owned(),
            HELP,
            &mut shown,
            async |input: &str| match command(&client, &mut acting, input).await {
                Ok(ControlFlow::Continue(answer)) => ControlFlow::Continue(answer),
                Ok(ControlFlow::Break(())) => ControlFlow::Break(Ok(())),
                Err(failed) => ControlFlow::Break(Err(failed)),
            },
        )
        .await?;
    // A command that no grain answered ends the program.
    if let Some(outcome) = stopped {
        outcome?;
    }

    let drained = running.drain(DrainConfig::default()).await;
    // What users received while the silo drained.
    while let Ok(line) = shown.try_recv() {
        writeln!(stdout(), "{line}")?;
    }
    if !drained.is_clean() {
        return Err(format!("the silo did not drain cleanly: {drained:?}").into());
    }
    info!("silo drained");
    Ok(())
}

/// Run one command of the user `acting`: what to answer, or a break to stop.
async fn command(
    client: &Client<Node>,
    acting: &mut Option<GrainId<UserApi>>,
    input: &str,
) -> Result<ControlFlow<(), String>, Box<dyn Error + Send + Sync>> {
    let (command, rest) = split(input);
    let answer = match (command, rest, acting.as_ref()) {
        ("/quit", "", _) => return Ok(ControlFlow::Break(())),
        ("/wait", "", _) => {
            tokio::time::sleep(WAIT).await;
            String::new()
        }
        ("/as", name, _) if !name.is_empty() => {
            *acting = Some(GrainId::new(name.to_owned()));
            String::new()
        }
        ("/join" | "/leave" | "/say" | "/read", _, None) => {
            "Say who you are first: /as NAME".to_owned()
        }
        ("/join", room, Some(user)) if !room.is_empty() => {
            let room = room.to_owned();
            client.request(user, Join { room }).await?.reply().await?;
            String::new()
        }
        ("/leave", room, Some(user)) if !room.is_empty() => {
            let room = room.to_owned();
            client.request(user, Leave { room }).await?.reply().await?;
            String::new()
        }
        ("/say", said, Some(user)) => match split(said) {
            (_, "") => HELP.to_owned(),
            (room, text) => {
                // The publisher: it names a room and no listener.
                let room = GrainId::<TopicApi<Chat>>::new(room.to_owned());
                let line = Line {
                    from: user.key().clone(),
                    text: text.to_owned(),
                };
                client.request(&room, Publish(line)).await?.reply().await?;
                String::new()
            }
        },
        ("/read", "", Some(user)) => {
            let inbox = client.request(user, Inbox).await?.reply().await?;
            let count = format!("{} received {} lines.", user.key(), inbox.len());
            let lines = inbox
                .iter()
                .map(|(room, line)| received(user.key(), room, line));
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

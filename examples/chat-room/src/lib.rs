//! The chat: the topic of the rooms and the `User` grain that listens to
//! them. There is no grain for a room: a room is one stream of the topic.

use core::future::Future;
use core::future::ready;

use serde::Deserialize;
use serde::Serialize;
use teatro::LocalDispatch;
use teatro::grain::Activation;
use teatro::grain::Grain;
use teatro::grain::LocalHandle;
use teatro::grain::LocalQuery;
use teatro::grain::Virtual;
use teatro::placement::Anywhere;
use teatro::placement::LocalOnSilo;
use teatro::placement::SiloOnly;
use teatro::system::topic::Delivery;
use teatro::system::topic::LocalSubscriptions;
use teatro::system::topic::Topic;

/// The chat rooms. Each room is one stream of this topic, named by its key.
/// Whoever publishes a [`Line`] on it does not know who listens.
#[derive(Debug)]
pub enum Chat {}

impl Topic for Chat {
    const NAMESPACE: &'static str = "example.chat";
    /// The name of the room.
    type Key = String;
    type Item = Line;
}

/// Something said in a room.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Line {
    /// Who said it.
    pub from: String,
    /// What they said.
    pub text: String,
}

/// What callers know of a `User` grain: its key is the user's name.
#[teatro::interface(
    name = "example.user",
    version = 1,
    key = String,
    placement = Anywhere,
    derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize),
)]
pub trait UserApi {
    /// Receive what is said in `room` from now on.
    fn join(room: String);

    /// Receive nothing more from `room`.
    fn leave(room: String);

    /// Every line this user received, with its room.
    #[query]
    fn inbox() -> Vec<(String, Line)>;

    /// A line of a room this user joined: how the topic delivers to a user.
    #[callback]
    fn heard(room: String, line: Line);
}

// The topic builds each delivery from what the user attached to its
// subscription, here the name of the room, and the item published.
impl From<(String, Line)> for Heard {
    fn from((room, line): (String, Line)) -> Self {
        Self { room, line }
    }
}

impl Delivery<Chat> for Heard {
    type Context = String;
}

/// Where users show what they receive. The program pins the grain that serves
/// it, so this library knows nothing about terminals.
#[teatro::interface(
    name = "example.terminal",
    version = 1,
    key = (),
    placement = SiloOnly,
    derive(Debug, Clone, PartialEq, Eq),
)]
pub trait TerminalApi {
    /// Show that `user` received `line` in `room`.
    fn show(user: String, room: String, line: Line);
}

/// One user of the chat. It does not keep the rooms it joined: the topic
/// keeps who listens to each room.
#[derive(Debug, Default, Clone, Serialize, Deserialize, LocalDispatch)]
pub struct User {
    inbox: Vec<(String, Line)>,
}

/// The subscription to a room could not be changed. Only joining and leaving
/// fail this way.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct NotSubscribed;

impl Grain for User {
    type Interface = UserApi;
    type Error = NotSubscribed;
}

impl Virtual for User {}

impl<C> LocalHandle<Join, C> for User
where
    C: Activation<Interface = UserApi> + LocalSubscriptions<Chat, UserApi, Heard>,
{
    async fn handle(&mut self, Join { room }: Join, cx: &mut C) -> Result<(), NotSubscribed> {
        let me = cx.id().clone();
        cx.subscribe(&room, &me, room.clone())
            .await
            .map_err(|_undelivered| NotSubscribed)
    }
}

impl<C> LocalHandle<Leave, C> for User
where
    C: Activation<Interface = UserApi> + LocalSubscriptions<Chat, UserApi, Heard>,
{
    async fn handle(&mut self, Leave { room }: Leave, cx: &mut C) -> Result<(), NotSubscribed> {
        let me = cx.id().clone();
        cx.unsubscribe(&room, &me)
            .await
            .map_err(|_undelivered| NotSubscribed)
    }
}

impl<C> LocalHandle<Heard, C> for User
where
    C: Activation<Interface = UserApi> + LocalOnSilo<TerminalApi, Show>,
{
    async fn handle(
        &mut self,
        Heard { room, line }: Heard,
        cx: &mut C,
    ) -> Result<(), NotSubscribed> {
        let show = Show {
            user: cx.id().key().clone(),
            room: room.clone(),
            line: line.clone(),
        };
        self.inbox.push((room, line));
        // A line that cannot be shown stays in the inbox. Failing here would
        // have the topic deliver it again, and keep it twice.
        let _unshown = cx.call_on_silo(&(), show).await;
        Ok(())
    }
}

impl<C> LocalQuery<Inbox, C> for User {
    fn query(
        &self,
        _: Inbox,
        _: &mut C,
    ) -> impl Future<Output = Result<Vec<(String, Line)>, NotSubscribed>> {
        ready(Ok(self.inbox.clone()))
    }
}

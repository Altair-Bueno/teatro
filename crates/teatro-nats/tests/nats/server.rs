use core::time::Duration;

pub(crate) use teatro_fixtures::Nats as Server;
pub(crate) use teatro_fixtures::NatsCluster as Trio;
pub(crate) use teatro_fixtures::nats;
pub(crate) use teatro_fixtures::nats_cluster;
use tokio::io::AsyncBufReadExt as _;
use tokio::io::AsyncRead;
use tokio::io::AsyncReadExt as _;
use tokio::io::AsyncWriteExt as _;
use tokio::io::BufReader;
use tokio::io::copy;
use tokio::io::copy_bidirectional;
use tokio::net::TcpListener;
use tokio::net::TcpStream;
use tokio::sync::mpsc;
use tokio::sync::oneshot;
use tokio::task::JoinHandle;
use tokio::task::JoinSet;

pub(crate) async fn connect(address: impl async_nats::ToServerAddrs) -> async_nats::Client {
    async_nats::ConnectOptions::new()
        .reconnect_delay_callback(|_attempts| Duration::from_millis(50))
        .connect(address)
        .await
        .unwrap()
}

/// A way to the server at `address` that ends when the task is aborted.
pub(crate) async fn proxy(address: &str) -> (String, JoinHandle<()>) {
    let target = address.trim_start_matches("nats://").to_owned();
    let listener = TcpListener::bind(("127.0.0.1", 0)).await.unwrap();
    let address = format!("nats://{}", listener.local_addr().unwrap());
    let task = tokio::spawn(async move {
        let mut carried = JoinSet::new();
        while let Ok((mut inbound, _)) = listener.accept().await {
            let target = target.clone();
            carried.spawn(async move {
                if let Ok(mut outbound) = TcpStream::connect(target).await {
                    let _copied = copy_bidirectional(&mut inbound, &mut outbound).await;
                }
            });
        }
    });
    (address, task)
}

/// A way to `server` that has it pass for version `version`, by what it
/// says of itself to clients, once as they connect and again later.
pub(crate) async fn posing(server: &Server, version: &'static str) -> (String, JoinHandle<()>) {
    let target = server.address();
    let listener = TcpListener::bind(("127.0.0.1", 0)).await.unwrap();
    let address = format!("nats://{}", listener.local_addr().unwrap());
    let task = tokio::spawn(async move {
        let mut carried = JoinSet::new();
        while let Ok((inbound, _)) = listener.accept().await {
            let outbound = TcpStream::connect(target.trim_start_matches("nats://"));
            let (from_server, mut to_server) = outbound.await.unwrap().into_split();
            let (mut from_client, mut to_client) = inbound.into_split();
            carried.spawn(async move { drop(copy(&mut from_client, &mut to_server).await) });
            carried.spawn(async move {
                let mut from_server = BufReader::new(from_server);
                let mut line = Vec::new();
                while from_server
                    .read_until(b'\n', &mut line)
                    .await
                    .is_ok_and(|n| n > 0)
                {
                    if line.starts_with(b"INFO ") {
                        line = String::from_utf8(line)
                            .unwrap()
                            .replace(
                                "\"version\":\"",
                                &format!("\"version\":\"{version}\",\"_\":\""),
                            )
                            .into_bytes();
                    }
                    if to_client.write_all(&line).await.is_err() {
                        return;
                    }
                    line.clear();
                }
            });
        }
    });
    (address, task)
}

/// A message a client sent through [`withholding`].
pub(crate) struct Withheld {
    /// Hears once the message was kept back.
    pub(crate) kept: oneshot::Receiver<()>,
    /// Passes the message on, after all that was sent meanwhile.
    pub(crate) pass: oneshot::Sender<()>,
}

/// The next line a client or a server sent, with its payload if it carries a
/// message.
async fn command(from: &mut BufReader<impl AsyncRead + Unpin>) -> Option<Vec<u8>> {
    let mut command = Vec::new();
    let read = from.read_until(b'\n', &mut command).await;
    read.ok().filter(|n| *n > 0)?;
    let carries = [&b"PUB "[..], b"HPUB ", b"MSG ", b"HMSG "];
    if carries.iter().any(|verb| command.starts_with(verb)) {
        let line = String::from_utf8_lossy(&command);
        let len: usize = line.split_whitespace().last()?.parse().unwrap();
        let mut payload = vec![0; len + 2];
        from.read_exact(&mut payload).await.ok()?;
        command.extend(payload);
    }
    Some(command)
}

/// A way to `server` for one connection that keeps back the first message
/// `chosen` picks, and passes all others on.
pub(crate) async fn withholding(
    server: &Server,
    chosen: impl Fn(&str) -> bool + Send + 'static,
) -> (String, Withheld) {
    let target = server.address();
    let listener = TcpListener::bind(("127.0.0.1", 0)).await.unwrap();
    let address = format!("nats://{}", listener.local_addr().unwrap());
    let (keeps, kept) = oneshot::channel();
    let (pass, passed) = oneshot::channel::<()>();
    tokio::spawn(async move {
        let (inbound, _) = listener.accept().await.unwrap();
        let outbound = TcpStream::connect(target.trim_start_matches("nats://"));
        let (mut from_server, mut to_server) = outbound.await.unwrap().into_split();
        let (from_client, mut to_client) = inbound.into_split();
        tokio::spawn(async move { drop(copy(&mut from_server, &mut to_client).await) });
        let (sender, mut commands) = mpsc::unbounded_channel::<Vec<u8>>();
        tokio::spawn(async move {
            while let Some(command) = commands.recv().await {
                if to_server.write_all(&command).await.is_err() {
                    return;
                }
            }
        });
        let mut from_client = BufReader::new(from_client);
        let mut trap = Some((keeps, passed));
        while let Some(command) = command(&mut from_client).await {
            if chosen(&String::from_utf8_lossy(&command))
                && let Some((keeps, passed)) = trap.take()
            {
                let sender = sender.clone();
                tokio::spawn(async move {
                    let _test_gone = keeps.send(());
                    if passed.await.is_ok() {
                        let _client_gone = sender.send(command);
                    }
                });
            } else if sender.send(command).is_err() {
                return;
            }
        }
    });
    (address, Withheld { kept, pass })
}

/// What becomes of a write sent through [`meddling`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Fate {
    /// It never reaches the server, and fails.
    Unsent,
    /// The server stores it, and it fails for its writer all the same.
    Unanswered,
}

/// The code of a server that refuses a write while another one to its
/// subject is undecided.
pub(crate) const UNDECIDED: u32 = 10164;

/// The code of a server that could not store a message.
const FAILED: u32 = 10008;

/// What a [`Meddler`] does with the answer to a write.
enum Answer {
    Pass,
    Fail(u32),
    Hold(oneshot::Sender<()>, oneshot::Receiver<()>),
}

/// The next message to meddle with.
struct Meddling {
    chosen: fn(&str) -> bool,
    /// Whether the server gets it.
    sent: bool,
    answer: Answer,
}

/// Meddles with writes on the way from [`meddling`].
pub(crate) struct Meddler {
    asks: mpsc::UnboundedSender<Meddling>,
}

impl Meddler {
    /// Have the next write that `chosen` picks fail. Writers are told of an
    /// error, as nothing then waits for a timeout.
    pub(crate) fn fail(&self, fate: Fate, chosen: fn(&str) -> bool) {
        self.refuse(FAILED, fate, chosen);
    }

    /// [`fail`](Self::fail) with the error code of a `JetStream` server.
    /// Each call takes one more of the writes that `chosen` picks, in turn.
    pub(crate) fn refuse(&self, code: u32, fate: Fate, chosen: fn(&str) -> bool) {
        self.ask(chosen, fate == Fate::Unanswered, Answer::Fail(code));
    }

    /// Leave the next write that `chosen` picks as it is, for what is asked
    /// after this to take a later one.
    pub(crate) fn pass(&self, chosen: fn(&str) -> bool) {
        self.ask(chosen, true, Answer::Pass);
    }

    fn ask(&self, chosen: fn(&str) -> bool, sent: bool, answer: Answer) {
        let asked = self.asks.send(Meddling {
            chosen,
            sent,
            answer,
        });
        assert!(asked.is_ok(), "the connection ended");
    }

    /// Keep back what the server answers to the next message that `chosen`
    /// picks, which may also be one that only reads.
    pub(crate) fn hold(&self, chosen: fn(&str) -> bool) -> Withheld {
        let (keeps, kept) = oneshot::channel();
        let (pass, passed) = oneshot::channel();
        self.ask(chosen, true, Answer::Hold(keeps, passed));
        Withheld { kept, pass }
    }
}

/// The answer of a server that did not store a message, with error `code`.
fn failure(inbox: &str, subscription: &str, code: u32) -> Vec<u8> {
    let error =
        format!(r#"{{"error":{{"code":503,"err_code":{code},"description":"meddled with"}}}}"#);
    format!("MSG {inbox} {subscription} {}\r\n{error}\r\n", error.len()).into_bytes()
}

/// Pass what the server says on to the client, meddling with what answers
/// the messages `expected` names.
async fn answering(
    from_server: impl AsyncRead + Unpin,
    mut expected: mpsc::UnboundedReceiver<(String, Answer)>,
    answers: mpsc::UnboundedSender<Vec<u8>>,
) {
    let mut from_server = BufReader::new(from_server);
    let mut awaited = None;
    let mut holding: Option<(String, mpsc::UnboundedSender<Vec<u8>>)> = None;
    while let Some(mut message) = command(&mut from_server).await {
        while let Ok(next) = expected.try_recv() {
            awaited = Some(next);
        }
        let line = String::from_utf8_lossy(&message).into_owned();
        let mut words = line.split_whitespace().skip(1);
        let (subject, subscription) = (words.next(), words.next());
        if let Some((inbox, held)) = &holding
            && subject == Some(inbox.as_str())
        {
            let _client_gone = held.send(message);
            continue;
        }
        let answers_it = |(inbox, _): &mut (String, _)| subject == Some(inbox.as_str());
        match awaited.take_if(answers_it) {
            Some((inbox, Answer::Fail(code))) => {
                message = failure(&inbox, subscription.unwrap(), code);
            }
            Some((inbox, Answer::Hold(keeps, passed))) => {
                let (held, mut back) = mpsc::unbounded_channel();
                let _taken = held.send(message);
                holding = Some((inbox, held));
                let answers = answers.clone();
                tokio::spawn(async move {
                    let _test_gone = keeps.send(());
                    if passed.await.is_ok() {
                        while let Some(message) = back.recv().await {
                            let _client_gone = answers.send(message);
                        }
                    }
                });
                continue;
            }
            Some((_, Answer::Pass)) | None => {}
        }
        if answers.send(message).is_err() {
            return;
        }
    }
}

/// A way to `server` for one connection whose writes can be meddled with.
pub(crate) async fn meddling(server: &Server) -> (String, Meddler) {
    let target = server.address();
    let listener = TcpListener::bind(("127.0.0.1", 0)).await.unwrap();
    let address = format!("nats://{}", listener.local_addr().unwrap());
    let (asks, mut asked) = mpsc::unbounded_channel::<Meddling>();
    tokio::spawn(async move {
        let (inbound, _) = listener.accept().await.unwrap();
        let outbound = TcpStream::connect(target.trim_start_matches("nats://"));
        let (from_server, mut to_server) = outbound.await.unwrap().into_split();
        let (from_client, mut to_client) = inbound.into_split();
        let (sender, mut sent) = mpsc::unbounded_channel::<Vec<u8>>();
        tokio::spawn(async move {
            while let Some(command) = sent.recv().await {
                if to_client.write_all(&command).await.is_err() {
                    return;
                }
            }
        });
        let (expects, expected) = mpsc::unbounded_channel::<(String, Answer)>();
        let answers = sender.clone();
        tokio::spawn(answering(from_server, expected, answers));
        let mut from_client = BufReader::new(from_client);
        let mut inboxes = Vec::new();
        let mut next = None;
        while let Some(command) = command(&mut from_client).await {
            let text = String::from_utf8_lossy(&command).into_owned();
            let words: Vec<&str> = text.split_whitespace().collect();
            if let ["SUB", inbox, .., subscription] = words.as_slice() {
                let inbox = inbox.trim_end_matches('*').to_owned();
                inboxes.push((inbox, (*subscription).to_owned()));
            }
            next = next.or_else(|| asked.try_recv().ok());
            let meddles = |next: &Meddling| match next.answer {
                Answer::Pass | Answer::Fail(_) => text.starts_with("HPUB "),
                Answer::Hold(..) => text.starts_with("HPUB ") || text.starts_with("PUB "),
            };
            if let Some(meddled) = next.take_if(|next| meddles(next) && (next.chosen)(&text)) {
                let inbox = words.get(2).copied().unwrap();
                if let Meddling {
                    sent: false,
                    answer: Answer::Fail(code),
                    ..
                } = meddled
                {
                    let subscribed = |(to, _): &&(String, _)| inbox.starts_with(to.as_str());
                    let (_, subscription) = inboxes.iter().rfind(subscribed).unwrap();
                    let _client_gone = sender.send(failure(inbox, subscription, code));
                    continue;
                }
                let _server_gone = expects.send((inbox.to_owned(), meddled.answer));
            }
            if to_server.write_all(&command).await.is_err() {
                return;
            }
        }
    });
    (address, Meddler { asks })
}

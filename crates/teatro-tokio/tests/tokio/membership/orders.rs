//! Orders taken through a persistent channel, the log that keeps it, and a silo
//! that has them without a cluster.

use alloc::collections::BTreeMap;
use core::future::Future;
use core::future::ready;
use std::sync::mpsc;

use teatro::Anywhere;
use teatro::ChannelId;
use teatro::Grain;
use teatro::LocalDispatch;
use teatro::LocalHandle;
use teatro::NoReply;
use teatro::Settled;
use teatro::system::Append;
use teatro::system::ForgetEntries;
use teatro::system::Identify;
use teatro::system::Identity;
use teatro::system::LinePage;
use teatro::system::Lines;
use teatro::system::LogApi;
use teatro::system::Logged;
use teatro::system::Read;
use teatro::system::Unsettled;
use teatro::system::Waiting;
use teatro_fixtures::eventually;
use teatro_postcard::Postcard;
use teatro_silo::lifecycle::DrainConfig;
use teatro_silo::part::Channel;
use teatro_silo::part::Pinned;
use teatro_silo::part::Stored;
use teatro_silo::store::MemoryStores;
use teatro_tokio::TokioLocal;

#[teatro::interface(
    name = "membership.order",
    version = 1,
    key = u8,
    placement = Anywhere,
    derive(serde::Serialize, serde::Deserialize),
)]
pub(super) trait OrderApi {
    fn pay(cents: u32);
    fn paid() -> u32;
}

/// Keeps what it settled, as a grain that takes messages of a channel must.
#[derive(Debug, Clone, Default, LocalDispatch)]
pub(super) struct Order {
    paid: u32,
    settled: Settled,
}

impl Grain for Order {
    type Interface = OrderApi;
    type Error = NoReply;
}

impl teatro::Virtual for Order {
    fn settled(&mut self) -> Option<&mut Settled> {
        Some(&mut self.settled)
    }
}

impl<C> LocalHandle<Pay, C> for Order {
    fn handle(
        &mut self,
        Pay { cents }: Pay,
        _: &mut C,
    ) -> impl Future<Output = Result<(), NoReply>> {
        self.paid += cents;
        ready(Ok(()))
    }
}

impl<C> LocalHandle<Paid, C> for Order {
    fn handle(&mut self, _: Paid, _: &mut C) -> impl Future<Output = Result<u32, NoReply>> {
        ready(Ok(self.paid))
    }
}

/// A log in memory, which tells how many messages it is given to keep.
#[derive(Debug, LocalDispatch)]
pub(super) struct Journal {
    entries: BTreeMap<u64, Unsettled>,
    newest: Option<u64>,
    kept: mpsc::Sender<usize>,
}

impl Journal {
    pub(super) const fn new(kept: mpsc::Sender<usize>) -> Self {
        Self {
            entries: BTreeMap::new(),
            newest: None,
            kept,
        }
    }
}

impl Grain for Journal {
    type Interface = LogApi;
    type Error = NoReply;
}

impl teatro::Pinned for Journal {}

impl<C> LocalHandle<Identify, C> for Journal {
    fn handle(
        &mut self,
        _: Identify,
        _: &mut C,
    ) -> impl Future<Output = Result<Identity, NoReply>> {
        ready(Ok(Identity {
            channel: ChannelId::from_bytes([7; 16]),
            newest: self.newest,
        }))
    }
}

impl<C> LocalHandle<Append, C> for Journal {
    fn handle(
        &mut self,
        Append { messages }: Append,
        _: &mut C,
    ) -> impl Future<Output = Result<Option<u64>, NoReply>> {
        let _hung_up = self.kept.send(messages.len());
        let first = self.newest.map_or(1, |newest| newest + 1);
        let before = self.newest;
        for (position, message) in (first..).zip(messages) {
            self.entries.insert(position, message);
            self.newest = Some(position);
        }
        ready(Ok((self.newest != before).then_some(first)))
    }
}

/// All lines come in one page: the test has one.
impl<C> LocalHandle<Lines, C> for Journal {
    fn handle(&mut self, _: Lines, _: &mut C) -> impl Future<Output = Result<LinePage, NoReply>> {
        let mut lines: Vec<Waiting> = Vec::new();
        for (&position, entry) in &self.entries {
            match lines.iter_mut().find(|waiting| waiting.line == entry.line) {
                Some(waiting) => waiting.entries += 1,
                None => lines.push(Waiting {
                    line: entry.line.clone(),
                    entries: 1,
                    first: position,
                }),
            }
        }
        ready(Ok(LinePage { lines, next: None }))
    }
}

impl<C> LocalHandle<Read, C> for Journal {
    fn handle(
        &mut self,
        read: Read,
        _: &mut C,
    ) -> impl Future<Output = Result<Vec<Logged>, NoReply>> {
        let entries = self.entries.range(read.from..);
        let of_line = entries.filter(|(_, entry)| entry.line == read.line);
        let logged = of_line.map(|(&position, entry)| Logged {
            position,
            message: entry.message,
            payload: entry.payload.clone(),
            expires: entry.expires,
        });
        ready(Ok(logged.take(read.entries.get()).collect()))
    }
}

impl<C> LocalHandle<ForgetEntries, C> for Journal {
    fn handle(
        &mut self,
        forget: ForgetEntries,
        _: &mut C,
    ) -> impl Future<Output = Result<(), NoReply>> {
        self.entries.retain(|position, entry| {
            entry.line != forget.line || !forget.positions.contains(position)
        });
        ready(Ok(()))
    }
}

teatro_silo::silo! {
    /// Writes the name of its channel in two ways, which are one to Rust.
    struct Shop on TokioLocal {
        orders: stored OrderApi => Order in MemoryStores through outbox,
        r#outbox: channel in Postcard,
        log: pinned LogApi => Journal,
    }
}

#[tokio::test(start_paused = true)]
async fn a_silo_alone_sends_through_its_channel() {
    let binding = TokioLocal::current().unwrap();
    let (kept, appended) = mpsc::channel();
    let shop = Shop {
        orders: Stored::new(MemoryStores),
        outbox: Channel::new(Postcard),
        log: Pinned::new(Journal::new(kept)),
    };
    let running = shop.start(binding.clone()).unwrap();
    let used = async {
        let client = running.client();
        let sent = client.grain::<OrderApi>(1_u8).post(Pay { cents: 5 }).await;
        assert!(sent.is_ok());
        // The log had it before the sender heard `Ok`.
        assert_eq!(appended.try_iter().sum::<usize>(), 1);
        let paid = || async { client.grain::<OrderApi>(1_u8).paid().await == Ok(5) };
        assert!(eventually(paid).await, "the order never came");
        running.drain(DrainConfig::default()).await
    };
    assert!(binding.run_until(used).await.is_clean());
}

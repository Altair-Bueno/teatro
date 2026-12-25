//! A silo on this binding, written with `silo!`.

use core::future::Future;
use core::future::ready;

use teatro::Anywhere;
use teatro::Dispatch;
use teatro::Grain;
use teatro::GrainId;
use teatro::Handle;
use teatro::NoReply;
use teatro_embassy::Embassy;
use teatro_silo::lifecycle::DrainConfig;
use teatro_silo::part::Stored;
use teatro_silo::store::MemoryStores;

use crate::pool;

#[teatro::interface(name = "described.count", version = 1, key = u8, placement = Anywhere)]
trait CountApi {
    fn add(number: u32) -> u32;
}

#[derive(Clone, Default, Dispatch)]
struct Count(u32);

impl Grain for Count {
    type Interface = CountApi;
    type Error = NoReply;
}

impl teatro::Virtual for Count {}

impl<C> Handle<Add, C> for Count {
    fn handle(
        &mut self,
        Add { number }: Add,
        _: &mut C,
    ) -> impl Future<Output = Result<u32, NoReply>> {
        self.0 += number;
        ready(Ok(self.0))
    }
}

teatro_silo::silo! {
    struct Node on Embassy {
        counts: stored CountApi => Count in MemoryStores,
    }
}

#[test]
fn a_described_silo_runs_on_embassy() {
    let (binding, tasks) = Embassy::new();
    let counts = Stored::new(MemoryStores);
    let running = Node { counts }.start(binding).unwrap();
    pool::run(tasks, async move {
        let count = GrainId::<CountApi>::new(1);
        for sum in [2, 4] {
            let client = running.client();
            let asked = client.request_local(&count, Add { number: 2 });
            let Ok(awaiting) = asked.await else {
                panic!("the silo hosts counts");
            };
            assert_eq!(awaiting.reply().await, Ok(sum));
        }
        assert!(running.drain(DrainConfig::default()).await.is_clean());
    });
}

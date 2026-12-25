//! Requests that outlive their timeout.

use core::time::Duration;

use futures_util::future::join;
use teatro::CallError;
use teatro::Refusal;
use teatro_silo::Binding;
use teatro_silo::Client;
use teatro_silo::Silo as _;
use teatro_silo::SpawnLocal;

use crate::Busy;
use crate::CounterApi;
use crate::Expiring;
use crate::Kit;
use crate::RESPONSE_TIMEOUT;
use crate::ask;
use crate::count;

/// A request that expires while queued is refused, and never handled.
pub async fn expired_requests_are_never_handled<B: Binding + SpawnLocal>(binding: B) {
    let silo = Kit::start(binding, None);
    let client = &Client::new(&silo);
    let busy = ask::<B, CounterApi, _>(
        client,
        1,
        Busy {
            duration: Duration::from_millis(150),
        },
    );
    let expiring = async {
        silo.binding().sleep(Duration::from_millis(20)).await;
        ask::<B, CounterApi, _>(client, 1, Expiring).await
    };
    let (busy, expiring) = join(busy, expiring).await;
    assert_eq!(busy, Ok(()));
    assert_eq!(expiring, Err(CallError::Refused(Refusal::Other)));
    assert_eq!(count(client, 1).await, Ok(0));
}

/// An awaited reply resolves to no reply after the response timeout.
pub async fn replies_time_out<B: Binding + SpawnLocal>(binding: B) {
    let silo = Kit::start(binding, None);
    let client = &Client::new(&silo);
    let started = silo.binding().now();
    let reply = ask::<B, CounterApi, _>(
        client,
        1,
        Busy {
            duration: RESPONSE_TIMEOUT * 3,
        },
    )
    .await;
    assert_eq!(reply, Err(CallError::NoReply));
    assert!(silo.binding().now().saturating_sub(started) < RESPONSE_TIMEOUT * 2);
}

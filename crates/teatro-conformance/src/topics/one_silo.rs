//! What the subscribers of one silo hear.

use core::time::Duration;

use futures_util::future::join;
use teatro_silo::Binding;
use teatro_silo::Client;
use teatro_silo::Silo as _;
use teatro_silo::SpawnLocal;

use crate::CounterApi;
use crate::Kit;
use crate::Listen;
use crate::Unlisten;
use crate::ask;
use crate::count;
use crate::eventually;
use crate::tick;

/// Grains subscribed to a stream on a silo without a network hear every
/// item published on it, typed, and nothing once they unsubscribe.
pub async fn subscribers_hear_what_is_published<B: Binding + SpawnLocal>(binding: B) {
    let silo = Kit::start(binding, None);
    let client = &Client::new(&silo);
    assert_eq!(
        ask::<B, CounterApi, _>(client, 41, Listen { stream: 7 }).await,
        Ok(true)
    );
    assert_eq!(
        ask::<B, CounterApi, _>(client, 42, Listen { stream: 7 }).await,
        Ok(true)
    );
    assert_eq!(
        ask::<B, CounterApi, _>(client, 43, Listen { stream: 8 }).await,
        Ok(true)
    );
    tick(client, 7, 5).await;
    assert!(
        eventually(silo.binding(), || async {
            count(client, 41).await == Ok(5) && count(client, 42).await == Ok(5)
        })
        .await,
        "{:?} {:?}",
        count(client, 41).await,
        count(client, 42).await
    );
    assert_eq!(
        ask::<B, CounterApi, _>(client, 42, Unlisten { stream: 7 }).await,
        Ok(true)
    );
    tick(client, 7, 2).await;
    assert!(
        eventually(silo.binding(), || async {
            count(client, 41).await == Ok(7)
        })
        .await
    );
    silo.binding().sleep(Duration::from_millis(20)).await;
    assert_eq!(count(client, 42).await, Ok(5));
    assert_eq!(count(client, 43).await, Ok(0));
}

/// Items published on several streams at once each stay on their own.
pub async fn items_published_at_once_keep_to_their_stream<B: Binding + SpawnLocal>(binding: B) {
    let silo = Kit::start(binding, None);
    let client = &Client::new(&silo);
    for (counter, stream) in [(46, 10), (47, 11)] {
        assert_eq!(
            ask::<B, CounterApi, _>(client, counter, Listen { stream }).await,
            Ok(true)
        );
    }
    join(tick(client, 10, 1), tick(client, 11, 100)).await;
    let heard = || async { (count(client, 46).await, count(client, 47).await) };
    assert!(
        eventually(silo.binding(), || async {
            heard().await == (Ok(1), Ok(100))
        })
        .await,
        "{:?}",
        heard().await
    );
}

/// Subscribing again replaces the subscription instead of adding one.
pub async fn subscribing_twice_delivers_once<B: Binding + SpawnLocal>(binding: B) {
    let silo = Kit::start(binding, None);
    let client = &Client::new(&silo);
    assert_eq!(
        ask::<B, CounterApi, _>(client, 44, Listen { stream: 9 }).await,
        Ok(true)
    );
    assert_eq!(
        ask::<B, CounterApi, _>(client, 44, Listen { stream: 9 }).await,
        Ok(true)
    );
    assert_eq!(
        ask::<B, CounterApi, _>(client, 45, Listen { stream: 9 }).await,
        Ok(true)
    );
    tick(client, 9, 3).await;
    assert!(
        eventually(silo.binding(), || async {
            count(client, 45).await == Ok(3)
        })
        .await
    );
    silo.binding().sleep(Duration::from_millis(20)).await;
    assert_eq!(count(client, 44).await, Ok(3));
}

# Topics on NATS JetStream

An item published on a built-in topic lives in the memory of the silo that hands it out, so a crash of that silo loses it and nobody hears (item 182 of [backlog.md](../backlog.md)). **Recommended: build a second topic backend in teatro-nats, in which a stream keeps each item until every type of subscriber is done with it, with one durable consumer per type of subscriber and not per key.** Subscribers stay in their `Subscribers` grain. It waits for item 165, which rewrites `topic.rs` of teatro-silo, so this names symbols and not signatures.

## Why the persistent channel is not enough

The smallest alternative sends the items of the built-in topic through the [persistent channel](replay.md). It does not hold:

- `Publisher` is pinned, so only its message to the `Stream` grain can go through the channel. That entry is settled once the turn of the `Stream` is saved. By then the item is in a task of `Fanout`, in memory, and a crash loses it as today.
- To close that gap the message to `Subscribers` and the one to each subscriber need the channel too. Then pinned and stateless subscribers are held for good, each subscriber interface needs a `Settled`, and the item is stored once per subscriber.
- A turn of the `Stream` that waits for all subscribers would close it as well. But it blocks the grain for as long as the slowest subscriber takes, and it deadlocks when a subscriber subscribes while it handles an item.
- The entries wait for the crashed silo itself to start again. No other silo hands them out.

A topic without NATS that survives a crash is possible: a pinned grain that writes each item once to a `LogApi` log of its own and hands it out from there, with the shared part below. Items would still wait for their silo to return. **Waits:** a user who needs it without NATS.

## What the user writes

The stream and its consumers are opened before the silo boots, and the hosts are added in `Boot`. The builder settles the names:

```rust
let stream = TopicStream::open(jetstream, TopicStreamConfig::default()).await?;
let chatter = stream.topic::<Chatter>().subscriber::<ListenerApi, Heard>().open().await?;
// in Boot
let (chatter, handout) = chatter.host(&mut boot, NatsTopicConfig::default(), stores);
// once started, beside the listener and the upkeep
handout.serve(silo, shutdown).await;
```

Publishers and subscribers change nothing: they use `TopicApi` and `Subscriptions` as before. A silo picks the backend per topic, and all silos of a cluster must pick the same one.

The stores must be shared by all silos. The stream keeps the items, but the list of subscribers is a grain's state. If it were lost, items would be acknowledged with nobody having heard them. So a silo whose store ends with it (`Stores::outlives_silo`) does not start with this backend. A store in a file of one silo cannot be told apart, and the rustdoc must warn of it.

## How it works

1. **Publishing.** A pinned grain serves `TopicApi`. It encodes the item with the silo's codec and publishes it on `{prefix}.{topic fingerprint}.{key in hex}`. It answers once the stream confirmed. Until then it sends the item again with the same `Nats-Msg-Id`, which the server stores once within its [window of two minutes](https://github.com/nats-io/nats.docs/blob/master/using-nats/jetstream/model_deep_dive.md#message-deduplication), so `resend_for` must stay below that.
2. **Subscribing and unsubscribing** go to `Subscribers`, unchanged. The grain moves and retires like any other. It only skips `Enlist`, as there is no `Stream` grain: a parameter of the grain's type, chosen by whoever hosts it, says whether it enlists.
3. **Pulling.** Each type of subscriber has one durable pull consumer, filtered to all keys of the topic. Every silo that hosts the type pulls from it, and the server gives an item to one of them. It is opened before the silo takes its first `Subscribe`, so no item is published to a subscriber before there is a consumer for it.
4. **Handing out.** The silo reads the key from the subject and asks the `Subscribers` grain of that key who is subscribed, with a new read, `Roster`. A task of the silo then calls each subscriber as today, up to `SiloConfig::delivery_attempts` times. Meanwhile it tells the server every third of the ack wait that it is still at work. No turn waits for a subscriber, so subscribers may subscribe and publish in theirs.
5. **Acknowledging.** The item is acknowledged for this type once every subscriber answered, or was given up and reported to `Silo::undelivered`. When all types have acknowledged it, the server [removes it](https://github.com/nats-io/nats.docs/blob/master/nats-concepts/jetstream/streams.md) (`InterestPolicy`).

`Subscribers` answers too early today because a task took the item. Here nobody relies on that answer: the silo that pulled the item also runs the attempts, so it knows when they ended.

If the roster cannot be read, the item goes back with a delay and nothing is reported, as nothing is lost. The same holds for an item this silo cannot decode, which a newer silo may. It is traced as an error, and stays until a silo can or an operator deletes it, as with `Loss::Held`.

## What a crash does

| What crashes                                      | What becomes of the item                                                                                                                                |
| ------------------------------------------------- | ------------------------------------------------------------------------------------------------------------------------------------------------------- |
| the publisher's silo, before the stream confirmed | it may be stored or not; a caller on another silo hears `NoReply`, and publishing again may repeat it                                                   |
| any silo, after the stream confirmed              | it is kept                                                                                                                                              |
| the silo that hands it out                        | another silo gets it after the ack wait, and hands it to all subscribers of the type: those that had it hear it again                                   |
| the silo of the `Subscribers` grain               | the roster is asked for again until the grain lives elsewhere                                                                                           |
| a subscriber's silo                               | the attempts go on until the grain lives elsewhere, or it is given up and reported; an attempt whose answer was lost may repeat it                      |
| NATS                                              | publishing fails and callers hear `NoReply`; stored items wait, on as many servers as `replicas` says; an acknowledgement that was lost repeats an item |

A one-way `Publish` has no caller to tell, so the grain that gives it up reports it to `Silo::undelivered`. A silo that hangs for longer than the ack wait counts as crashed, though it may go on, so subscribers may hear an item twice. `TopicApi` already promises no more than that. A planned stop repeats nothing: on `shutdown` the silo pulls no more, gives back what it has not begun, and finishes the rest before it drains.

## Limits and order

- **Consumers.** Since 2.15 a stream takes [1,000 consumers by default](https://github.com/nats-io/nats-server/releases/tag/v2.15.0). Their number here is that of the types of subscriber of all topics on the stream, at most eight per topic, however many keys there are. One consumer per key and type, as the backlog proposed, meets the limit at 1,000 keys.
- **In flight.** The server hands out at most [`MaxAckPending`](https://github.com/nats-io/nats.docs/blob/master/nats-concepts/jetstream/consumers.md) items of a type that are not acknowledged, 1,000 by default. An item holds its place until its slowest subscriber answered or was given up, which with the default attempts can take some minutes. So many dead subscribers slow the whole type down, all keys included. Both this limit and how many a silo takes at once are settings.
- **`MaxDeliver` stays unlimited.** Past it the server leaves the item in the stream and delivers it no more, and no subscriber or publisher would hear of that. For the same reason the consumer has no `InactiveThreshold`, or a cluster that is down for long would lose its consumers and their items.
- **Order.** None, as today. Items of one key are handed out side by side, and a redelivered one comes later.
- **Size.** An item with its headers must fit `max_payload` of the servers, 1 MiB by default. A roster is one stored record and must fit one frame.
- **Cost.** An item costs a write to the stream, and for each type a delivery, a call to `Subscribers` and an acknowledgement, also for a key without subscribers. Measure it beside the built-in topic before the documentation recommends either.

## How long items are kept

Until every type is done with them, and no longer. By default there is no limit of age or size, as reaching one drops the oldest items in silence. `max_bytes` may be set and then goes with `DiscardNew`: a full stream refuses items, and their publisher hears it. `TopicStream::open` refuses an existing stream that would drop items otherwise.

A new subscriber hears the items handed out after it subscribed, as today. Reading older ones would need a stream that keeps everything, and a position per subscriber: that is an event log, and grains that need one can read a stream themselves.

**Delisting** a retired type means deleting its consumer, for which teatro-nats gets a function. Until then the stream keeps every item for it, so it grows. Unlike `Delist` it is done once and not once per key. No silo can do it alone, as it cannot tell a retired type from one whose silos are away.

## Kafka

The same shape fits: the key of the grain is the key of the record, a consumer group takes the place of the durable consumer, and retention is by time. Kafka acknowledges a position and not a record. So a silo commits up to the oldest item that is not finished, a crash repeats every later one of that partition, and a slow subscriber holds back the commits of its partition. Steps 2, 4 and 5 are therefore written in teatro-silo, without NATS, for both.

## Shared with other items

Items 183 and 184 also open streams. They should share with this one the code that opens or creates a stream and refuses an unsuitable or old server, the hex keys in subjects, the headers and the names of the settings (`stream`, `prefix`, `replicas`). The streams themselves stay apart: a log needs an order and deletes single entries, a work queue has one consumer per subject, and this one keeps items by interest. Atomic batches are not needed, as an item is one message. The first of the three to be built moves the shared code out of `directory.rs`.

## For the owner

1. Build it in this shape: at least once, and after a crash all subscribers of a type may hear an item again. Recommended.
2. Keep items until every type is done with them, with no reading of old ones, and with a retired type removed by the operator. Recommended. The alternative, a limit of age by default, loses items in silence.

## The work

The interface between A and B comes first and is small: a public function of teatro-silo that takes a key and an item, and ends as `Done` or `Again`. Then the pieces can be built side by side.

- **A. Handing out, in teatro-silo.** `Roster` in teatro-system `topic.rs`; in teatro-silo `topic.rs` its answer, `Subscribers` that do not enlist, the function above built on `insist`, a builder that hosts only the subscribers, and a public way to report an item given up. The check of the store goes to where `NotStarted` is made.
- **B. The stream, in teatro-nats.** A new `topic.rs` with the publishing grain, the consumers, `serve` and the function that retires a type; `config.rs`, `lib.rs`, and the shared code for streams.
- **C. The scenarios.** `topics.rs` and `topics/` of teatro-conformance, with a scripted source of items in place of NATS: what each row of the table above promises. Needs only the interface.
- **D. The tests against a server.** `tests/nats/topics.rs` of teatro-nats, and `crashes.rs` for silos killed while they hand out. After A and B, with the measurement in teatro-bench.

## Done when

An item whose publisher was answered reaches every subscriber, or is reported, when the silo that hands it out is killed at any step. More than 1,000 keys work on one stream with the default limits. A subscriber that subscribes, unsubscribes or publishes in its turn holds nobody up. A clean stop repeats nothing.

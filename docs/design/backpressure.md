# Backpressure across silos

A message to a full grain on another silo waits on the sender's silo, as it would for a full grain at home: in a queue of the calls grain (teatro-silo `cluster/calls/queues.rs`), which offers `ClusterConfig::offers` of them at a time. What a silo holds for its peers is limited by `ClusterConfig::ingress_requests`. One thing is left: a sender may wait for less than the response timeout (item 159 of [backlog.md](../backlog.md)). What was decided and rejected is under "Calls and backpressure" in [decisions.md](../decisions.md).

## A shorter wait for room

A sender must also be able to wait for room for less than the response timeout, so that a border can keep one outsider from making the others wait. The message's own deadline does not do it: `Message::TTL` belongs to the message type and also covers its time in the mailbox, and `Client::request`, which the router uses, takes no deadline. Proposed: a limit on the wait for room that a `Client` carries, for grains on the silo too, and a setting in `RouterConfig`, beside `plug_timeout`, that uses it.

## Done when

On tokio and on embassy, as a conformance scenario beside those in `queues.rs` of teatro-conformance, a sender's shorter wait for room ends in `Refusal::Full` at that time.

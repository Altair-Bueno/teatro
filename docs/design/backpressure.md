# Backpressure across silos

A message to a full grain on another silo waits on the sender's silo, as it would for a full grain at home. **Nothing is built yet.** What was decided and rejected is under "Calls and backpressure" in [decisions.md](../decisions.md).

## How it works

1. A message to a grain with room travels as today.
2. The silo of a full grain gives the message back at once with a receipt of its own, "full": it was certainly not queued. A full ingress keeps answering `Declined::Busy`, which refuses a call. The sender's link still holds the frame, so nothing is copied back.
3. The sender's silo then keeps a **queue for that grain**, for calls and one-way messages alike. Messages given back wait there, and later senders wait in their own tasks before their message leaves.
4. At most `W` messages of a queue at a time are **offered**: sent with leave to wait for a given time, in a new field of `Header`. The grain's silo lets an offered message wait for room in line with local senders, and withholds its receipt until it is queued. One whose leave ends first is given back as "full".
5. Each receipt lets the next message be offered, so nothing polls. Before it leaves, a message looks its grain up again. An empty queue is dropped.

## What the build must keep

- **Nothing runs twice.** Only a receipt that proves a message was not queued lets it be offered again.
- **At most `W` offered messages of one silo wait at a full grain's silo**, even over a link that loses receipts. So an offer of unknown fate frees its turn only once its leave has ended; one that certainly never arrived frees it at once. A leave starts as the message arrives, so the bound may be passed for as long as the message travelled.
- **After a crash of the grain's silo, a queue may stand still** until the leaves of its lost offers end. Those offers end as `NoReply`, since they may have run, and what waited longer than it may ends as `Refused`.
- **A queue holds up only senders of its grain.** A message given back frees its `in_flight` place, and an offer takes a turn of its grain's queue instead of one. Replies and outcomes never queue. Two full grains calling each other, or a grain calling itself through another silo, wait until their deadlines, as on one silo.
- **A one-way message is always held by something a drain of the sender's silo waits for** (item 83): its `in_flight` place, the `Hold` of the ingress, or its turn as an offer. The ingress holds one given back before its place or turn is freed, and lets go of it only once it has a turn. A drain waits for offers as for places, until their fate is known or their loss was told.
- **A waiting call is never dropped without an answer** while its silo runs, also when a drain ends: its caller may be on another silo. When a drain's window passes first, `Drained::cut_short` tells, as for any message waiting to be sent again.
- **A drain or a fence is not "full".** The grain's silo then gives offered messages back as `Declined::Fenced`, as today.
- **The silo that sent the message last holds it.** If silo B sent a call of silo A on, B queues it, and at the end tells A whether it was refused or its fate is unknown.
- **A caller that gave up is not served.** Its call is dropped when its turn comes, unless it was already offered.
- **One timer per silo** serves the messages given back, set to the earliest deadline or end of a leave. They need neither a task nor a timer each. A sender waiting in its own task has the one timer that every wait for room has today.
- **Nothing extra while mailboxes are unbounded**, except an empty header field and a look into an empty map.

## What bounds the queue

It has no limit of its own, since a full one would have to lose one-way messages whose senders already heard `Ok`. Other settings bound it:

- Only messages already on their way when the queue began can be given back. For one-way messages that is `ClusterConfig::in_flight` per peer, for calls `ClusterConfig::pending_calls`. Either is unbounded if set so.
- Later messages stay with their senders, who have not heard `Ok` yet.

## What senders hear

A call that waited on its own silo until its deadline, or the response timeout, was `Refused`. An offered call is given back a margin before that, so that it is `Refused` too; it gets `NoReply` only if that receipt is late or lost. A caller whose timeout ends asks the calls grain what became of the call, so that the two cannot race. A one-way message given up is reported as `Loss::Refused`.

## Settings

| Setting                    | Default | Cost                                                                                                                                          |
| -------------------------- | ------- | --------------------------------------------------------------------------------------------------------------------------------------------- |
| `W`, offers per grain      | 8       | Higher: more messages and tasks on the grain's silo, per sending silo. Lower: a smaller share of the grain, and fewer messages per round trip |
| Margin before the deadline | 100 ms  | Higher: calls stop waiting sooner. Lower than the way back: more `NoReply` instead of `Refused`                                               |

A sender must also be able to wait for room for less than the response timeout, so that a border can keep one outsider from making the others wait. The message's own deadline does not do it: `Message::TTL` belongs to the message type and also covers its time in the mailbox, and `Client::request`, which the router uses, takes no deadline. Proposed: a limit on the wait for room that a `Client` carries, for local grains too, and a setting of the router that uses it.

On embassy a channel holds `N` values, so at most `N` offers of a silo are out in total. Several full grains can then slow each other's queues, but not idle grains, as offers come back through a channel of their own.

## Order

Build this once three others landed: `Kind::NoReply` carrying a `CallError` (item 61), drains waiting for frames a peer may still give back (item 83), and the router's bound on the calls of sessions that ended (item 4), since those would wait longer than today.

## Done when

These hold on tokio and on embassy, each as a conformance scenario:

- a call to a full grain elsewhere waits and is then served, and is `Refused` at its deadline without ever running;
- calls and one-way messages to an idle grain are not held up by a full one on the same peer;
- one-way senders wait once the queue exists, and nothing given back is lost;
- two full grains calling each other, and a grain calling itself through another silo, end at their deadlines;
- waiting messages follow a grain that moved, was drained or was fenced, and hold up a drain of their own silo;
- no more than `W` offers wait at the grain's silo, also over a link that loses receipts, and the queue goes on afterwards;
- a caller that gave up is not served;
- local and remote senders to a full grain both make progress;
- a call sent on by a second silo waits there, and its caller hears `Refused`;
- a full ingress still refuses a call at once;
- a sender's shorter wait for room ends in `Refused` at that time.

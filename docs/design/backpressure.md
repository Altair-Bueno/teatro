# Backpressure across silos

A message to a full grain on another silo waits on the sender's silo, as it would for a full grain at home. **Nothing is built yet.** What was decided and rejected is under "Calls and backpressure" in [decisions.md](../decisions.md).

## How it works

1. A message to a grain with room travels as today.
2. If the grain's mailbox is open but has no room, its silo gives the message back at once with a receipt of its own, "full": it was certainly not queued. The sender's link still holds the frame, so nothing is copied back.
3. The sender's silo then keeps a **queue for that grain**, for calls and one-way messages alike. Messages given back wait there, and later senders wait in their own tasks before their message leaves.
4. At most `W` messages of a queue at a time are **offered**: sent with leave to wait for a given time. The grain's silo lets an offered message wait for room in line with local senders, and withholds its receipt until it is queued. One whose leave ends first is given back as "full".
5. Each receipt lets the next message be offered, so nothing polls. Before it leaves, a message looks its grain up again.

## Who owns what

- **The calls grain** owns each queue, its turns, and the state of each call: **waiting**, while no mailbox and no link can have it, those of its own silo included, or **away**. Every attempt marks the call away first, in one step with giving it a turn if it takes one: the first, an offer, one after a fence, and a delivery at home once the grain moved there. Only a receipt or a delivery that failed for certain marks it waiting again. At a silo that sent a call on, it keeps the same state under the caller's silo and the call's id.
- **A turn is freed** once the attempt is over: the message was queued, elsewhere or at home, or came back for certain, be it full, fenced or unreachable. One that came back fenced asks for a new turn once the fence is over. A delivery at home waits for room under the same leave as an offer. For an attempt of unknown fate, see below.
- **The ingress** holds the frames given back, each with its `Hold`, and the one timer that serves them all, set to the earliest deadline or end of a leave. They need neither a task nor a timer each. It sends a frame only on a turn from the calls grain. How it learns of turns is left to the build, but a full mailbox must not drop one.
- **A sender that waits before its message leaves** does so in its own task, with the one timer that every wait for room has today.

## What each receipt means

| What the silo asked finds                                                                                                                              | Receipt                                                                                           | What the sender's silo does                                 |
| ------------------------------------------------------------------------------------------------------------------------------------------------------ | ------------------------------------------------------------------------------------------------- | ----------------------------------------------------------- |
| mailbox open, no room                                                                                                                                  | "full" (new)                                                                                      | queues the message                                          |
| mailbox closed as its activation ended                                                                                                                 | none yet                                                                                          | nothing: the grain's silo looks the grain up again          |
| a fence or a drain                                                                                                                                     | `Declined::Fenced`                                                                                | sends it again once that is over, as today                  |
| it cannot take the grain: not hosted, placement forbids it, no activation started, its pinned grain is gone, or `SiloConfig::resolve_attempts` ran out | `Declined::Busy`                                                                                  | the call ends as `Refused`, the one-way message is reported |
| its ingress is full, for a call                                                                                                                        | `Declined::Busy`                                                                                  | the call ends as `Refused`                                  |
| its ingress is full, for a one-way message                                                                                                             | none until the ingress has room, and `Declined::Busy` if that takes until the message's time ends | waits for the receipt, then as above                        |
| the grain lives on a third silo, to which it sends the message on                                                                                      | taken, as soon as its ingress holds the frame with a `Hold`                                       | nothing more: the silo asked answers for the message now    |

The last row differs from today, where that silo answers only once its own link took the frame. If it queued the message first, the sender's `in_flight` places would fill up.

`Refusal::Refused` in `delivery.rs` stands for the first and the fourth row today, a closed mailbox included, and has to be split.

## What the build must keep

- **Nothing runs twice.** Only a receipt that proves a message was not queued lets it be sent again. The calls grain alone says how a call ended: a caller whose timeout ends asks it, hears `Refused` if the call is waiting and `NoReply` if it is away, and the call is then forgotten. One forgotten gets no turn, and is dropped if it comes back.
- **At most `W` offered messages of one silo wait at a full grain's silo**, even over a link that loses receipts. An offer of unknown fate frees its turn only once its leave has ended; one that certainly never arrived frees it at once. A queue is dropped only when nothing waits in it and none of its turns is out. A leave starts as the message arrives, so the bound may be passed for as long as the message travelled.
- **After a crash of the grain's silo, a queue may stand still** until the leaves of its lost offers end. Those calls end as `NoReply`, since they may have run, and what runs out of time meanwhile ends as `Refused`.
- **A queue holds up only senders of its grain**, as long as the ingress of the grain's silo is not full. A message given back frees its `in_flight` place, and an offer takes a turn of its grain's queue instead of one. Two full grains calling each other, or a grain calling itself through another silo, wait until their deadlines, as on one silo.
- **Links must not let withheld receipts hold up other frames.** A link keeps reading while receipts are withheld, so no limit that stops it from reading may count a frame until its receipt: offers could use it up and keep replies from being read.
- **Replies and outcomes never queue.** A full grain's silo lets an outcome wait for room and withholds its receipt, as today, and never answers it with "full".
- **A one-way message is always held by something a drain of the sender's silo waits for** (item 83): its `in_flight` place, the `Hold` of the ingress, or its turn as an offer. The ingress holds one given back before its place or turn is freed, and lets go of it only once it has a turn. A drain waits for offers as for places, until their fate is known or their loss was told. Today it asks the calls grain about places alone (`Sounding` in `cluster/calls.rs`), so it has to ask about queues and turns too, also as a message moves from one to the other, and `Client::settle` has to count a message given back as full among those that returned.
- **A waiting call is never dropped without an answer** while its silo runs, also when a drain ends: its caller may be on another silo. When a drain's window passes first, `Drained::cut_short` tells, as for any message waiting to be sent again.
- **The silo that sent the message last holds it.** If silo B sent a call of silo A on, B queues it, and tells A whether it was refused or its fate is unknown. It does so the margin of the settings below before A's caller stops waiting, or half of what is left if that is less, whether the call was offered or not: otherwise the caller hears `NoReply` first.
- **A caller that gave up is not served.** Its call is dropped when its turn comes, unless it was already offered.
- **Nothing extra while mailboxes are unbounded**, except two header fields and a look into an empty map.

## Time

Two fields join `Header`:

- **How long the caller still waits**, on every call. A call without a `Message::TTL` tells no silo today how long its caller waits, so one that sent it on could not know when to give it up. It is not a TTL: a call already queued runs as today, however late. Like the TTL, it shrinks with the time the frame spends on a silo.
- **The leave**, on offers only.

A message waits for room until its deadline, the end of its caller's wait or the response timeout, whichever comes first; one held for another silo ends earlier, as said above. Its leave ends before that by the margin of the settings below, or by half of what is left if that is less, so that the receipt is back in time. Every message can thus be offered, however short its deadline. One whose leave ended is not offered again: it waits on its silo and ends as `Refused` at its deadline.

The caller of a waiting call stops waiting one response timeout after it made the call, however long the call waited for room (`SiloConfig::response_timeout`), so a call that found room late has less time left for its reply.

## What bounds the queue

It has no limit of its own. A full one would have to lose one-way messages whose senders already heard `Ok`, and refusing calls there would refuse some that only came at a bad moment. Only messages already on their way when the queue began, or sent on for other silos, can be given back:

- One-way messages: at most `ClusterConfig::in_flight` per peer, unless that is unbounded.
- Calls of this silo: as many as were on their way. `ClusterConfig::pending_calls` bounds them only if set, and it is unbounded by default. Each has a caller that waits for it.
- Calls sent on for other silos: no setting of this silo bounds them, only what their callers' silos let out. They come from peers of the cluster, which are trusted, and only while those remember a grain where it no longer lives.

Each ends at its deadline at the latest. Later messages stay with their senders, who have not heard `Ok` yet.

## What bounds a silo's frames from its peers

**A limit must come back with this work, for every link alike.** The owner's rule is that a full ingress refuses, but a silo sets no limit today on the requests it holds between reading them and their receipt: `ClusterConfig::ingress_mailbox` counts them only until the ingress read them. One-way messages are limited by each sender's `ClusterConfig::in_flight` alone. So the ingress has to count what it holds until the receipt, or until it left again if this silo sends it on, in a setting documented by what it costs: first attempts, among them calls whose grain is still activating, offers, outcomes that wait for room, and messages it sends on. At the limit:

- **A call is refused** at once with `Declined::Busy`, an offered one too.
- **A one-way message or an outcome waits unread**, its receipt withheld, as in the overflow of a full mailbox today, and is read once the silo holds fewer. Nothing is given back, so nothing has to be woken elsewhere. One-way messages that wait there keep their `in_flight` places or their turns, which bounds them; outcomes are bounded only by how many `call_into` calls name a grain of this silo as `reply_to`, whichever silo made them.
- **Replies and `Moved` notices** are neither counted nor held up: they must not wait behind requests, so they need a way into the ingress of their own.
- **The link keeps reading.**

Offers of many full grains can use the limit up, and then idle grains of that silo are refused calls as well. That is meant: the silo is full then, and not only a grain of it. The offers of one full grain never do it, as long as the limit is above `W` times the number of sending silos; the messages for it that wait at a silo that sent them on have no such bound, and fill that silo's ingress. Outcomes that wait for one full grain count too, and can use the limit up by themselves. The builder may count outcomes apart instead, so that they do not.

## What senders hear

A call that never ran, whether it waited on its own silo or was given back after its offer, ends as `Refused`. It ends as `NoReply` if the receipt of its last attempt is late or lost. A one-way message given up is reported as `Loss::Refused`, or as `Loss::Lost` if its last attempt has an unknown fate. If it is a `call_into`, its continuation also gets an outcome, `Refused` or `NoReply` by the same rule as a call; `abandon` in `cluster/ingress.rs` tells both today.

## Settings

| Setting                    | Default | Cost                                                                                                                                          |
| -------------------------- | ------- | --------------------------------------------------------------------------------------------------------------------------------------------- |
| `W`, offers per grain      | 8       | Higher: more messages and tasks on the grain's silo, per sending silo. Lower: a smaller share of the grain, and fewer messages per round trip |
| Margin before the deadline | 100 ms  | Higher: offers stop waiting sooner. Lower than the way back: more `NoReply` instead of `Refused`                                              |

A sender must also be able to wait for room for less than the response timeout, so that a border can keep one outsider from making the others wait. The message's own deadline does not do it: `Message::TTL` belongs to the message type and also covers its time in the mailbox, and `Client::request`, which the router uses, takes no deadline. Proposed: a limit on the wait for room that a `Client` carries, for local grains too, and a setting in `RouterConfig`, beside `plug_timeout`, that uses it.

## On embassy

- A channel holds `N` values, so at most `N` offers of a silo are out in total. Several full grains can then slow each other's queues, but not idle grains, as offers come back through a channel of their own.
- Its channels wake every sender that waits for room, and the first to run takes it. So there is no line there, for local senders either: an offer may lose to them until its leave ends, and its call is then `Refused`. That offers get a turn among local senders is promised only on bindings whose channels serve those who wait in order.

## Order

Build this once `Kind::NoReply` carries a `CallError` (item 61).

## Done when

These hold on tokio and on embassy, each as a conformance scenario unless another place is named:

- a call to a full grain elsewhere waits and is then served, and is `Refused` at its deadline without ever running;
- a call whose timeout ends just as it is offered, delivered at home, or sent again after a fence is never `Refused` and then run;
- a call to a grain that the other silo does not host, or cannot start, is refused at once and not sent again;
- a call without a TTL that a second silo sent on waits there, and its caller hears `Refused` before its own timeout;
- calls and one-way messages to an idle grain are not held up by a full one on the same peer, whose ingress is not full;
- one-way senders wait once the queue exists, and nothing given back is lost;
- two full grains calling each other, and a grain calling itself through another silo, end at their deadlines;
- waiting messages follow a grain that moved, was drained or was fenced;
- a drain of the sender's silo waits for a message given back and for one that is offered, and reports `Drained::cut_short` when its window passes first;
- after a crash of the grain's silo, calls that were offered end as `NoReply`, the others as `Refused`, and none waits past its deadline;
- no more than `W` offers wait at the grain's silo over a link that loses receipts, also when the queue ran empty meanwhile and began anew, and the queue goes on afterwards;
- a deadline shorter than the margin still lets a call be served when room appears in time;
- an outcome to a full grain waits there and arrives;
- a `call_into` given up in the queue gives its continuation an outcome, and the hooks hear of it;
- messages to idle grains pass while the silo they are sent to holds others that it sends on;
- a message that meets a mailbox closing as its activation ends reaches the next one, and is not told "full";
- a caller that gave up is not served;
- offers get their turn among local senders to a full grain, on tokio only;
- a full ingress still refuses a call at once;
- requests from peers that a silo holds stay within the limit of its ingress, for each kind "What bounds a silo's frames from its peers" names, and at the limit calls are refused, one-way messages arrive later and replies still pass;
- a sender's shorter wait for room ends in `Refused` at that time.

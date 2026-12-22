# Backlog

Numbers are stable, so finished items leave gaps; remove an item in the commit that finishes it. Work pinned by an ignored scenario is listed with its reason in the `@open` lists of [conformance.rs](../crates/teatro-silo/src/conformance.rs) and [conformance/timers.rs](../crates/teatro-silo/src/conformance/timers.rs), and is repeated here only to add to it.

## Delivery, drains and fences

- **47. Waiting for a host belongs to drains only.** Step 1 of [design/drain.md](design/drain.md).
- **48. A drain must wait for its last turns' replies.** Step 2 of [design/drain.md](design/drain.md).
- **61. Some refused calls are still reported as `NoReply`.** A call one silo sent on and the next declined, and the outcome of `call_into` once the call was taken, cannot say "refused": no `Kind` of frame carries it. Recommended: add one when the wire format next changes for another reason.
- **62. One-way messages nobody confirmed are told apart poorly.** One whose link never answered comes back as `Undelivered` although it may still arrive, so the router answers 503 for it. Behind a proxy, tonic reports a frame answered `UNAVAILABLE` as lost, since only a failed connect proves it never arrived (`fate_of` in teatro-tonic `link.rs`). **Needs a decision:** are both acceptable?
- **49. A full ingress mailbox still holds calls.** A call is refused at once when the grain's mailbox is full, but waits until its deadline when the peer's `Ingress` mailbox is (`cluster/ingress.rs`). No scenario covers it.
- **32. What a fence still lets through.** A store can't check fencing tokens, so it can't refuse a late write from a silo that doesn't know it is fenced; leftovers live in memory and are lost with a silo that stops for good. `ClusterConfig::fence_margin` must cover slow reads (accepted), and the fence window must stay shorter than the response timeout.
- **36. What remote backpressure still doesn't do.** The places of `ClusterConfig::in_flight` are per peer, so one busy grain delays sends to idle ones, a message with no TTL can wait the response timeout twice, and a hung gRPC peer holds places until keepalive notices. With `max_forwards` of 1 or less, a silo that doesn't host the interface reports `Loss::Forwarded` where a hosting one reports `Loss::Lost`.
- **59. `Activated` and the bare renewal task sit outside the three kinds.** `Activated` (teatro-core `grain.rs`) is a lifecycle message only the runtime sends, and membership renewal (`cluster/ingress.rs`) is a task, not a grain. **Needs a decision:** should either be replaced by ordinary grains and messages?
- **60. What a drain promises is written nowhere.** Proposed: no loss, and no error within a message's deadline, at a drain; best effort at a fence; at most once at a crash. **Needs a decision:** is that the promise to document?
- **63. A task the executor refuses is lost unseen.** `Spawner` drops a task its binding refuses, and whoever handed it over only heard that the spawner's mailbox took it. On embassy, whose task queue is bounded, that loses replies, topic deliveries, outcomes and activations. Recommended: the spawner keeps the task and tries again, so that its mailbox fills and the waiting already built for a full spawner applies.
- **64. Topic items reach some subscribers twice when the spawner is full.** `Subscribers` hands an item out in chunks and answers `NoReply` if a later chunk finds no room, or if its waits add up past the response timeout, so `Fanout` offers the whole item again. Recommended: offer again only the chunks that were not handed out.
- **65. Topic items given up on are only logged,** and only with the `tracing` feature: the undelivered hooks don't hear of them (`retry` in `topic.rs`). An item for a subscriber type the silo hosts but its `Fanout` doesn't know always ends this way, since `call_unrouted` refuses a holder that is this silo.
- **66. A stream never forgets a subscriber type.** Nothing removes an entry of `Stream`'s `types`, so a type no silo serves any more costs every published item a task that retries until `delivery_attempts` run out.
- Other drain work follows the build plan in [design/drain.md](design/drain.md).

## Timers and reminders

- **51. What acknowledged firings leave open.** A firing's outcome is lost when the spawner of the target's silo is full, and the firing is then delivered again only after `ack_wait`. The router refuses frames with a continuation, so a silo behind it cannot fire timers of grains inside. A grain whose mailbox is full whenever its reminder grain looks, once per `retry_every`, is starved of firings, as they hold no place in line. A remote firing counts as handled only if the codec reads `Handled` from any reply's bytes, as `Postcard` does; one that rejects trailing bytes would repeat one-shots for ever. **Needs a decision:** what are `ack_wait` (fixed or derived from the response timeout), the retry limit for a turn that always fails, and what a drain does when the next silo's clock is full?
- **50. Faster timer starts.** Step 1 of [design/reminders.md](design/reminders.md).
- **45. Reminders become the only scheduling concept.** Wake-up after a crash, a wall clock, durable stores and one API follow [design/reminders.md](design/reminders.md). The messages and stored table of the reminder grain are not in the golden files of `teatro-test`. **Needs a decision:** what wakes reminder grains after a crash: a scan of the store when a silo starts (recommended for per-silo stores), sharded wake slots (for shared ones), or nothing?
- **38. Gaps of the turso reminder backend.** It goes away with the one-API step of [design/reminders.md](design/reminders.md); until then `teatro-turso/src/reminders.rs` needs a database file of its own, never purges tombstones, doesn't follow wall-clock jumps and isn't configurable through the example's `Deployment`.
- **7. `SetReminder` for one concrete grain type doesn't compile.** A rustc limitation hits hand-written contexts implementing `SetReminder<G>` for a single `G`; implementing it for any `G` works. Recommended: document that workaround until the trait is next reworked.

## Router and trust

- **53. Bound sessions that are still being authenticated.** They can fill a shard of `teatro-router` (`session.rs`) and keep real peers out, as an ignored test in its `tests/router/border.rs` shows. Decided: give them a separate bound of their own.
- **3. Untrusted edges as full cluster members.** A compromised edge can claim another edge's devices (claim keys carry no owner), supersede or fence other edges by name and forge join and leave events, and with tonic `Senders::Certified` silos sharing a host can send as each other; the `provision` binary of `examples/cloud-to-things` has only run in its test. Recommended: keep untrusted edges outside the cluster, behind the router of [design/router.md](design/router.md).
- **4. Message attestation, replay protection and the other frame holes** are covered by the build plan in [design/router.md](design/router.md). **Needs a decision:** is replay protection a window per session, only where the transport gives none, with no exactly-once promise (recommended)?
- **54. Open points of the router's first version.** Refresh relies on the client sending `teatro-refreshes`, so narrowing can't be enforced without it (`http.rs`); plugs are `SiloOnly` pinned grains; session deadlines are only checked on a shard's turns. **Needs a decision:** are these three acceptable, or should refresh, plug hosting and session deadlines change?
- **55. Hub silos.** A silo can't take calls for an interface it only reaches with `host_remote`, as the hub of a star topology did. **Needs a decision:** do hub calls come back, as router imports ([design/router.md](design/router.md))?

## Clusters and directories

- **34. Takeover from a silo whose NATS hangs takes two response timeouts.** The holder is forgotten only when the link gives up on a frame, and the NATS link does so after the frame's wait plus `LinkConfig::timeout`. Recommended: forget remembered locations on the holder's leave or session end (`activator.rs`), then measure the hung-NATS test with the other silo asking before the stall.
- **56. A NATS claim under an expired session writes its record first.** `claim` in `teatro-nats/src/directory.rs` writes before `confirm` refuses, and the record stays until upkeep sweeps it. Checking first costs a round trip on every live claim.
- **57. One etcd timeout, two errors.** `EtcdDirectory::connect` sets the same request timeout on the client and on its own timer (`within`), so a slow request ends as either of two `Error` variants.
- **41. Where remote and local still differ.** Codec bounds are checked only where a real silo is assembled (kept: no remote-path test kit), and neither the tonic proto nor the backends' own records in etcd, NATS and turso are pinned by golden files. Not verified: whether the tonic server acknowledges only after the ingress accepts a frame, and how pinned, pooled and `Worker` grains behave when reached from another silo.
- **52. Tombstones left by cleared grains.** After `Persistence::Clear`, turso keeps a tombstone row and NATS a delete marker. **Needs a decision:** accept this, or add a store-side purge with its own setting?
- **44. Silos in one process.** Linking them is planned in [design/silo-groups.md](design/silo-groups.md). **Needs a decision:** is one silo with two executors enough? If not: does a group join a cluster as one peer or several, may one interface have several members, and may `#[local]` messages cross?
- **37. etcd can't wait on a single-threaded binding.** `EtcdDirectory::connect` needs a `Send + Sync` binding, so the example's edge silo passes a `Tokio` one beside `TokioLocal`. Recommended: leave it until a silo needs a clock that isn't tokio's.

## Engine and code health

- **9. The engine is written twice.** The `flavor!` and `dispatch!` macros of teatro-silo repeat the engine with `Send` bounds on every function, because `Channels::Sender<T>` can't be inferred `Send`. A single concrete channel type is ruled out (bindings bring their own); recommended: try item 29, then a `Flavor` trait.
- **29. Spike: infer `Send` through a trait defined only for `Send` values.** The open problem is that shared types name the sender through `Channels`, and Rust can't state that two traits' senders are the same type. Recommended: spike on `delivery.rs` alone, keeping channels pluggable.
- **27. Implicit state machines** (all in teatro-silo unless named; clarity only). Make explicit: `Slot::Active` and `draining`/`drained` in `activator.rs`; `fenced`/`alarmed` and the `started`/`receipt` pair in `cluster/ingress.rs`; `Unsaved` and `Retiring` with `closed` in `activation.rs`; `Place` in `delivery.rs`; `Sink::wire` in `host.rs`; `Member::left` in teatro-nats `presence.rs`; the hand-kept `remembered` and `flying` counters.
- **31. Where delivery time goes.** Left for the end: profile before changing anything, and nothing covers the etcd and NATS directories or `Send` grains over gRPC (`teatro-bench`). The parked one-shot reply channel (branch `oneshot-followup`, breaking for `Channels` implementors) cuts allocations but slows one-way sends to stored grains, and needs a rebase and a comparison. **Needs a decision:** take the one-shot reply channel, and in which form?
- **42. Waiting senders on embassy wake each other in a loop.** An embassy channel keeps one waker (`teatro-embassy/src/channel.rs`). Recommended: a bounded queue of wakers, only once an embedded silo has several blocked senders.
- **10. Repeated helpers.** `query_turn`, `run_virtual` and `run_pinned` in `activation.rs` keep their own loops, and some `poll_fn(poll_recv)` copies could use `Channels::recv`. `run_stateless` and `run_pool` stay separate by design.
- **5. Where `as Grain` can't be checked or written.** `pin`, `pin_all` and `pool` can't route `as Grain`, `host_remote` routes aren't checked, and the `Stored<..>` field type for `routes!` users is long. Recommended: add a type alias now, and route pinned grains by mailbox when one needs it.
- **18. `routes!` accepts only single-path bounds** (`binding.rs`). A bound such as `Future<Output = ()> + 'static` needs hand-written `Route` impls.
- **19. Limits of the topic and stored-grain bundles.** A topic takes at most eight subscriber types, a bundle always hosts its own store, and `Stores` and `Stored` are one letter apart. Recommended: a `host_stored` variant taking an existing store host, when needed.
- **40. "Local" means two things.** It names the single-threaded flavour (`LocalDispatch`, `TokioLocal`) and "same silo" (`call_local`, `#[local]`). Recommended: settle the vocabulary, then rename in one breaking commit per crate.
- **43. An allocator passed to the silo.** Parked until `allocator_ext` is stable, since today it would pay off only on embedded targets and platforms should behave alike.

## Tests

- **21. The in-memory directories are laxer than the real ones.** In `KitClaims` an advertisement has no lease of its own and a silo that left and joins again at the same address revives its record; the kit's links also carry no incarnation.
- **58. The etcd failover test checks less than the NATS one.** `grains_of_a_silo_that_died_go_on_elsewhere_with_etcd` (teatro-nats `failover.rs`) checks the dead silo's session less strictly.
- **16. Test helpers copied per file,** such as `ask` and `network`. Recommended: share one when a third identical copy appears.
- **23. teatro-test limits.** Hosted grains and exactly compared messages must be `Send`, a hosted turn must finish in one poll, and generic helpers need long bounds. Recommended: document until a test needs one lifted.
- **39. Small test hazards.** The server watchdog in `teatro-fixtures/src/server.rs` is unix-only, `grains_have_one_holder_for_long` runs only by hand (run it before a release), and no test asserts the derive-where `Debug` output.

## History and exploration

- **25. Commit messages that need correcting.** 8d1fb43 overclaims (see item 5) and f4159b7 lacks its `BREAKING CHANGE` footer. Recommended: note both in the changelog, not rewrite history.
- **30. Replayable messages.** `Channels` values are envelopes with in-process reply senders, which can't be journalled. Recommended: design first what is replayed and at which layer (ingress, store or a journal grain).
- **28. Integrations.** MQTT, Kafka, Redis, Kubernetes, Mongo, Postgres, wasm-pack and wasmer. Recommended: start with MQTT, the natural cloud-to-edge gateway.

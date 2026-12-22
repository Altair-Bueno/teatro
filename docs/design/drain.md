# A transparent drain

Draining a silo without callers seeing errors. Built: `Running::drain`, `DrainConfig` and `Drained` (`crates/teatro-silo/src/host.rs`, `config.rs`), redirection and parking while draining (`activator.rs`: `redirect`, `settle_draining`) and the clock's `Flush` (`clock.rs`). The rustdoc of `Running::drain` states the behaviour.

## The contract and its reasons

- **Transparent** is what [vision.md](../vision.md) promises: no loss and no error within a message's deadline at a drain; best effort at a fence; at most once at a crash.
- **It can only be a bounded pause**: one activation per grain, so the old one finishes, saves and releases before the next loads.
- **State follows only a shared store.** With a per-silo store, a grain may start again from `Default` on another silo, after a drain and also after any idle retirement, while its old value stays behind. Only grains that cannot leave stay with their state.
- **Some things cannot move**: pinned grains, `SiloOnly` grains and `NextTo` a capability. Draining their silo is an outage of that capability: callers wait while it drains, and those on other silos fail once it left the directory, even if the same named silo (`ClusterConfig::name`) returns within their deadlines (step 1). A pinned grain whose state must survive should be a stored virtual grain.
- **A crash hands nothing over**: queued mail and deferred turns are lost, and a frame whose link did not answer is never sent again.
- **No lifecycle hooks on grains.** What must hear of a drain registers with `Boot::on_drain` and sends ordinary messages.
- **Waiting for a host is for drains.** Outside one, senders of a grain no silo can host, or whose directory does not answer, fail at once. A drain is over once its silo left the directory (`DrainingApi` in `cluster.rs`).

## Left to build, in order

The reasons of the ignored scenarios call step 2 "drain lane D2", and steps 3 and 4 "drain lane D3".

1. **Callers of a last host that already left**, as between the two halves of a restart, fail at once, since nothing in the directory outlives the silo. Making them wait needs something that does: a mark kept for a configured grace, which every directory would have to support. **Needs a decision:** is failing at once acceptable?
2. **Replies of the last turns leave before `drain()` returns**, to other silos too: check for a drain request before each turn and carry the drain's completion through the reply path until the link answers. No wire change. Done when the ignored scenario for replies leaving through the spawner passes.
3. **Outcomes and replies are not dropped when the spawner is full.** `Proceed` is a synchronous callback and cannot wait; it would have to return a future. Done when the two ignored "spawner is full" scenarios in `conformance.rs` pass.
4. **On embassy, an outcome for a retiring grain leaves before the drain returns** (the ignored `outcomes_for_a_retiring_grain_leave_before_the_drain_returns`).
5. **Pin the per-silo store contract** with a scenario (proposed `per_silo_rows_do_not_follow_an_idle_grain`). Done when it shows a grain starting fresh elsewhere after idling out.
6. **Rebalancing** (not designed): a per-key "retire now" that is not a drain, a policy and trigger, steering placement away from the current silo, and limits against moving a grain back and forth.

Accepted limits, pinned by ignored scenarios: messages sent once an activation ended may overtake those still handed on, and dropping the `drain()` future drops what it was handing on.

## Prior art for rebalancing and state hand-over

Orleans 8 migration carries in-memory state to the next activation (`IGrainMigrationParticipant`). Akka Cluster Sharding buffers a shard's messages during hand-off and drops on overflow. Both from memory, not checked against sources.

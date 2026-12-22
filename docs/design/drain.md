# A transparent drain

Draining a silo without callers seeing errors. Built: `Running::drain`, `DrainConfig` and `Drained` (`crates/teatro-silo/src/host.rs`, `config.rs`), redirection and parking while draining (`activator.rs`: `redirect`, `settle_draining`) and the clock's `Flush` (`clock.rs`). The rustdoc of `Running::drain` states the behaviour.

## The contract and its reasons

- **Transparent** is what [vision.md](../vision.md) promises: no loss and no error within a message's deadline at a drain; best effort at a fence; at most once at a crash.
- **It can only be a bounded pause**: one activation per grain, so the old one finishes, saves and releases before the next loads.
- **State follows only a shared store.** With a per-silo store, a grain may start again from `Default` on another silo, after a drain and also after any idle retirement, while its old value stays behind. Only grains that cannot leave stay with their state.
- **Some things cannot move**: pinned grains, `SiloOnly` grains and `NextTo` a capability. Draining their silo is an outage of that capability: messages sent while it drains wait until their deadline, and arrive if the same named silo (`ClusterConfig::name`) returns before that; those first sent once it left the directory fail at once. A pinned grain whose state must survive should be a stored virtual grain.
- **A crash hands nothing over**: queued mail and deferred turns are lost, and a frame whose link did not answer is never sent again.
- **No lifecycle hooks on grains.** What must hear of a drain registers with `Boot::on_drain` and sends ordinary messages.
- **Waiting for a host is for drains.** Outside one, senders of a grain no silo can host, or whose directory does not answer, fail at once. For new messages a drain is over once its silo left the directory (`DrainingApi` in `cluster.rs`); a sender told to wait before that waits until its deadline.

## Left to build, in order

The reasons of the ignored scenarios call steps 1 and 2 "drain lane D3".

1. **Replies to other silos are not dropped when the spawner is full.** `Answering` in `cluster/ingress.rs` starts a task from a synchronous callback, which cannot wait. Outcomes go through the silo's own ingress then (`without_task` in `context.rs`), but a reply is for a link. The ingress needs a task too, so with the executor full as well, an outcome for a virtual grain is still given up, though the undelivered hooks hear of it. Done when the ignored `replies_to_other_silos_while_the_spawner_is_full_are_answered` passes.
2. **The outcome of a call between two grains of the draining silo leaves before the drain returns** (the ignored `outcomes_between_drained_grains_leave_before_the_drain_returns`, seen on embassy). No request from another silo leads to it, so nothing holds the drain up: `IntoReply` would have to carry a hold of its own into its task. Item 116 of the [backlog](../backlog.md) covers it.
3. **Pin the per-silo store contract** with a scenario (proposed `per_silo_rows_do_not_follow_an_idle_grain`). Done when it shows a grain starting fresh elsewhere after idling out.
4. **Rebalancing** (not designed): a per-key "retire now" that is not a drain, a policy and trigger, steering placement away from the current silo, and limits against moving a grain back and forth.

Accepted limits, pinned by ignored scenarios: messages sent once an activation ended may overtake those still handed on, and dropping the `drain()` future drops what it was handing on.

Accepted limit without a scenario: a message that a link took, and that came back `Gone` or `Unreachable` without anyone having told of a drain, fails once the directory names nobody. So a message caught between a drained silo's leaving and its link's answer, or whose next host crashes too, may fail before its deadline.

## Prior art for rebalancing and state hand-over

Orleans 8 migration carries in-memory state to the next activation (`IGrainMigrationParticipant`). Akka Cluster Sharding buffers a shard's messages during hand-off and drops on overflow. Both from memory, not checked against sources.

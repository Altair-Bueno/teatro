# A transparent drain

Draining a silo without callers seeing errors. Built: `Running::drain`, `DrainConfig` and `Drained` (`crates/teatro-silo/src/host/running.rs`, `config.rs`), redirection and parking while draining (`activator/routing.rs`: `redirect`; `activator/settling.rs`: `settle_draining`) and the clock's `Flush` (`clock/`). The rustdoc of `Running::drain` states the behaviour.

## The contract and its reasons

- **It can only be a bounded pause**: one activation per grain, so the old one finishes, saves and releases before the next loads.
- **State follows only a shared store.** With a per-silo store, a grain may start again from `Default` on another silo, after a drain and also after any idle retirement, while its old value stays behind. Only grains that cannot leave stay with their state.
- **Some things cannot move**: pinned grains, `SiloOnly` grains and `NextTo` a capability. Draining their silo is an outage of that capability. For senders on other silos that remember where a pinned grain lives, it begins late: calls are served as long as the process runs, and one-way messages until the drain waits for pinned grains. Any other message sent while it drains waits until its deadline, and arrives if the same named silo (`ClusterConfig::name`) returns before that; those first sent once it left the directory, by a silo that does not remember it, fail at once. A pinned grain whose state must survive should be a stored virtual grain.
- **No lifecycle hooks on grains.** What must hear of a drain registers with `Boot::on_drain` and sends ordinary messages.
- **Waiting for a host is for drains.** Outside one, senders of a grain no silo can host, or whose directory does not answer, fail at once. For new messages a drain is over once its silo left the directory: until then its advertisement says that it drains, and a lookup that finds no host answers `Located::Draining`. A sender told to wait before that waits until its deadline. Firings, their acknowledgements and the clock's `Due` are the exception: a silo that drains itself gives them up once the directory names no host (see [decisions.md](../decisions.md)).

## Left to build, in order

1. **Pin the per-silo store contract** with a scenario (proposed `per_silo_rows_do_not_follow_an_idle_grain`). Done when it shows a grain starting fresh elsewhere after idling out.
2. **Rebalancing** (not designed): a per-key "retire now" that is not a drain, a policy and trigger, steering placement away from the current silo, and limits against moving a grain back and forth.

Accepted limit, pinned by an ignored scenario: messages sent once an activation ended may overtake those still handed on.

Accepted limit without a scenario: a message that a link took, and that came back `Gone` or `Unreachable` without anyone having told of a drain, fails once the directory names nobody. So a message caught between a drained silo's leaving and its link's answer, or whose next host crashes too, may fail before its deadline.

## Prior art for rebalancing and state hand-over

Orleans 8 migration carries in-memory state to the next activation (`IGrainMigrationParticipant`). Akka Cluster Sharding buffers a shard's messages during hand-off and drops on overflow. Both from memory, not checked against sources.

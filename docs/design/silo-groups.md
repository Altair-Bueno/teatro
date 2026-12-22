# Silo groups in one process

Several silos of different types or flavours in one process (say a persistent one on fast cores and a volatile one on efficiency cores) calling each other. **Nothing is built**, and it is built only if one silo with two executors turns out not to be enough.

## Constraints and reasons

- **Backends are already chosen per interface**, so a group is not needed to mix stores. What it adds is separate thread sets and flavours, so cross-thread cost is intrinsic.
- **Silos of different types cannot share mailboxes.** The `Sink<S>` in every `Envelope` holds the reply sender, the silo reference and continuations; the channel family is not the obstacle. `Host::share` works only within one silo type.
- **A `TokioLocal` member's delivery code cannot run on another member's thread**, so anything entering it needs a reader task there.
- **Core affinity is the application's**: `Tokio::new` and `TokioLocal::new` take the consumer's runtime. Nothing in teatro stops two silos running on two runtimes.
- **A turn on fast cores awaiting a slow-core member runs at that member's speed**, including outside traffic if a shared ingress sits there.
- **Time does not cross bindings**: each has its own clock origin, so deadlines travel as a TTL.

## Options

- **No group**: one silo with a `SpawnApi` route per host, giving two executors with one ingress and no link, if both halves are multi-threaded. Settle first whether this is enough.
- **One placement table**: each interface lives on one member; others reach it through a sibling. No lookup or claim crosses.
- **One ingress, calls grain and set of links** facing the cluster, so peers see one silo. It needs the previous option anyway, and calls hold senders typed by silo.
- **Link A, the test kit's link hardened** (`KitLink` in `conformance.rs`): feasible with no engine change. It needs a claims backend other silo types can reach (without one, a static directory), backpressure instead of refusal on a full wire, leases that end without `Leave`, no test hooks, and its own crate with a `bon` config. `KitLink` spawns its settle task after sending, so a refused spawn reports a sent frame as refused; on embassy that can duplicate it.
- **Link B, typed doors** (proposed): a channel of `(key, request, ttl, reply closure)` per interface, a `Sibling` variant of `Hosting` and `Target`, a reader task per door that spawns per hand-over so a slow grain cannot stall it, and a new `Outcome` variant for the reply. No codec; `Send` follows the key and request. It saves protocol cost, not thread wakes.

## Left to build, in order

1. **Measure** the kit pair on two runtimes and on a `TokioLocal` thread, against a bare cross-runtime ping-pong. Done when it is known whether protocol cost or wakes dominate.
2. **Two silos of different types call each other over the kit link**, test first, with no engine change. Done when both directions work on two runtimes.
3. **Link A as a product.**
4. **Link B**, only if step 1 shows protocol cost dominates.
5. **A shared ingress**, only if one lease per process matters. Until then members join an outside cluster as separate peers, and drain in this order: withdraw advertisements, drain both, let stores save, then `Leave`.

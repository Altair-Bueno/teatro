# Decisions

Decisions taken in this project, by its owner or as [vision.md](vision.md) allows, with their reasons and the alternatives rejected, so they are not proposed again.
A decision that no longer stands is replaced, not annotated. Open and unbuilt work lives in [backlog.md](backlog.md).

## Principles

- **Operations on silos must not affect running grains** (2026-12-21). The framework is meant to be transparent, so no design may be sensitive to downtime or lose messages by default.
- **Peers on other silos should feel local** (2026-12-20). A difference a caller can observe between a local and a remote grain is avoided, also across a trust boundary (2026-12-21).
- **The user picks what teatro cannot guarantee for every system, such as whether state follows a grain** (2026-12-21). Rejected: dehydrating state at a drain, handing it over, or letting peers read each other's stores.
- **Every potential message loss gets a conformance scenario** (2026-12-21). One nobody fixes yet is still compiled, and ignored with its reason, in the `@open` list of `conformance_tests!`.
- **The conformance suite uses only the engine's public API** (2026-12-22). The engine's API stays clean, and nothing is exposed for tests. See [backlog.md](backlog.md).
- **`Activated` and the membership renewal task stay** (2026-12-22). Every grain may ask for `Activated`, so it is no special kind, and a silo's lease must not wait for a grain's turn.
- **All platforms behave the same** (2026-12-21). So no allocator hook that would pay off only on embedded targets; revisit once `allocator_ext` is stable.
- **All use cases in [use-cases.md](use-cases.md) are supported** (2026-12-21). This is why remote grains must feel local across trust boundaries, and why a border router exists.

## Channels and engine

- **Channels stay pluggable** (2026-12-20). A binding must be able to bring its own `Channels`, for example persistent ones for replay. Rejected: pinning the multi-threaded flavour to tokio's or `async-channel`'s channel type.
- **The engine's flavour is a type parameter, and `Send` is checked where a task is made** (2026-12-22). An `async fn` without `Send` bounds is still `Send` when what it holds is, so one body serves both flavours. What differs, which is waiting for room, running a turn, entering the silo's own ingress and making a task, goes behind traits of the flavour, implemented for any value on one thread and for `Send` values across threads. A generic body cannot say that a future without a name is `Send`, so each kind of task is a method of such a trait. Shared callers declare one bound per route and one per silo, whose supertraits hold the list of channel ends that must be `Send`; bindings implement nothing new. Rejected: naming channel ends through a trait defined only for `Send` values, which works, but every type and function that names one must then repeat the bound; an `unsafe` promise by each binding, which the safe way makes needless; and a bound over all types, which is unstable, and would ask for `Send` ends even of values that are not `Send`, as `for<T: Send>` is refused on nightly too. See [backlog.md](backlog.md).
- **The binding waits for room and the spawner holds the task** (2026-12-22). The executor knows when it has room again, so nothing polls and nothing needs a setting; the spawner's mailbox fills meanwhile, which its senders already handle. Rejected: the spawner trying again on a timer. See `SpawnLocal::offer_local`.
- **Trace hooks may default to OpenTelemetry behind the `opentelemetry` feature** (2026-12-21). `tracing` alone cannot link spans across silos. Elsewhere libraries use plain `tracing`, and wire header fields never depend on a cargo feature.

## Drain and fences

- **A fence drains before the claims lapse instead of dropping work** (2026-12-21). Messages must not disappear, so queued ones are served or handed back, and senders wait for the next holder. See `ClusterConfig::fence_margin`.
- **A turn running at the fence deadline finishes** (2026-12-21). The owner accepted that a slow read may then answer with stale state; `fence_margin` is the knob.
- **Order per sender is not guaranteed, including across a retirement** (2026-12-22). Ordering is out of scope, which lets a draining silo take messages in for a retiring grain without deadlocking self-sends.
- **A drain waits for the replies to other silos, tracked from when the silo's `Ingress` takes each request in** (2026-12-22). The request, then its reply, holds one channel sender until a link took the reply. Rejected: links confirming outbound frames, which needs a wire change; and tracking per activation, because an activation knows neither the replies that left their turn just before it heard of the drain, nor those of older, fenced activations, nor the outcomes on their way to it. The silo's own requests that a peer refused, and one-way frames that found the ingress's mailbox full, are handed to the ingress at once and wait there, so that this one hold covers them too. Rejected: tasks that wait elsewhere and ask the ingress for a hold, a second protocol for the same end.
- **A message still waiting to be sent again when a drain's window passes is told only through `cut_short`, not to the undelivered hooks** (2026-12-22). The executor may go on running and still deliver it, and a false report of a loss is as wrong as a missing one; `cut_short` says that something was left. Rejected: reporting it lost as the window passes.
- **Senders of a grain no silo can host wait for a host only during a drain** (2026-12-22). Outside one, a grain that may be gone for good must not cost every caller the full timeout. A message told to wait because of a drain waits until its own deadline, also after the drained silo left the directory, since a drain must fail no message within its deadline; one first sent after that fails at once. Rejected: failing the waiting ones as the silo leaves, and a mark in the directory that outlives the silo, which every directory would have to keep and expire.

## Timers and reminders

- **One scheduling concept, with the backend chosen by the silo** (2026-12-21). A grain cannot choose durability per name. Rejected: separate timer and reminder APIs long term, and a third, activation-scoped timer. See [backlog.md](backlog.md).
- **A timer has one cluster-wide identity, its target grain and name** (2026-12-21). Starting it again replaces it from anywhere. Rejected: per-silo timers, which fired twice after a grain moved, and ending the old copy as a stopgap.
- **One stored reminder grain per target, and one clock grain per silo** (2026-12-21). Rejected: an Orleans-style pinned grain holding every timer of a silo, which loses that identity, and a task per timer, which lost or leaked schedules.
- **A firing is a queued message, never a callback** (2026-12-21). Firings are sent with a continuation whose outcome comes back as a message; rejected: a task that waits for the acknowledgement. See [backlog.md](backlog.md).
- **A one-shot timer whose turn keeps failing is fired for ever, at growing intervals** (2026-12-22). Giving up by default would lose it. `FiringConfig::ack_wait` stays fixed, because the response timeout does not measure the target's queue. See [backlog.md](backlog.md).
- **After a crash, a silo scans its own store for timers; shared stores get wake slots** (2026-12-22). A store shared by all silos is too large to scan at every start. See [design/reminders.md](design/reminders.md).
- **A stop may miss a timer kept in another silo's own store** (2026-12-21). Accepted and documented rather than keeping armed reminder grains alive; see the scenario `stops_from_another_silo_miss_timers_kept_in_per_silo_stores`.
- **Starting timers must not be serialised behind saves** (2026-12-22). Starts and stops of different grains run side by side, and a start defers its save on a store that does not outlive the silo, where saving first does not protect it from the end of the silo. The store source says whether it outlives the silo, and does unless it says otherwise; that of the silo hosting the reminder grain counts. Only starts defer: losing one to a panic of the reminder grain's task, or to a later save the store refuses, is acceptable, a stopped timer coming back is not. Rejected: merely batching saves, since starts arrive one at a time; and a setting, which could contradict the store. See `Stores::outlives_silo`.

## Calls and backpressure

- **A one-way send succeeds once a link took the frame** (2026-12-21). A persistent channel can replay, and otherwise the loss is the architecture the consumer chose. Rejected: waiting for the peer's receipt.
- **A frame whose link did not answer is never sent again** (2026-12-21). Retrying over a bad link risks delivering the message twice; only a `Refused` answer to `Transmit` shows the frame did not leave.
- **A one-way message nobody confirmed is handed back or reported lost, never sent again** (2026-12-22). It holds behind a proxy as well, where only a failed connect proves that a frame never arrived; see `fate_of` in teatro-tonic.
- **No one-shot reply channel** (2026-12-22). It saves allocations but slows one-way sends to stored grains and breaks every binding. Its branch is `oneshot-followup`.
- **Calls take no place and are refused at once by a full grain; one-way messages keep places** (2026-12-22). A refused call reaches its caller, but a refused one-way message would simply be lost. The same goes for a full ingress. Its mailbox bounds only what peers send, since a silo that drops what it hands itself loses replies and reports.
- **A topic item is handed out through one task** (2026-12-22). The grain keeping the subscribers either hands the whole item to one task, which shares it out, or refuses it, so offering it again repeats nothing. Rejected: a reply telling how far it got, since the subscribers may change between attempts.
- **Items for a subscriber type the fanout does not know go through the silo's own ingress when the silo hosts it** (2026-12-22). They take the path of an item from another silo, so where the grain keeping the subscribers lives does not show. Rejected: refusing them, which lost every such item.
- **A stream forgets a type of subscriber only when told to, by `Delist`** (2026-12-22). Whoever retires a type sends it to each stream, and a type whose subscriber subscribes again is heard again. Rejected: forgetting a type after failed deliveries or some time unserved, and fewer attempts for a type nobody serves, since a retired type looks like one whose only silo drains, restarts or is out of reach, and its stored subscribers would lose items in silence; and the subscribers' grain delisting itself when its last subscriber leaves, since a late delist, or one sent before a save that failed, cuts off existing subscribers.
- **Refused calls get their own error, distinct from `NoReply`** (2026-12-22). A caller must know whether retrying is safe. Whatever is uncertain is `NoReply`; see `CallError`.
- **Call ids are a counter in the `Calls` grain** (2026-12-22). They need only be unique per caller inside a trusted domain. Rejected: random, seed-derived or snowflake ids, which complicated minting.

## Silo identity, directories and stores

- **The application draws one `Seed` before the silo starts, and a failed draw fails the start** (2026-12-21). Rejected: `uuid` (same source, too wide for 64-bit ids, poor on embedded), a panicking entropy function, and a clock fallback.
- **etcd picks lease ids, and `connect` retries while remembering its own leases** (2026-12-22). A nonce cannot tell a duplicate silo from a retry of the same one. See `EtcdConfig::connect_attempts`.
- **No NATS session grain** (2026-12-20). Making renewals reads would refuse only about a second sooner during a hang, for a routed grain in every silo; safety already holds.
- **A cleared grain leaves nothing in its store, and no tag is ever issued twice for it** (2026-12-22). With tags that never repeat, a leftover guards nothing. turso deletes the row and keeps one number for the whole table, the highest tag of any deleted row; NATS expires its marker, see `StoreConfig::marker_ttl`. That needs nats-server 2.14 on every server keeping the bucket, and a marker that is a purge: older servers, and other kinds of marker, may lose a grain saved as the marker expires. Rejected: purging tombstones on a timer, a transaction in turso (a dropped turn leaves it open), a sweeper for NATS, and deleting the NATS message as the clear itself, which is not ordered against saves in flight on a replicated stream.
- **The NATS directory records that a silo is about to be announced before the topic is told** (2026-12-22). Its leaving is then announced whatever became of the publisher, at the cost of one more write per silo that joins. Rejected: never forgetting silos once one has published, which leaks records when publishers stop for good.
- **The NATS directory marks what it ended with purges, and needs nats-server 2.14** (2026-12-22), for the reason the entry on cleared grains gives: a claim written as another kind of mark expires may be erased after NATS confirmed it.
- **A holder does not check at renewal that its claims in NATS still stand** (2026-12-22). The record of a claim whose session stands is no longer erased, unless NATS loses what it confirmed; a claim is void once its session is gone, which the renewal finds out anyway. Checking would cost a read per activation at each renewal, and the rustdoc of `NatsDirectory` already says that a grain may run twice, until its state conflicts at the next save, when NATS loses claims.
- **A NATS claim is written before its session is checked** (2026-12-22). The check has to follow the write, or the session could end in between; one more before it would cost every claim a round trip. A claim refused that way leaves a record as void as all others of the ended session: it keeps nobody from the grain, and goes with them at the next sweep.
- **Silo groups only if one silo with two executors is not enough** (2026-12-22). See [design/silo-groups.md](design/silo-groups.md).

## Trust and the router

- **Silos of a cluster trust each other; untrusted peers meet a router at the domain border** (2026-12-21). So replay, replies matched by call id alone and forged outcomes are not patched inside the cluster. See `teatro-router`.
- **Authentication and authorisation are separate plugs** (2026-12-21). Protocols that already provide them are used as they are; a SPIFFE-style verification chain is one option, not the model.
- **Sessions still being authenticated get their own bound, and the oldest yields once it had some time** (2026-12-22). Counted with the open ones, peers who never authenticate fill a shard. Rejected: only refusing newcomers when the bound is full, since silent peers then hold every place for the whole `plug_timeout` with a trickle of new sessions; and always evicting the oldest, since a rush of honest peers at a slow authenticator then evicts everyone before anyone finishes. A bound per source is left to the border binding, the only one that knows sources. See `RouterConfig::authenticating_per_shard`.
- **Replay protection belongs to the border binding, and the router refuses sessions whose binding reports none** (2026-12-22). A counter means something only once it is authenticated, which only the transport or its binding can do, as teatro defines no cryptography. See `Credentials::replay_protected`. Rejected: a window in the router core, which is forgotten with an idle session, whose old frames then open it again; and a promise that a message runs exactly once, which the engine's own resending rules out.
- **Hub calls come back only as router imports** (2026-12-22). See [design/router.md](design/router.md).
- **A session's deadline is checked on its shard's turns, not by a timer** (2026-12-22). Nothing enters without a turn. Narrowing is enforced by revocation, not by the `teatro-refreshes` header.
- **`Senders::Certified` stays the tonic default** (2026-12-22). Kept although it refuses a silo whose advertised host, such as a pod IP, is not in its certificate.

## Tests

- **One integration test binary per crate with several test files** (2026-12-22). Each file is a module of `tests/<crate>/main.rs`, `kit` for teatro-test, since every binary links its dependencies again, in most of these crates the engine and the conformance suite; teatro-test follows for uniformity only. Exceptions: teatro-silo, whose files need different features, stated per binary by `required-features`; teatro-router, where only `router` declares `required-features` (`token` and `http`), not `cluster`; teatro-macros and teatro-fixtures, with two files each and no use of the conformance suite, so little is gained.

## Dropped

- **`teatro-std`** (2026-12-21): it had no practical use.
- **`expose` as a way to control what a silo serves** (2026-12-21): it is not a security control; untrusted and heterogeneous peers are the router's job.
- **The calls grain handing remote frames to the link itself** (2026-12-21): it only helps a caller the runtime blocks on, and leaves a gap when a caller is dropped.
- **A compile-time codec guard, or a remote-path test kit, in `teatro-test`** (2026-12-20): a guard needs a codec type anyway, so `Stage::codec_check` stays the opt-in check.

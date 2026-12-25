# teatro-bench

Criterion benchmarks of what a teatro silo does, meant to be run again after a
change and compared with an earlier run. Optimisation is not the goal of this
crate: it measures.

## Running

| Command                                                        | What it does                                                                          |
| -------------------------------------------------------------- | ------------------------------------------------------------------------------------- |
| `cargo bench -p teatro-bench`                                  | Everything, with the full profile; criterion arguments go after `--`                  |
| `TEATRO_BENCH_PROFILE=quick cargo bench -p teatro-bench`       | Everything, with the quick profile: 1 s per benchmark and fewer sizes, to see it work |
| `mise run bench-save <name> [filter]`                          | Run and store the results as the criterion baseline `<name>`                          |
| `mise run bench-compare <name> [filter] [--threshold 5]`       | Run and print a table of how each benchmark differs from baseline `<name>`            |
| `mise run bench-profile <bench> <filter> [seconds]`            | Run benchmarks under the `samply` sampling profiler                                   |
| `cargo bench -p teatro-bench --bench alloc [-- <substring>]`   | Count allocations and bytes per message with `dhat` and print a table                 |
| `cargo bench -p teatro-bench --bench latency [-- <substring>]` | Print latency percentiles of request-reply under contention                           |
| `cargo bench -p teatro-bench --bench scans`                    | Print the time and processor time of a silo's look through the stored reminders       |

`filter` is a regular expression over benchmark names, as criterion takes it.
`substring` is a part of a scenario name, such as `pinned`.
`TEATRO_BENCH_PROFILE=quick` selects the quick profile for any command,
including the `mise` tasks; compare runs of the same profile only. A single
target runs with `cargo bench -p teatro-bench --bench grains`.

Profiles and sizes come from `BenchConfig` (`src/lib.rs`): `BenchConfig::default()`
is the full profile and `BenchConfig::quick()` the quick one. Every size,
count and duration the benchmarks use is a field of it.

### Allocators

Every criterion target and the latency harness run with jemalloc
([`tikv-jemallocator`](https://crates.io/crates/tikv-jemallocator)) as the
global allocator, unconditionally. All timings in this crate are therefore
timings on jemalloc, and only representative of silos that also run on
jemalloc; the system allocator or another one can give different numbers. The
exception is the `alloc` harness, which runs on `dhat`'s allocator
because that is how it counts.

### Baselines

`bench-save` stores the criterion baseline in `target/criterion` and also exports
it with [`critcmp`](https://github.com/BurntSushi/critcmp) to
`crates/teatro-bench/baselines/<name>.json`, which survives `cargo clean` and
can be committed. `bench-compare` runs the suite as baseline `bench-compare-run`
and prints `critcmp` of the stored baseline against it: the faster run of
each benchmark shows 1.00 and the other the factor by which it is slower. The
change report criterion prints while the benchmarks run compares with the
previous `bench-compare` run, not with `<name>`; read the table.

Benchmark names are stable identifiers, `group/binding/variant/parameter`,
because baselines are keyed by them. Renaming a benchmark starts a new series.

Numbers are only comparable on a quiet machine: close other builds and tests,
stay on power, run baseline and comparison back to back, and expect a few
percent of noise even then. Compare medians; criterion's change report calls
changes within its noise threshold "no change".

### Profiling

`mise run bench-profile grains 'virtual_stored/request_reply/outside' 20` runs
those benchmarks for 20 seconds each under `samply record --save-only`, with
debug symbols (`CARGO_PROFILE_BENCH_DEBUG=true`), and writes
`target/profiles/grains.json.gz`. Open it with `samply load
target/profiles/grains.json.gz`. The two runs worth profiling first:

```sh
mise run bench-profile grains 'local/tokio_multi_thread/virtual_stored/request_reply/outside'
mise run bench-profile silo 'fanout/tokio_multi_thread/1000_subscribers'
```

The task profiles the benchmark executable itself rather than `cargo`. If
`samply` refuses to attach on macOS, run `samply setup` once; no `sudo` is needed
otherwise.

## What each group measures

Every benchmark checks that the work happened: replies carry the expected
values, one-way messages are counted by the grain that received them, and a
benchmark fails when anything is missing. Time is per iteration of the
benchmark; the throughput criterion prints is per element, where the unit of
an iteration is given below. Setup (starting silos, activating grains,
priming) is outside the measured span.

The groups below run on the multi-threaded tokio binding with four worker
threads unless the name says otherwise. `delivery` and `fanout` in
`silo.rs` also run on the current-thread binding and on alternative
channels.

### `benches/silo.rs` (existing)

- `delivery/<binding>`: request-reply, one-way delivery, and 64 requests to
  64 grains at once, driven from a thread outside the runtime. Grains are
  virtual with a memory store. Each await crosses threads.
- `fanout/<binding>/<n>_subscribers`: latency of one publish reaching `n`
  subscribers, publishing sequentially and waiting for every delivery.
  Time per publish.

### `benches/channels.rs` (existing)

- `channels/<name>`: raw `Channels` cost (reserve and send, try-send, several
  producers), per message.

### `benches/grains.rs`

- `local/tokio_multi_thread/<kind>/<operation>/<driver>`: one grain, one
  request at a time. Per message.
  - `kind`: `virtual_stored` (activator, activation and a memory store: every
    write turn is saved), `pinned` (one pinned grain for every key, no
    persistence), `stateless` (a fresh activation through the spawner per
    request, read-only, no persistence).
  - `operation`: `request_reply` (a write turn), `query` (a read turn; reads
    are not saved) or `one_way` (followed by one request that proves they all
    arrived). Stateless grains only answer queries, so they have `request_reply`
    only.
  - `driver`: `outside` (a thread outside the runtime awaits each reply, so each
    message includes a thread wake-up), `inside_client` (a task on the runtime
    calls through a `Client`), `grain_to_grain` (a stateless driver grain makes
    the calls in one turn, through its `Cx`). The difference between `outside` and
    `inside_client` is the wake-up of the outside thread; between `inside_client`
    and `grain_to_grain`, the client against a grain's context.
  - To read off what persistence costs, compare `request_reply` with `query` of
    `virtual_stored`: the same grain and activator, with and without the save.
    Then compare `query` of `virtual_stored` with `pinned`: the activator and
    its routing.
- `contention/tokio_multi_thread/<kind>/...`
  - `many_senders_one_grain/<n>_senders`: `n` tasks each send requests to one grain.
    Time per request, total across senders.
  - `one_sender_many_grains/<n>_grains`: one task keeps 64 requests in flight
    spread over `n` grains (pinned grains are hosted one per key). Time per
    request.
  - `pipeline_one_grain/<n>_in_flight`: `n` requests are sent to one grain before
    any reply is awaited. Time per round of `n`.
- `turns/tokio_multi_thread/<kind>/<cheap|wait>/<read|write>`: 16 turns asked of
  one grain at once. `cheap` turns do nothing; `wait` turns sleep one
  millisecond (tokio's timer resolution) inside the turn, so that reads, which
  a grain overlaps, finish together while writes queue one after the other.
  Time per round of 16.
- `activation/tokio_multi_thread/...`: time per batch of 256 grains, one request each.
  - `warm`: the grains are active.
  - `cold_new`: keys never used: activate and find nothing in the store.
  - `cold_reload`: grains that retired after being idle and are activated
    again with their saved state. The benchmark sleeps 400 ms between batches,
    outside the measured span, for them to retire; it fails if a grain did
    not reload.
- `spawner/tokio_multi_thread/<via_grain|direct>/256_tasks`: 256 trivial tasks
  started and awaited. `via_grain` posts `Spawn` messages to the silo's spawner
  grain, the path every activation takes; `direct` calls the binding's
  `spawn`. The gap is the spawner grain.

- `scheduling/<binding>/<workload>/<workers>`: what it costs that a grain's
  activation runs on another core than its caller. On the multi-threaded
  binding an activation is a tokio task that work-stealing may place and move
  anywhere; here every workload is driven from a task inside the runtime, so
  no outside thread is woken, and the only thing that changes between the
  variants is the runtime: `tokio_multi_thread` with `1_worker`, `2_workers`
  and the configured `workers` (`BenchConfig::scheduling_workers` lists the
  others), and `tokio_current_thread` with `1_thread`, where nothing can
  migrate. Both bindings use the same `Tokio` binding and grains; only the
  runtime flavour differs, not `TokioLocal`, whose grains are not `Send`.
  Virtual stored grains. Per message.
  - `request_reply_one_grain`: one task, one request at a time, one grain.
  - `request_reply_many_grains`: one task keeps `in_flight` requests in
    flight, one to each of `in_flight` grains.
  - `grain_to_grain_chain`: a stateless driver grain calls the counter from
    its turn, so the request crosses two grains.
    With one worker the caller and the grain share the thread, so the gap to
    two workers is the price of running on another core, and the gap between
    the multi-threaded runtime with one worker and the current-thread runtime
    is the price of the work-stealing scheduler alone.

### `benches/topics.rs`

- `fanout_throughput/tokio_multi_thread/<n>_subscribers/100_items`: 100
  items published without waiting for each, until every subscriber has heard
  them all. Per round of 100 publishes, `n x 100` deliveries.

### `benches/timers.rs`

- `timers/tokio_multi_thread/set/<n>_timers`: `n` reminders of one grain
  started one hour ahead (then stopped, outside the measured span).
- `timers/tokio_multi_thread/set_on_as_many_targets/<n>_timers`: the same, each
  reminder for a grain of its own.
- `timers/tokio_multi_thread/set_and_fire/<n>_timers`: `n` one-shot reminders due
  20 ms later, and the wait until all fired. The 20 ms is a floor of the result.

### `benches/cluster.rs`

- `cluster_channels/tokio_multi_thread/<local|remote>/...`: two silos on one
  runtime, joined by in-memory links of the conformance kit, frames encoded
  with postcard, a shared directory. `remote` asks the silo that does not host
  the grain; `local` asks the one that does, so the difference is the link:
  encoding, ingress, the link grain and the correlation of the reply. Operations: a
  small write request (`request_reply/small`), a one-way message
  (`one_way/small`) and a query echoing a payload (`request_reply/echo_<n>_bytes`,
  throughput in bytes per second).
- `cluster_grpc/tokio_current_thread/<local|remote>/...`: the same over
  [`teatro-tonic`](../teatro-tonic) on loopback with real HTTP/2, both silos on
  one thread, a directory that always names the host (no etcd needed).
  Both silos and the server run on the one thread, so `remote` also includes
  the server side of the call. Stateless grains, no persistence. The calls
  are made from the future the runtime blocks on, so each time the caller
  waits for another task, the runtime first runs its other tasks and polls
  its I/O driver; `request_reply_in_task/small` makes the same calls from a
  task spawned on the silos' thread, which resumes in the same pass, and the
  difference is what those waits cost.
- `cluster_grpc/tokio_multi_thread/<local|remote>/...`: the same variants for
  `Send` grains, both silos and their servers on one multi-threaded runtime of
  `workers` threads. `request_reply/small` is asked from a thread outside the
  runtime and `request_reply_in_task/small` from a task on it, so the
  difference is what waking the outside thread costs.

### `benches/directories.rs`

- `directory/tokio_multi_thread/<etcd|nats>/...`: what a silo asks of its
  cluster directory, asked of the directory grain of
  [`teatro-etcd`](../teatro-etcd) and of
  [`teatro-nats`](../teatro-nats) with no silo around it, one request at a
  time, each backend against a server of its own on loopback. Per request, or
  per pair for `claim_release`.
  - `locate`: a silo asks where a grain is that another silo holds, and must
    be told that silo.
  - `claim_release`: a silo claims a grain and releases it, a grain that no
    silo claimed before each time, as a claim of a released grain takes
    another path in NATS. Another silo then claims the last of them.
  - `renew/<n>_claims`: a silo renews its term while it holds `n` grains, each
    count of `directory_claims` in turn. The NATS directory skips a renewal
    that follows another within its `coalesce`, which the renewals of a running
    silo, `renew_every` apart, do not, so it is set to zero here and the stream
    must have grown with each renewal.

  The servers are started by the fixtures of `teatro-fixtures`, which put a
  forwarder between a directory and its server, so every request also pays for
  that hop. It runs on `fixture_workers` threads of a runtime apart from the one
  that the directories and their clients run on. The etcd fixture runs with
  `--unsafe-no-fsync`, and `nats-server` by default syncs to disk only at
  intervals, so no figure includes waiting for a disk. A backend whose server program is not
  found (`etcd` or `nats-server` on `PATH`, or `TEATRO_ETCD` or
  `TEATRO_NATS_SERVER`) is left out of the run: the fixture prints a `skipped`
  line and the run succeeds, as the `scans` harness does without NATS. A baseline
  stored that way has no figures for it.

### `benches/replay.rs`

- `persistent_channel/tokio_multi_thread/<direct|channel>/<target>/<n>_senders`:
  `n` tasks each send one-way messages and await that one was taken before
  they send the next. `direct` puts them in the grain's mailbox. `channel`
  sends them through a persistent channel over teatro-turso's `MessageLog`, so
  a message counts as taken once it is stored. Per message, total across
  senders, from the first message until the grains have run the last.
  - `target`: `one_grain` is sent to by all senders, `a_grain_each` gives every
    sender a grain of its own. The messages that several senders store at the
    same time share a commit either way, but the channel hands them out and
    forgets them grain by grain.
  - Durability: the log is a file in cargo's target directory, with turso's
    defaults, so each commit ends with an `fsync` of the write-ahead log. On
    macOS that leaves the data in the drive's cache, which a loss of power may
    lose; on Linux it depends on the file system and the drive. Compare
    numbers of the same machine and disk only.
  - The grains are saved to memory in both, so that the log's file is the only
    one written. The channel has no limit on what waits for a grain
    (`ReplayConfig::line` and `room`), as it refuses a message beyond it;
    its other settings are the defaults.

### `benches/codec.rs`

- `codec/postcard/...`: postcard through `Encode`/`Decode`: a small message,
  a key, and payloads of the configured sizes; `encode_growing` as the silo
  uses it from its configured first buffer; building, encoding and decoding
  `Frame`s with their `Header`; the `no_reply` and `moved` frame builders; and
  computing message and interface fingerprints. `frame/build_call_*` includes
  creating the payload and encoding the message into it.

## Harnesses that are not criterion benchmarks

Criterion measures time only and reports means and medians. Three targets with
`harness = false` print what it cannot. They are excluded from a plain
`cargo bench -p teatro-bench` (their manifest entries say `bench = false`), so
that command, `bench-save` and `bench-compare` do not run them; run them by name.
All read `BenchConfig`, so `TEATRO_BENCH_PROFILE=quick` shortens them. The
first two take one optional argument, a substring of a scenario name, to print
only those rows.

### `cargo bench -p teatro-bench --bench alloc`: allocations per message

`benches/alloc.rs` installs [`dhat`](https://crates.io/crates/dhat) as its
global allocator in testing mode (no profile file) and reads its heap
statistics before and after `allocation_messages` messages of each scenario,
after `allocation_warmup` uncounted ones. A scenario is a sequential loop in a
task inside the runtime, so each message is counted alone. dhat counts every
thread of the process, which includes the runtime's workers, and a `realloc`
counts as one more allocation. It replaces jemalloc, so its counts are those
of dhat wrapping the system allocator, not of jemalloc.

| Column           | Meaning                                                                               |
| ---------------- | ------------------------------------------------------------------------------------- |
| `messages`       | Messages counted. A request and its reply are one message                             |
| `allocs/msg`     | Heap allocations per message                                                          |
| `bytes/msg`      | Bytes allocated per message, freed or not                                             |
| `retained bytes` | Live bytes after the scenario minus before: state that grew, not a per-message figure |

Scenarios: `local/{virtual_stored,pinned}/{request_reply,one_way}`,
`local/pinned/{call,call_into}` and `local/stateless/request_reply` (a
stateless grain is read-only, so it has no one-way message);
`cluster_channels/remote/request_reply` over the in-memory links of two silos;
`topic/<n>_subscribers/per_publish` and `per_delivery` (the same publishes
counted per publish and per delivery to a subscriber).
One-way scenarios count their closing request too, and every scenario fails
when a reply or a delivery is missing. The line under the table is the peak of
live bytes of the whole process so far, not of one scenario.

### `cargo bench -p teatro-bench --bench latency`: tail latency

`benches/latency.rs` records the time from sending a request to receiving its
reply, for `latency_requests` requests of each scenario after
`latency_warmup` unrecorded ones, in an
[`hdrhistogram`](https://crates.io/crates/hdrhistogram) of
`latency_precision` significant digits. Every sender task keeps a histogram of
its own and returns it when it finishes; they are merged at the end, so
nothing is shared while measuring. Scenarios, on the multi-threaded binding
with `workers` threads and driven from tasks inside the runtime:

- `<kind>/many_senders_one_grain/<n>_senders`: `n` tasks, one request at a
  time each, to one grain.
- `<kind>/one_sender_many_grains/<n>_grains`: one task keeps `in_flight`
  requests in flight over `n` grains; the latency of a request is measured
  from its own send.

`kind` is `virtual_stored` or `pinned`. The table gives p50, p90, p99, p99.9 and
max in microseconds, the number of requests and the requests per second of the
scenario. Senders wait for each reply before sending again, so a stall delays
the requests that would have followed it and is recorded once: the high
percentiles of a closed loop understate what an open-loop load would see. The
run uses jemalloc.

### `cargo bench -p teatro-bench --bench scans`: looks for the reminders of crashed silos

`benches/scans.rs` fills the store of the reminder grains with `scanned`
tables of one reminder each, none of them due, and reads them all `scan_looks`
times for each page size of `scan_pages`, as a silo's `Lookout` does. The
table gives the pages, the elapsed time, and the processor time of the
silo's thread and of all threads of the process, for the look with the median
processor time. The processor time is what to compare on a busy machine. The
tables are in SQLite, and in NATS where its server can be started; what that
server spends is not counted.

## Not measured, and why

- Delivery across silos with real etcd or NATS directories: the `directory`
  group measures what a silo asks of them, not messages delivered through them.
- New groups on alternative channel adapters: those are covered by `delivery`
  and `fanout` in `silo.rs` only.
- Stateless one-way messages: stateless grains are read-only.
- The cost of tracing, and of turso and other stores outside the `scans` harness and
  the log of `replay.rs`.

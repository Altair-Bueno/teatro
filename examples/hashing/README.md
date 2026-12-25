# Hashing

Work without state does not need a virtual grain. The same deliberately slow
hash (500000 rounds of SHA-256) is hosted three ways, and each is asked for 64
hashes at once:

| hasher            | what the silo runs                              | hosted with      |
| ----------------- | ----------------------------------------------- | ---------------- |
| one virtual grain | a single activation, which takes them in turn   | `host_stored`    |
| stateless grains  | a new activation for every request              | `host_stateless` |
| pool              | at most N members, here one per core of the CPU | `pool`           |

Meanwhile the program keeps asking a small grain that has nothing to do with
hashing, to see whether the silo still answers.

The hash stands for any CPU-bound work. It is **not** a way to store
passwords: use a scheme made for that, such as Argon2.

## Run it

```sh
cargo run --release -p hashing
```

Nothing else has to be installed or running. Keep `--release`: without it one
hash takes half a second here, and the program ends with `Error: NoReply` (see
"Things to try"). One run, on a machine with 10 cores that was also busy with
other builds:

```text
 INFO one hash took_ms=18 rounds=500000
 INFO silo started cores=10 members=10
 INFO asking each of the three at once hashes=64
 INFO measured hasher="one virtual grain" batch_ms=1191 most_at_once=1 slowest_pulse_ms=2.4
 INFO measured hasher="stateless grains" batch_ms=143 most_at_once=61 slowest_pulse_ms=70.7
 INFO measured hasher="pool" batch_ms=173 most_at_once=10 slowest_pulse_ms=54.6
 INFO silo drained
```

The figures depend on the CPU, its cores and what else it is doing.
`slowest_pulse_ms` varies most: in nine runs it went from under 1 ms to 13 ms
for the virtual grain, and from a few ms to 80 ms for the other two.

## Read it

- **`batch_ms`** is the time until all 64 hashes were back. One grain runs one
  writing turn at a time, so it takes 64 hashes' worth of time on any number
  of cores. The other two use every core.
- **`most_at_once`** is how many hashes had a thread at the same moment. The
  stateless grains start one for every request, far more than there are cores,
  which share the cores and finish no sooner. The pool never goes beyond its
  size, and the other requests wait in its mailbox.
- **`slowest_pulse_ms`** is the longest the small grain took to answer. It does
  answer all along, because the hashing is not done on tokio's worker threads:
  a turn hands it to `tokio::task::spawn_blocking` and awaits it. It is slower
  while more threads compete for the cores.

So, for work that keeps no state:

- take **stateless grains** when requests are few or short, and running them
  all at once does no harm;
- take a **pool** when you must bound how much runs at once, for the sake of
  the CPU, the memory or whatever each piece of work holds;
- keep a **virtual grain** for state that belongs to a key. In front of heavy
  work without state it is only a queue of one.

The code is in two files:

1. [`src/lib.rs`](src/lib.rs): the hash, the three hashers and the small grain.
   All three hashers take the same message, `Digest`. A stateless grain takes
   only queries, as it keeps nothing a turn could change.
2. [`src/main.rs`](src/main.rs): the silo that hosts them, the batch and the
   measurements.

[`tests/hashing.rs`](tests/hashing.rs) runs each hasher's turn without a silo.

## Things to try

Each was run on the machine above, with `--release`.

- **A pool of one**: in `src/main.rs`, set `members` to `NonZeroUsize::MIN`. The
  pool is then as slow as the virtual grain, about 1.1 s.
- **A larger pool**: set it to `cores.saturating_mul(cores)`, or any number
  above 64. More hashes run at once and the batch is no faster.
- **A larger batch**: set `BATCH` to 1000. The stateless grains have 512
  hashes at once: teatro sets no bound on them, and tokio stops at 512 threads
  for blocking work. The slowest pulse beside them was 200 to 500 ms. The pool
  stays at 10.
- **Too long a queue**: set `BATCH` to 2000. The virtual grain's last callers
  wait longer than the silo's response timeout, 30 s by default, and get no
  reply: the program ends with `Error: NoReply`.
- **A query on the virtual grain**: mark `digest` of `VirtualHasherApi` with
  `#[query]`, and implement `Query` instead of `Handle` for `VirtualHasher`
  (`async fn query(&self, ..)`). Queries of one grain run alongside each
  other, so it now has 64 at once and is as fast as the others.
- **Hash on the worker threads**: replace the body of `hash_aside` with

  ```rust
  let started = Instant::now();
  let digest = slow_hash(&data);
  let finished = Instant::now();
  Ok(Hashed { digest, started, finished })
  ```

  The pool now runs **one** hash at a time and takes as long as the virtual
  grain: its members take turns within one task, so only work that awaits runs
  side by side. The stateless grains run at most 10 at once, one per worker.
  With `ROUNDS` also at 5000000 (about 200 ms a hash), the slowest pulse beside
  them was 200 to 320 ms, at least a whole hash, against 70 to 145 ms with
  `spawn_blocking`.

## Limits

- One silo. A pool's size is per silo and per key, not for a whole cluster.
- The pool's mailbox has no bound here, so what waits for a member only grows
  if requests keep arriving faster than they are served. `PoolConfig::mailbox`
  sets one.
- No sample of Microsoft Orleans under
  <https://github.com/dotnet/orleans/tree/main/samples> shows this comparison,
  so this example follows none. The nearest idea in Orleans is the stateless
  worker grain.

# Hashing

Work without state does not need a virtual grain. The same deliberately slow
hash (500000 rounds of SHA-256) is hosted three ways, and each is asked for 64
hashes at once. All three hand the hashing to the silo's pool for blocking
work, which here runs as many at once as the CPU has cores:

| hasher            | what the silo runs                            | field of `silo!` |
| ----------------- | --------------------------------------------- | ---------------- |
| one virtual grain | a single activation, which takes them in turn | `stored`         |
| stateless grains  | a new activation for every request            | `stateless`      |
| pool              | at most N members, here half as many as cores | `pool`           |

Meanwhile the program keeps asking a small grain that has nothing to do with
hashing, to see whether the silo still answers.

The hash stands for any CPU-bound work. It is **not** a way to store
passwords: use a scheme made for that, such as Argon2.

## Run it

```sh
cargo run --release -p hashing
```

Nothing else has to be installed or running. Keep `--release`: without it one
hash takes so long that the virtual grain's callers outwait the silo's
response timeout, and the program drains its silo and ends with
`Error: NoReply` (see "Things to try"). One run, on a machine with 10 cores that was also busy with other work,
with the times rounded:

```text
 INFO one hash took_ms=20 rounds=500000
 INFO silo started cores=10 blocking=10 members=5
 INFO asking each of the three at once hashes=64
 INFO measured hasher="one virtual grain" batch_ms=2000 most_at_once=1 slowest_pulse_ms=15.0
 INFO measured hasher="stateless grains" batch_ms=200 most_at_once=10 slowest_pulse_ms=70.0
 INFO measured hasher="pool" batch_ms=300 most_at_once=5 slowest_pulse_ms=80.0
 INFO silo drained
```

The times depend on the CPU and on what else it is doing, `slowest_pulse_ms`
most of all. `most_at_once` follows from the two limits.

## Read it

- **`batch_ms`** is the time until all 64 hashes were back. One grain runs one
  writing turn at a time, so it takes 64 hashes' worth of time on any number
  of cores. The stateless grains use every core, the pool half of them.
- **`most_at_once`** is how many hashes had a thread at the same moment. A
  stateless grain is started for every request, but the silo runs no more
  blocking work at once than its pool for it has members, so the rest wait in
  that pool's mailbox. The pooled hasher never goes beyond its own size, and
  the other requests wait in its mailbox.
- **`slowest_pulse_ms`** is the longest the small grain took to answer. It does
  answer all along, because no turn does the hashing: a turn hands it to
  `cx.blocking` and awaits it. On tokio the silo's pool runs it on tokio's
  threads for blocking work, not on the worker threads.

So, for work that keeps no state:

- take **stateless grains** when the silo's limit on blocking work is bound
  enough;
- take a **pool** when one kind of work must be held below that limit, to leave
  room for other work, or for the sake of the memory or whatever each piece of
  it holds;
- keep a **virtual grain** for state that belongs to a key. In front of heavy
  work without state it is only a queue of one.

The code is in two files:

1. [`src/lib.rs`](src/lib.rs): the hash, the three hashers and the small grain.
   All three hashers take the same message, `Digest`. A stateless grain takes
   only queries, as it keeps nothing a turn could change.
2. [`src/main.rs`](src/main.rs): the silo that hosts them and the pool for
   blocking work, the batch and the measurements.

[`tests/hashing.rs`](tests/hashing.rs) runs each hasher's turn without a silo.

## Things to try

Run each with `--release`.

- **A pool of one**: in `src/main.rs`, set `members` to `NonZeroUsize::MIN`. The
  pool is then as slow as the virtual grain.
- **A larger pool**: set it to `cores.saturating_mul(cores)`, or any number
  above 64. No more hashes run at once than there are cores: the silo's own
  limit now applies.
- **A higher limit of the silo**: give `Blocking::new` 64 members instead of
  `cores`. The stateless grains now have far more hashes at once than there are
  cores, which share the cores and finish no sooner.
- **Too long a queue**: set `BATCH` to 2000. Where one hash takes more than
  15 ms, the virtual grain's last callers wait longer than the silo's response
  timeout, 30 s by default, and get no reply: the program drains its silo and
  ends with `Error: NoReply`.
- **A query on the virtual grain**: mark `digest` of `VirtualHasherApi` with
  `#[query]`, and implement `Query` instead of `Handle` for
  `VirtualHasher` (`async fn query(&self, ..)`). Queries of one grain run alongside each
  other, so it is now as fast as the stateless grains.
- **Hash on the worker threads**: replace the body of `hash_aside` with

  ```rust
  let started = Instant::now();
  let digest = slow_hash(&data);
  let finished = Instant::now();
  Ok(Hashed { digest, started, finished })
  ```

  The pool now runs **one** hash at a time and takes as long as the virtual
  grain: its members take turns within one task, so only work that awaits runs
  side by side. The stateless grains run at most one per worker thread, and the
  small grain has to wait for a free worker, which shows best with `ROUNDS` at 5000000.

## Limits

- One silo. A pool's size is per silo and per key, not for a whole cluster, and
  so is the limit on blocking work.
- The pool's mailbox has no bound here, so what waits for a member only grows
  if requests keep arriving faster than they are served. `PoolConfig::mailbox`
  sets one.
- No sample of Microsoft Orleans under
  <https://github.com/dotnet/orleans/tree/main/samples> shows this comparison,
  so this example follows none. The nearest idea in Orleans is the stateless
  worker grain.

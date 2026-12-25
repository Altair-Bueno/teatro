# Hello from embassy

One idea: the same grain, written once, runs on a microcontroller's executor.

This program hosts the `Hello` grain of [`hello-world`](../hello-world),
without changing a line of it, on a silo of
[teatro-embassy](../../crates/teatro-embassy): embassy's executor, embassy's
channels and embassy's clock instead of tokio's.

No sample of Microsoft Orleans shows this.

## Run it

From the root of the repository:

```sh
cargo run --manifest-path examples/embassy/Cargo.toml
```

No board and no emulator are needed. After cargo's own lines it prints:

```text
Hello, Alice! This is greeting #1.
Hello, Bob! This is greeting #1.
Greeting Alice 100 times at once...
Greetings received by Alice: 101
Greetings received by Bob: 1
Silo drained.
```

## What this shows, and what it does not

It runs on your computer, on embassy-executor's `std` platform and
embassy-time's `std` driver. That shows the grain on a silo of embassy: one
thread, statically allocated tasks and channels that hold 8 messages.

It does not show a board: nothing here says how much memory or flash the silo
takes there, or how it times. The library, which builds the silo, is `no_std`
and compiles for a Cortex-M4F:

```sh
cd examples/embassy
cargo build --lib --target thumbv7em-none-eabi
```

It was compiled for that target and not run on one. A library build does not
link either: a board's program also needs an allocator, a critical section, a
time driver, a panic handler and its own version of `src/main.rs`.

## Read it

1. [`hello-world/src/lib.rs`](../hello-world/src/lib.rs), the grain. Its
   `LocalHandle` and `LocalQuery` handlers are the ones embassy uses.
2. [`src/lib.rs`](src/lib.rs), the silo and its client, as on a board.
3. [`src/main.rs`](src/main.rs), what belongs to the computer: it starts the
   executor, prints, and stops once the demonstration is over, which an embassy
   program on a board never does.

What differs from tokio:

- Embassy cannot spawn a task for each activation. The binding queues them to
  its `Tasks`, and one embassy task runs them all with `drive`.
- For the same reason the many greetings are futures of one task, not tasks of
  their own.
- The silo stays on one thread, so hosts come from `teatro_silo::local` and the
  client calls `request_local`.

It is a workspace of its own, with its own `Cargo.lock` and `target`, because
embassy-time's `std` driver must not reach the tests of the main workspace. The
task `lint` checks it with Clippy, so `mise run verify` does too, but `verify`
neither builds it for the board, documents nor audits it, and `mise run fmt`
does not format its Rust.

## Try

Change `AT_ONCE` in `src/lib.rs`:

- 1000: all are counted.
- 10000: the program fails with `Error: "no reply"` after about 30 seconds (in a
  debug build). A channel holds 8 messages, and teatro-embassy wakes every sender that
  waits for room whenever there is some, so the time grows much faster than the
  number of senders, until calls outlast their timeout.

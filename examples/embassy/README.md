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
 INFO greeted name="Alice" greeting="Hello, Alice! This is greeting #1."
 INFO greeted name="Bob" greeting="Hello, Bob! This is greeting #1."
 INFO greeting at once name="Alice" times=100
 INFO greetings received name="Alice" count=101
 INFO greetings received name="Bob" count=1
 INFO silo drained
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
time driver, a panic handler and its own version of `src/main.rs`, with a
`tracing` subscriber to see what the library logs.

## Read it

1. [`hello-world/src/lib.rs`](../hello-world/src/lib.rs), the grain. Its
   handlers, `LocalHandle` and `LocalQuery`, are the same on embassy as on every
   executor.
2. [`src/lib.rs`](src/lib.rs), the silo and its client, as on a board.
3. [`src/main.rs`](src/main.rs), what belongs to the computer: it starts the
   executor, prints what is logged, and stops once the demonstration is over, which an embassy
   program on a board never does.

What differs from tokio:

- Embassy cannot spawn a task for each activation. The binding queues them to
  its `Tasks`, and one embassy task runs them all with `drive`.
- For the same reason the many greetings are futures of one task, not tasks of
  their own.
- The silo stays on one thread, so hosts come from `teatro_silo::local`. The
  client calls grains as in `hello-world`.

It is a workspace of its own, with its own `Cargo.lock` and `target`, because
embassy-time's `std` driver must not reach the tests of the main workspace. The
task `lint` checks it with Clippy, so `mise run verify` does too, but `verify`
neither builds it for the board, documents nor audits it, and `mise run fmt`
does not format its Rust.

## Try

Change `AT_ONCE` in `src/lib.rs` to 10000: all are counted. A channel holds 8
messages, and the calls that find no room in one wait in line.

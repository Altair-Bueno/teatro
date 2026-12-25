# Hello, world

The smallest complete teatro application: a grain called `Hello`, keyed by a
name, that answers a greeting and counts how many it has received.

It shows that:

- nobody creates the grain: sending to a name is enough;
- each name counts for itself;
- many greetings sent to one name at once are all counted, with no lock in the
  code, because a grain runs one writing turn at a time.

## Run it

```sh
cargo run -p hello-world
```

Nothing else has to be installed or running. After cargo's own lines it prints:

```text
 INFO greeted name="Alice" greeting="Hello, Alice! This is greeting #1."
 INFO greeted name="Bob" greeting="Hello, Bob! This is greeting #1."
 INFO greeting at once name="Alice" times=1000
 INFO greetings received name="Alice" count=1001
 INFO greetings received name="Bob" count=1
 INFO silo drained
```

The counts are kept in memory, so every run starts from zero.

## Read it

1. [`src/lib.rs`](src/lib.rs), the grain: the interface callers see, the state,
   and one handler for each message. It is `no_std` and does not say where it
   runs.
2. [`src/main.rs`](src/main.rs), the program: it builds a silo on tokio, greets
   the grains through a client and drains the silo, which lets every grain
   finish and save before the program ends.
3. [`tests/hello.rs`](tests/hello.rs), the grain's logic tested without a silo.

## Try

- Raise `AT_ONCE` in `src/main.rs` to 100000: Alice's count is then 100001.
- Add `"Carol"` to the names whose counts are printed: a grain nobody greeted
  answers 0.
- Add `self.greetings += 1;` to the `greetings` query: it does not compile,
  because a query only reads.

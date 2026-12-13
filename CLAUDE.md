# teatro

## Concurrency: grains only

Grains are the primary and only building block for concurrency in this
repository.

- **Exclusive state lives in a grain.** If something needs to be mutated by
  more than one party, it becomes a grain (or part of one) and the others
  send it messages. A grain's `&mut self` turn is the only exclusive access
  there is.
- **Channels are the only synchronisation primitive.** Grains and the engine
  communicate through messages over channels provided by the binding.
- **Everything else is prohibited**, in library code and in tests alike:
  `Cell`, `RefCell`, `UnsafeCell`, `OnceCell`/`LazyCell`, `Mutex`, `RwLock`,
  `Condvar`, `Barrier`, `Once`/`OnceLock`/`LazyLock`, atomics, semaphores,
  `Notify`/`Signal`, `thread_local!`, and their counterparts in third-party
  crates (`parking_lot`, `lock_api`, `spin`, `async-lock`, `tokio::sync`,
  `embassy-sync` mutexes, `critical-section`, `once_cell`, …).
- Dependencies may use such primitives internally; this repository's code
  may not.

The rule is enforced by clippy: `clippy.toml` lists the banned types, macros
and functions, and the workspace lints deny `disallowed_types`,
`disallowed_macros` and `disallowed_methods`. Never silence these lints with
`#[allow]` or `#[expect]`; redesign with a grain or a channel instead. When a
new crate brings its own lock or cell types, add them to `clippy.toml`.

Test fixtures follow the same rule: a fake that the test needs to observe or
steer talks to the test over channels, and a stub that keeps state is a grain.

## Configuration: no hardcoded defaults

Every tunable value is configurable: capacities, timeouts, retry or attempt
counts, buffer sizes, table names, limits.

- **Run time, through a `bon` builder.** Settings live in a config struct
  deriving `bon::Builder`, read by the code through a settings trait
  (`SiloSettings`, `HostSettings`, `TursoSettings`, …), never as a bare
  `const` or literal in the logic.
- **Compile time, through const generics.** Each default comes from a const
  parameter of the struct (`SiloConfigWith<const RESPONSE_TIMEOUT_MS: u64 =
  30_000, …>`), applied with `#[builder(default = …)]`, plus an alias with
  the default defaults (`SiloConfig = SiloConfigWith`) so `::default()` and
  `::builder()` infer. Use `0` for "unbounded"/"never" where a const cannot
  express `None`.
- **Values const generics cannot hold** (strings, durations as `Option`)
  still get a builder default, documented on the field.
- Functions taking settings accept `impl …Settings`, so any compile-time
  variant of the config struct works.
- When adding a new tunable, add it to the relevant config struct, its
  settings trait and its const parameters in the same change; when removing
  the behaviour it tuned, remove the setting too.

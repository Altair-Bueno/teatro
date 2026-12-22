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

## Three kinds of grain, and no more

Every grain is one of the three kinds the engine maintains:

- **virtual grains**, activated on demand and loaded from and saved to a
  store (`host_virtual`, `host_stored`);
- **stateless grains**, one activation per request (`host_stateless`);
- **pinned grains**, started with their silo and living as long as it does
  (`pin`, `pin_all`, `pool`).

Do not add a fourth kind, nor a variant of one with its own lifecycle,
hosting function or engine path. That includes a virtual grain that is never
loaded or saved, a grain the engine treats specially by type, and lifecycle
hooks or messages that exist for one grain type only.

- **System features are ordinary grains of these kinds.** Timers, reminders,
  the clock, stores, the directory, links: each is a virtual, stateless or
  pinned grain that receives ordinary messages. What it needs from the
  engine must be something every grain of its kind gets.
- **Durability comes from the store the silo picks**, not from the kind of
  grain. A virtual grain on a memory store loses its state when it leaves
  its silo; one on a shared store keeps it. Do not build a second mechanism
  to move one grain type's state.
- When a feature seems to need a new kind, stop and ask before writing it.

## Configuration: no hardcoded defaults

Every tunable value is configurable: capacities, timeouts, retry or attempt
counts, buffer sizes, table names, limits.

- **Settings go through a `bon` builder.** They live in a config struct
  deriving `bon::Builder` with public fields (`SiloConfig`, `HostConfig`,
  `TursoConfig`, …), never as a bare `const` or literal in the logic.
- **Defaults are literals on the builder**, as in `#[builder(default =
  Duration::from_secs(30))]`. Do not parameterise config structs with const
  generics to change their defaults.
- **Counts that may be unbounded are a `Capacity`**: never `0` for "no
  limit", nor an `Option` of a number. Durations that may be absent are an
  `Option<Duration>`.
- Functions taking settings accept the config struct itself; do not put a
  trait in front of it.
- When adding a new tunable, add it to the relevant config struct in the same
  change; when removing the behaviour it tuned, remove the setting too.

## Documents

- [HACKING.md](HACKING.md): checks, tests, branches. Read it before changing code.
- [REVIEW.md](REVIEW.md): what a review looks for.
- [docs/decisions.md](docs/decisions.md): what was decided or rejected, and why. Read it before proposing a design.
- [docs/backlog.md](docs/backlog.md): open work.
- [docs/design/](docs/design/): constraints and plans of what is not built yet.

A document holds only what the code, its rustdoc, its tests and `git log` do
not say, and points to them by file or symbol for the rest, never by line.

- **Edit one only when its facts change**, in the commit that changes them:
  the owner decided something, open work appeared or was finished, a plan's
  step was built (its text then goes; what matters moves to rustdoc).
- **Never write progress, status, test results or session logs into a
  document**, nor add one for them. Results go in the commit message; the
  state of running work is in `git worktree list` and its branches.

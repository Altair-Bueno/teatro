# Hacking on teatro

The rules the code must follow are in [CLAUDE.md](CLAUDE.md). This file says how to work on it.

## Tools and checks

[mise.toml](mise.toml) pins the tools and defines every check: `mise install`, then `mise tasks`. It also generates the git hooks from the `pre-commit` and `pre-push` tasks, replacing whatever is in `.git/hooks`.

A change is ready when `lint`, `check-fmt`, `typos`, `check-docs`, `check-embedded`, `deny`, `test` with `CI=true` (a missing snapshot then fails instead of being written) and `test-failover` pass. The hooks run only some of these. `check-fmt` and `typos` read the whole working tree, untracked files included.

`pitchfork` runs the etcd, NATS and trace viewer daemons that `mise.toml` declares. Benchmarks: [teatro-bench](crates/teatro-bench/README.md).

## Tests

- Behaviour every binding must share is a scenario in [conformance.rs](crates/teatro-silo/src/conformance.rs) or its submodules, run by each `Harness`. Prefer one to a test in a single binding's crate.
- A known fault gets a scenario too, even when it is not fixed yet: it goes in the `@open` list with its reason. `cargo nextest run --run-ignored only` runs those. The change that fixes the fault moves the scenario to the normal list.
- A test that fails only under load is still a fault to explain. Run it alone and repeatedly before calling it flaky.
- Run some crates with `--workspace -E 'package(a) | package(b)'`, not `-p a -p b`: the crates' dev features are only unified across the workspace.
- Benchmarks, and tests against real NATS or etcd servers, are only trustworthy with nothing else building.

## Branches and commits

Write the test first. A bug fix needs no approval unless it changes core behaviour or needs something CLAUDE.md prohibits.

Conventional Commits, with `!` and a `BREAKING CHANGE` footer when an API or a behaviour breaks. The history is the changelog: put there what changed, why, and what was measured. `sweep` collects finished work; `master` is fast-forwarded to it once every check passes and the owner agrees.

Each piece of parallel work has its own git worktree and branch. Worktrees share the stash list, the hooks and the machine:

- never use a bare `git stash`, nor a rebase with autostash;
- stop only processes you started, by their id, never by name;
- run `cargo clean` in a worktree once its work is done, and keep its branch.

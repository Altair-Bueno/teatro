# Hacking on teatro

The rules the code must follow, and how to work on it.

## Rules

### Grains are the only concurrency

- **Exclusive state lives in a grain.** What more than one party mutates becomes a grain, or part of one, and the others send it messages. Its `&mut self` turn is the only exclusive access there is.
- **Channels are the only synchronisation**, and the binding provides them.
- **Cells, locks, atomics, semaphores, once-types and `thread_local!` are banned**, in tests too. Dependencies may use them internally. [clippy.toml](clippy.toml) lists them; when a new dependency brings its own, add them there. Never silence these lints with `#[allow]` or `#[expect]`: redesign with a grain or a channel.
- **Test fixtures follow the same rule.** A fake the test observes or steers talks to it over channels, and a stub that keeps state is a grain.

### Three kinds of grain, and no more

- **Virtual**: activated on demand, loaded from and saved to a store (`host_virtual`, `host_stored`).
- **Stateless**: one activation per request (`host_stateless`).
- **Pinned**: started with their silo and living as long as it does (`pin`, `pin_all`, `pool`).

Do not add a fourth kind, nor a variant with its own lifecycle, hosting function or engine path: no virtual grain that is never loaded or saved, no grain the engine treats specially by type, no lifecycle hook or message for one grain type only.

- **System features are ordinary grains**: reminders, the clock, stores, the directory, links. What one needs from the engine, every grain of its kind must get.
- **Durability comes from the store the silo picks**, not from the kind of grain. Do not build a second mechanism to move one grain type's state.

### No hardcoded settings

Capacities, timeouts, attempt counts, buffer sizes, table names and limits are all configurable.

- **They live in a config struct** deriving `bon::Builder` with public fields (such as `SiloConfig`), never in a `const` or a literal in the logic. Functions take the struct itself, not a trait in front of it.
- **Defaults are literals on the builder**, as in `#[builder(default = Duration::from_secs(30))]`, not const generics.
- **A count that may be unbounded is a `Capacity`**, never `0` or an `Option` of a number. A duration that may be absent is an `Option<Duration>`.
- **A setting comes and goes with the behaviour it tunes**, in the same change.

## Tools and checks

[mise.toml](mise.toml) pins the tools and defines every check: `mise install`, then `mise tasks`. It also generates the git hooks from the `pre-commit` and `pre-push` tasks, replacing whatever is in `.git/hooks`.

A change is ready when every check that [mise-tasks/verify](mise-tasks/verify) names passes. The hooks run only some of them. Verify sets `CI=true`, so a missing snapshot fails instead of being written. `check-fmt` and `typos` read the whole working tree, untracked files included.

The checks that compile do so once, with every feature, as no member turns some on, such as `tls`, and what is behind those would otherwise never be linted, documented or run. So a test that needs a feature to be off would not run.

A compile error or warning that shows only with a feature off, or on thumb, is left to `mise run check-matrix`, which checks the libraries and binaries with every combination of features of each crate, and the embedded crates for thumb, and which neither verify nor a hook runs. Tests, benches and examples are not compiled with a feature off, and Clippy lints and documentation links that show only then are not checked. Run `check-matrix` when a change touches `[features]`, optional dependencies, `#[cfg(feature)]`, or the dependencies of an embedded crate or of a crate it builds on, and before a release.

On GitHub, [ci.yml](.github/workflows/ci.yml) runs the tasks `check-fmt`, `typos`, `deny`, `lint`, `check-docs` and `test`, the last split into jobs by package. It does not run `test-failover` or `check-matrix`.

`pitchfork` runs the etcd, NATS and trace viewer daemons that `mise.toml` declares. Benchmarks: [teatro-bench](crates/teatro-bench/README.md).

## Tests

- Behaviour every binding must share is a scenario in [teatro-conformance](crates/teatro-conformance/src/lib.rs) or its submodules, run by each `Harness`. Prefer one to a test in a single binding's crate.
- A known fault gets a scenario too, even when it is not fixed yet: it goes in the `@open` list with its reason. `cargo nextest run --run-ignored only` runs those. The change that fixes the fault moves the scenario to the normal list.
- A test that fails only under load is still a fault to explain. Run it alone and repeatedly before calling it flaky.
- While working, test the one crate you change with `-p <crate>`. Several at once need `--workspace -E 'package(a) | package(b)'`, not `-p a -p b`, as the crates' dev features are only unified across the workspace. That builds the test programs of every crate, about four times the work, so leave it to `mise run verify` where you can.
- Benchmarks, and tests against real NATS or etcd servers, are only trustworthy with nothing else building.

## Branches and commits

Write the test first. Who decides what is in [docs/vision.md](docs/vision.md).

Conventional Commits, with `!` and a `BREAKING CHANGE` footer when an API or a behaviour breaks. The history is the changelog: put there what changed, why, and what was measured. Work reaches `master` in two steps. `mise run land` rebases a reviewed branch onto `sweep` and moves `sweep` to it. It checks formatting and spelling, that the rebase brought no replaced text back into a document, and, when both sides changed code, that they compile together. `mise run verify` then runs every check once on whatever `sweep` holds by then, and fast-forwards `master` when all pass. So `master` always passed every check, while `sweep` may be broken for a while. Nothing is pushed without the owner.

Each piece of parallel work has its own git worktree and branch.

## The loop

Work runs without anyone waiting for the owner. Each role hands on only its result, so that nobody holds every detail.

| Role                                                      | Owns                                                             | Hands on                                  |
| --------------------------------------------------------- | ---------------------------------------------------------------- | ----------------------------------------- |
| Coordinator, the main session                             | the order of the backlog, what runs at once, work that got stuck | a summary to the owner, in batches        |
| [Lead](.claude/agents/lead.md), one per item              | one backlog item, from brief to landed                           | at most 15 lines to the coordinator       |
| [Builder](.claude/agents/builder.md)                      | the code and its tests, in a worktree of its own                 | a branch and at most 20 lines to its lead |
| [Reviewer](.claude/agents/reviewer.md), new for each item | what is wrong with the diff                                      | `LAND` or `FIX`, and its findings         |

**The coordinator** starts a lead for the next item whenever the limits below allow it: faults that lose or repeat messages first, then what other items wait for, then the rest. Two leads never work on the same files. It reads reports, not diffs, and looks into the code only when a lead stops or two reports disagree. It decides what a lead hands up, as [docs/vision.md](docs/vision.md) says, and starts something else meanwhile. It commits only documents and agent files itself, to `sweep`: it mends no code, not even a broken `sweep`.

- It starts each lead without a `name`, puts the item in the description and keeps the agent's id in the state file, to write to it later. Claude Code 2.1.358 gives a named agent the five-minute cache whatever its file asks for, and blocks it until each agent it starts has finished, even with `run_in_background`.
- It gives a lead the decisions already taken and the files that it alone may touch, and never a second item.
- It starts the most work in the first hour, not at the end: an item that waits for another one is designed and written at once on top of its unlanded branch. The usage limit of five hours stops every agent at the same moment, so a burst at the end leaves many branches half done.
- What is reviewed lands at once: it is not held back to land together with something else, unless the owner asks for that.
- A notice that an agent waits for its own background work needs nothing: it ends its turn without a word, to the owner too. When a builder's or reviewer's final report reaches it instead of the lead, it passes it on at once.
- It asks the owner before a decision about how the system behaves when something fails, and before it uses the whole machine again after a pause, since the owner may be using it.
- It changes a rule in the agent files, for the agents that start afterwards, instead of sending it to everyone.
- It keeps the state of the loop in an untracked file under `.claude/notes-archive/`, brought up to date at each landing, so that a new session can take over at any time.
- An agent that shows no activity for 15 minutes may hang, or wait for a permission nobody will give. Nothing reports that, so whenever something wakes the coordinator, it looks once at those that have been silent for so long.

**Review.** Lints and tests find what they can first: the builder runs clippy and the tests it touches before a review starts, and nothing more: its deliberate faults run beside the review, and what only `verify` would find is found there, once for several landings. Then:

1. The reviewer reads the diff against [REVIEW.md](REVIEW.md), without the builder's report.
2. On `FIX`, a new builder mends the findings, or the first one if a few lines are enough, or the lead rejects one with a reason. The same reviewer reads what changed.
3. After two rounds with real faults left, the lead stops and the coordinator decides: another design, a smaller item, or none.
4. On `LAND`, `mise run land` checks that the reviewed commit is the one landing and puts it on `sweep`. Faults of wording alone are no `FIX`: the reviewer gives the text, and what changes only documents and comments as it asked lands without another look.

**Simplifying.** Reviews look for faults, not for code that could be simpler, so the `simplify` skill does that:

- on a change that adds more than about 300 lines outside tests and documents, the builder runs it on its own branch, once and before the checks that precede the first review, so that the reviewer reads the simplified code. It never runs between review rounds;
- once the other open items have landed and before a rename across the code, one lead has it run over what landed since the last such pass, crate by crate, with nothing else running on those files. What it finds lands like any other change, tests and review included.

It changes no behaviour and overrules nothing in [docs/decisions.md](docs/decisions.md): a proposal that would is dropped.

**Verifying.** Nobody runs a check that `verify` runs anyway, except on what they touch: failing late costs less than checking twice. The coordinator starts `mise run verify` once several changes have landed, or when nothing else is about to, and none is running. It checks a fixed commit in a worktree of its own, so landings go on meanwhile. When it fails, `master` stays, and the lead whose change broke it mends it in a new branch or reverts it; until then only that mend matters for `sweep`.

**Measuring.** When a landing changed the path of messages, the coordinator runs `mise run bench-compare` for the calls it touched once `verify` has passed, before the next builds start. A slowdown that a second run confirms becomes a backlog item at once, while it is still clear which change caused it.

A kind of fault that reviews find twice becomes a line in REVIEW.md, or better, a lint. A question that had to be settled from the vision, and that other work will meet too, is recorded in [docs/decisions.md](docs/decisions.md); if it changes what a review must look for, it also goes into REVIEW.md.

**Limits**, set by the disk, 16 GB of memory and 10 cores:

- as many leads as there are open items whose files no running work touches, each ending with its item. Usage may run out, as long as it was spent on the work: no agent is started only to fill a gap;
- no build with less than 10 GB of disk free as `df` counts it, since one takes 4 to 6 GB. System Settings shows more, as it adds what macOS would delete for room, which a build cannot count on. When it runs short, clean the worktrees of finished work first;
- cargo runs through [mr-boxington](https://mr-boxington.jdx.dev), as `mise.toml` sets up: every worktree shares its cache, and all builds share its pool of cores, so nobody passes job or thread counts of their own. Its limits are set per machine: `mbx settings set gc.max_total_size 50GiB`, `gc.min_free_size 10GiB`, `scheduler.memory 8GiB` (it counts by estimates, and builds have held 16.7 GiB under a limit of 10), `scheduler.tests true` (one pool for builds and tests, where a run holds its `test-threads` of [nextest.toml](.config/nextest.toml) until it ends), `learned_incremental false`, and `share_workspace_root true`, without which it mixes up macro crates of different worktrees (E0463);
- whenever the coordinator looks at the machine, and before it starts another lead, it runs `grep -l low-swap /Library/Logs/DiagnosticReports/JetsamEvent-*.ips`: macOS writes such a report, with the time in its name, when memory ran out. After a new one it starts no lead that builds until a running one has ended, and tells the owner. The free percentage of `memory_pressure` does not show it: it said 81 % and more on both sides of a shortage;
- in the first hour, and whenever work seems slow, the coordinator looks at what builds wait for, which their output says: a program that takes most of the memory to compile lets only one build run at a time, and is split first. Builders may outnumber the builds that fit, about three at a time, as long as the others write: parts that belong together are stacked and built once, not each on its own;
- the whole suite runs only in `mise run verify`, and benchmarks only with nothing else running;
- every agent is started with its model named: Sonnet for builders and reviewers, Opus for changes to concurrency, leases, claims, fences, drains, replay or delivery and for their first review, and after a Sonnet builder failed twice at the same thing;
- nobody polls a running agent or job, or repeats its work: whoever waits ends its turn and is woken. Every message wakes an agent that then reads its whole context again, so it is sent only to someone who must act.

**The loop stops** when the backlog holds only items marked **Waits**, or when `master` fails a check, which `verify` should make impossible: then mending it is the only work.

## Documents

A document holds only what the code, its rustdoc, its tests and `git log` do not say. For the rest it points to a file or a symbol, never to a line.

Edit one only when its facts change, in the commit that changes them: something was decided, open work appeared or was finished, or a step of a plan was built. The text of a built step goes, and what still matters moves to rustdoc.

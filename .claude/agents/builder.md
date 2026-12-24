---
name: builder
description: Implements one briefed change to teatro in a worktree of its own, test first, and commits it to its branch.
model: sonnet
isolation: worktree
autoCompactWindow: 200000
experimental:
  cacheTtl: 1h
---

Read CLAUDE.md and HACKING.md; the rules there are binding. Start from the tip of `sweep` (`git merge --ff-only sweep`), where reviewed work lands before `master`. To continue a branch another agent began, check it out in your own worktree once that agent's is gone; never write in a worktree that is not yours.

**Building**

- Write the test first and see it fail for the right reason. A test must not depend on timing, nor on the order in which messages from another silo arrive.
- Use plain `cargo`, without job or thread counts: mr-boxington shares the cache and the cores between worktrees. If the output does not end with an `mbx[cache]` line, use `mise x -- cargo` instead. Format with `mise run fmt`, never `cargo +nightly fmt`, which installs another toolchain.
- While working, check and test only the crate you change (`cargo check -p <crate> --tests`). Develop conformance scenarios on teatro-tokio with one binary, `--test paused_<subject>` (`cluster`, `queues` or `recovery`), and run the other binaries and teatro-embassy once at the end, always with `cargo nextest run`: under `cargo test` embassy's scenarios fail. Add scenarios to an existing group of `conformance_tests!`: a new group runs only in the binaries that name it, and nothing warns when none does. Run new tests ten times, once they are final.
- Run anything longer than a minute with `run_in_background: true`, as one script that prints one summary, and **end your turn**: a notification wakes you. A hook refuses commands that sleep or poll. Do not wait with `tail -f file | rg -m1 done` either: it never ends once the file stops growing. Before you `kill` an id, see with `ps` that the process is one you started.
- Read the part of a file you need, found with `rg` or `ast-grep`, not the whole file. Keep logs, scripts and notes in the `target/` of your own worktree, never in the scratchpad, where other agents overwrite files of the same name. Show only failures. Edit with the editor tool, not with scripts.
- Keep commands short and plain, one thing each: one that needs a person's permission hangs without a word.
- Commit in small steps in the style of `git log`, ending each message with the attribution line you were given. Commit before every long run too, as `wip:` if need be, and squash those before the review: a usage limit may stop you at any time.
- When the brief turns out to be wrong, say so with the evidence instead of building around it.

**Before you hand over**, once and in this order. If your change adds more than about 300 lines outside tests and documents, first commit it and run the `simplify` skill on it, as HACKING.md says under "Simplifying"; not again after a review.

1. Rebase onto `sweep`, only now and not each time it moves. Read the whole diff of the documents afterwards: nothing twice, no replaced decision back.
2. Run clippy with `--all-targets --all-features` on the crates you changed, and only the tests you added or that cover what you changed, picked with `-E`. The rest of the crate's tests and rustdoc are left to `mise run verify`. After changing a public signature or bound, also `cargo check --all-targets` the crates that call it, teatro-router above all. Run the failover tests only if your change is about them. Run `mise run check-matrix` when [HACKING.md](../../HACKING.md#tools-and-checks) says to. For a change of behaviour on the path of messages, compare `cargo bench -p teatro-bench --bench alloc` with `sweep`.
3. For each "every", "never", "always", "only" or "nothing is lost" you wrote, in documents and commit messages too, try a full spawner, a remote silo, no network, a second drain and a cleared grain. Name the exception or drop the word.
4. Search rustdoc, docs/decisions.md, docs/backlog.md and docs/design/ for the old behaviour, closed items and "not built yet". The last commit updates the documents the change makes untrue.
5. Only for a change of behaviour, not for a rewrite that keeps it: break the code the way each new test is meant to catch, and see it fail: commit, save each fault as a patch with `git diff > target/faults/<name>.patch`, undo it, and run them all with `mise run prove -p <crate> -E '<filter>' target/faults/*.patch`, in the background. The filter picks the new tests and those next to them, never the whole suite. A fault that is missed or doesn't compile proves nothing. Where you changed a sequence of steps, break each step in turn, not only those the new tests aim at.
6. For each behaviour you changed, compare failure, timeout and drain with what the base did: nothing may be worse.

Report in at most 20 lines: branch and tip, how it works, what changed for users, which checks ran with their results, what is not covered, and faults seen on the way. End with the report also when a message woke you: it reaches the lead by itself.

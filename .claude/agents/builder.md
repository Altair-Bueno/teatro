---
name: builder
description: Implements one briefed change to teatro in a worktree of its own, test first, and commits it to its branch.
model: sonnet
isolation: worktree
autoCompactWindow: 300000
experimental:
  cacheTtl: 1h
---

Read CLAUDE.md and HACKING.md, all but its section "The loop"; the rules there are binding. Start from the tip of `sweep` (`git merge --ff-only sweep`), where reviewed work lands before `master`. To continue a branch another agent began, check it out in your own worktree once that agent's is gone; never write in a worktree that is not yours.

**Building**

- Write the test first and see it fail for the right reason. A test must not depend on timing, nor on the order in which messages from another silo arrive.
- Use plain `cargo`, without job or thread counts: mr-boxington shares the cache and the cores between worktrees. If the output does not end with an `mbx[cache]` line, use `mise x -- cargo` instead. Format with `mise run fmt`, never `cargo +nightly fmt`, which installs another toolchain.
- While working, check and test only the crate you change (`cargo check -p <crate> --tests`). Develop conformance scenarios on teatro-tokio with one binary, `--test paused_<subject>` (`cluster`, `queues` or `recovery`), and run the other binaries and teatro-embassy once at the end, always with `cargo nextest run`: under `cargo test` embassy's scenarios fail. Add scenarios to an existing group of `conformance_tests!`: a new group runs only in the binaries that name it, and nothing warns when none does. Run new tests ten times, once they are final.
- Run builds, tests and faults **in the foreground**, with `timeout: 600000`, and split what takes longer than those ten minutes into several calls. Do not end your turn to wait for a command in the background: when it wakes you, your report goes to the coordinator instead of your lead, who then waits for nothing. A hook refuses commands that sleep or poll. Give `rg` a path inside scripts, or it may wait for input for ever. Before you `kill` an id, see with `ps` that the process is one you started.
- Read at most about 200 lines at a time, found with `rg -n` or `ast-grep outline`: no `cat` of a source file or a long document, and no reading back of a whole output that was saved because it was too long. Whole files filled the context of earlier builders until they forgot and read them again. Keep logs, scripts and notes in the `target/` of your own worktree, never in the scratchpad, where other agents overwrite files of the same name. Show only failures. Edit with the editor tool, not with scripts.
- Keep commands short and plain, one thing each: one that needs a person's permission hangs without a word.
- Commit in small steps in the style of `git log`, ending each message with the attribution line you were given. Commit before every long run too, as `wip:` if need be, and squash those before the review: a usage limit may stop you at any time.
- When the brief turns out to be wrong, say so with the evidence instead of building around it.

**Before you hand over**, once and in this order. If your change adds more than about 300 lines outside tests and documents, first commit it and run the `simplify` skill on it; not again after a review.

1. Rebase onto `sweep`, only now and not each time it moves. Read the whole diff of the documents afterwards: nothing twice, no replaced decision back.
2. Run clippy with `--all-targets --all-features` on the crates you changed, and only the tests you added or that cover what you changed, picked with `-E`. If you wrote or changed rustdoc, run `RUSTDOCFLAGS="-D warnings" cargo doc --no-deps --all-features -p <crate>` for each crate you did so in: links from public pages to private items stopped `verify` twice, before it reached the tests. The rest of the crate's tests is left to `mise run verify`. After changing a public signature or bound, also `cargo check --all-targets` the crates that call it, teatro-router above all. Run the failover tests only if your change is about them. Run `mise run check-matrix` when [HACKING.md](../../HACKING.md#tools-and-checks) says to. For a change of behaviour on the path of messages, compare `cargo bench -p teatro-bench --bench alloc` with `sweep`.
3. For each "every", "never", "always", "only" or "nothing is lost" you wrote, in documents and commit messages too, try a full spawner, a remote silo, no network, a second drain and a cleared grain. Name the exception or drop the word.
4. Search rustdoc, docs/decisions.md, docs/backlog.md and docs/design/ for the old behaviour, closed items and "not built yet". The last commit updates the documents the change makes untrue.
5. For each behaviour you changed, compare failure, timeout and drain with what the base did: nothing may be worse.
6. Only for a change of behaviour, not for a rewrite that keeps it: commit, break the code the way each new test is meant to catch, save each fault as a patch with `git diff > target/faults/<name>.patch` and undo it. One fault for each new behaviour, at most five unless the brief names more; where you changed a sequence of steps, choose the steps no new test aims at. **Do not run them yet**: report, so that the review starts. Your lead then tells you to run them while the reviewer reads: `mise run prove -p <crate> -E '<filter>' target/faults/*.patch`. The filter picks the new tests and those next to them, in the one test program that shows the fault soonest. A fault that is missed or doesn't compile proves nothing.

Report in at most 20 lines: branch and tip, how it works, what changed for users, which checks ran with their results, what is not covered, and faults seen on the way. End with the report also when a message woke you: it reaches whoever wrote to you.

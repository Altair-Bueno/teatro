# teatro

Read [HACKING.md](HACKING.md) before changing anything: its rules are binding. What teatro is for and who decides is in [docs/vision.md](docs/vision.md). Before proposing a design, read [docs/decisions.md](docs/decisions.md). Open work is in [docs/backlog.md](docs/backlog.md), plans for it in [docs/design/](docs/design/), and what a review looks for in [REVIEW.md](REVIEW.md).

## For agents

- Use the `effective-rust` skill for any work on Rust code or Cargo files.
- Stop and ask when a rule in HACKING.md seems to stand in the way, such as a feature that needs a new kind of grain or a lint that would have to be silenced.
- The main session coordinates and does not build: see [The loop](HACKING.md#the-loop) for its duties, the review rounds and the limits of this machine.
- Do not write progress, status or session logs into documents. Report them in your reply; results go in the commit message.
- Other agents may be working in other worktrees of this repository, which share the stash list, the git hooks and the machine:
  - never use a bare `git stash`, nor a rebase with autostash;
  - stop only processes you started, by their id, never by name;
  - run `mbx clean` and then `cargo clean` in a worktree once its work is done, and keep its branch: `cargo clean` alone leaves what mr-boxington keeps for it.

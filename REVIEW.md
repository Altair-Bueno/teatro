# Reviewing teatro

[HACKING.md](HACKING.md) holds the rules and [docs/decisions.md](docs/decisions.md) what was already decided: report a change that breaks either, and do not propose what a decision rejected. Formatting, spelling, banned types and lints are checked by the tasks in [mise.toml](mise.toml): do not report them.

Look for what the tools cannot see:

- **Lost messages.** Every path that drops, refuses or gives up on a message must tell someone: the caller, the sender, or the undelivered hooks with the right `Loss`. Typical places: a full spawner or mailbox, a dropped future, a closed channel, a drain past its window.
- **Messages run twice.** A message may be sent again only if it certainly did not run. An unconfirmed frame is not a refused one.
- **Two activations.** No turn may run after a silo's claims lapsed, and none before the previous activation saved and released.
- **Waiting inside a turn.** A turn that awaits a grain which may be awaiting this one stalls until the timeout. A pinned grain that awaits in a write turn holds up all its callers.
- **Remote and local alike.** A grain on another silo must behave as one on this silo. A difference needs a decision.
- **Frames are input.** Whatever a peer says about itself or a third silo may be forged; check it against the link or the directory.
- **Every binding.** The change must hold on embassy as well: no `std`, a small bounded executor, futures that are not `Send`.
- **Tests that prove it.** A fix comes with a conformance scenario that failed before it. A sleep standing in for an event is a fault.
- **Rustdoc and settings.** Behaviour described in rustdoc changes in the same commit.

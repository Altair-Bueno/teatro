# Reviewing teatro

[HACKING.md](HACKING.md) holds the rules and [docs/decisions.md](docs/decisions.md) what was already decided: report a change that breaks either, and do not propose what a decision rejected. Formatting, spelling, banned types and lints are checked by the tasks in [mise.toml](mise.toml): do not report them.

Look for what the tools cannot see:

- **Lost messages.** Every path that drops, refuses or gives up on a message must tell someone: the caller, the sender, or the undelivered hooks with the right `Loss`. Typical places: a full spawner or mailbox, a dropped future, a closed channel, a drain past its window.
- **Work a drain cannot see.** A message is not only in a mailbox or a turn: it may wait for room, sleep before a retry, sit in a queue the ingress has not read, or travel inside a task. For each such place, ask whether a drain waits for it, and whether `Drained` could report clean although it was lost. A refusal or a decline is not a delivery.
- **Messages run twice.** A message may be sent again only if it certainly did not run. An unconfirmed frame is not a refused one, and a turn that starts late may outlast whoever asked for it and has already asked again.
- **Two activations.** No turn may run after a silo's claims lapsed, and none before the previous activation saved and released.
- **Claims outlive their activation.** A silo gives up its claim on a grain only once no activation of it runs there, a fenced one that is being replaced included. A late release must not remove a newer claim.
- **Late answers.** When a question can be asked again before its first answer came, check which question an answer belongs to; an outdated one must not settle anything, and what it granted is given back.
- **One owner of a message's state.** Two grains or tasks that each hold a part of it can tell its caller contradictory things, such as refused and then run. One of them owns it, and changes it before the message leaves.
- **Waking runs foreign code.** A waker may drop a permit or a receiver of the same channel, so code queues its own waker before it wakes another, or it sleeps through that news.
- **Waiting inside a turn.** A turn that awaits a grain which may be awaiting this one stalls until the timeout. A pinned grain that awaits in a write turn holds up all its callers.
- **Remote and local alike.** A grain on another silo must behave as one on this silo. A difference needs a decision.
- **Every kind of silo.** Follow the change on a silo that only calls the grain and never hosts it, one that may host it but has not advertised yet or prefers not to, one that is draining or fenced itself, and one without a network.
- **The true reason.** Whoever hears of a loss acts on its reason, so a fence, a drain, a full mailbox and an unknown fate must not be reported as one another. When the reason is uncertain, the report must be the cautious one.
- **Frames are input.** Whatever a peer says about itself or a third silo may be forged; check it against the link or the directory.
- **Room peers can fill.** An inbox made to survive a full mailbox must not be one that peers can fill, or their load drops the silo's own replies and reports.
- **Dropped fields.** When a field leaves a stored record or a frame, ask what silos of the older version still read and write there.
- **Declared dangers.** A field or setting through which someone declares a danger, such as a transport that allows replay, must be read by something that acts on it.
- **Usable from outside.** Code of a user, generic over the silo, must be able to name every type and bound a public item asks for. Tests on concrete silos do not show it.
- **Every binding.** The change must hold on embassy as well: no `std`, a small bounded executor, futures that are not `Send`.
- **Tests that prove it.** A fix comes with a conformance scenario that failed before it and that uses only the engine's public API. A sleep standing in for an event is a fault, and so is a check that can never fail. The old code put back under the final test setup must make the test fail, since a change may also have altered the setup. A paused clock turns a busy loop into a hang, so such tests need a time limit. A long run belongs in nextest's `--stress-duration`, not in an ignored test, as only known faults are ignored.
- **Rustdoc and settings.** Behaviour described in rustdoc changes in the same commit, and it promises no more than the code does: look for "every", "never" and "always". What a text calls safe must hold for every silo that shares the store or queue, and after the grain moved. A recipe in a document is checked like code, including which messages or turns it skips without a word.

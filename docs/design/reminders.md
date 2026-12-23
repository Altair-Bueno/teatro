# Reminders: timers as grains plus a clock

Grain timers that survive idle retirement, drains and crashes. Built: the reminder grain and the pinned `Timers` front in `crates/teatro-silo/src/timers.rs` (`Reminders`, `TimersConfig`), acknowledged firing and its `FiringConfig`, the silo's `Clock` with its drain hand-over in `clock.rs`, the `Lookout` that finds the timers of a crashed silo in `lookout.rs`, and `Persistence::Clear` in `crates/teatro-core/src/persistence.rs`. Their rustdoc states the behaviour and the losses.

## Constraints and reasons

- **No task per timer.** A firing is an event in a queue.
- **A reminder grain's turn must never await its target.** A target arming a timer while being fired would wait until timeout, and a stop must be taken at once. Acknowledgements therefore come back as messages.
- **An acknowledgement is the target's turn**, not the mailbox taking the firing. The firing goes one way and its outcome returns through a continuation.
- **Resending a firing is not a transport retry.** It is a new delivery the reminder chose; a frame whose link never answered is still never sent again. Delivery is at least once.
- **A per-silo store cannot move a schedule.** Durability is the store's: there is no hand-over of tables.
- **A durable table must hold bytes**: stores encode the grain, and a typed request need not serialise.
- **A drain ends although no silo can take a timer over.** The clock gives a grain up only once every answer of the directory during a whole response timeout named no silo for it, and `Drained::unwoken` tells of timers that end with the silo. Those in a lasting store wait there for the next look of a silo that may host their reminder grain, as it starts or later.

## Left to build, in order

Names not in the code are proposed.

1. **One API**, `remind` and `forget` with a `Schedule`, over the reminder grains. The turso and NATS reminder backends go, with their files and streams and teatro-test's separate timer support, and the example is ported.

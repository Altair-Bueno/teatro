# Reminders: timers as grains plus a clock

Grain timers that survive idle retirement, drains and crashes. Built: the reminder grain and the pinned `Timers` front in `crates/teatro-silo/src/timers.rs` (`Reminders`, `TimersConfig`), acknowledged firing and its `FiringConfig`, the silo's `Clock` with its drain hand-over in `clock.rs`, and `Persistence::Clear` in `crates/teatro-core/src/persistence.rs`. Their rustdoc states the behaviour and the losses.

## Constraints and reasons

- **No task per timer.** A firing is an event in a queue.
- **A reminder grain's turn must never await its target.** A target arming a timer while being fired would wait until timeout, and a stop must be taken at once. Acknowledgements therefore come back as messages.
- **An acknowledgement is the target's turn**, not the mailbox taking the firing. The firing goes one way and its outcome returns through a continuation.
- **Resending a firing is not a transport retry.** It is a new delivery the reminder chose; a frame whose link never answered is still never sent again. Delivery is at least once.
- **A per-silo store cannot move a schedule.** Durability is the store's: there is no hand-over of tables.
- **A durable table must hold bytes**: stores encode the grain, and a typed request need not serialise.
- **A drain ends although no silo can take a timer over.** The clock gives a grain up only once every answer of the directory during a whole response timeout named no silo for it, and `Drained::unwoken` tells of timers that end with the silo. Until crash wake-up exists, those in a lasting store sleep until something touches their reminder grain.

## Left to build, in order

Names not in the code are proposed.

1. **Durable tables.** When the store outlives the silo, a start is encoded with the codec of the silo's network as it is kept, and deadlines are time since the Unix epoch, which the binding tells (`Binding::since_epoch`, read once and advanced by its monotonic clock). A binding that does not know it, such as embassy without a real-time clock, refuses durable timers. The table and the reminder grain's messages are in the golden files of teatro-test.
2. **Reminder grains live where their target can.** Only a silo that hosts the target's interface takes its reminder grain, and such a silo routes the grain's own messages. An older version of a silo may still lack a message: such a firing uses up no attempt and is looked at again after `retry_every`, and a timer given up is reported even when it cannot be decoded.
3. **Stores can be scanned.** An interface of its own beside `StoreApi`, so that only stores keeping reminder tables need it.
4. **Wake-up after a crash.** Each silo hosting reminder grains scans their store page by page when it starts and every `scan_every`, silos spread by their seed, and sends `Due` to each grain whose table is due before the next scan. A `Due` too many is harmless. The same scan serves a store of the silo's own and a shared one. Done when timers fire after their silo restarts (turso) and after it dies (NATS), and downtime produces one late firing each.
5. **One API**, `remind` and `forget` with a `Schedule`, over the reminder grains. The turso and NATS reminder backends go, with their files and streams and teatro-test's separate timer support, and the example is ported.

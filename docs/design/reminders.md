# Reminders: timers as grains plus a clock

Grain timers that survive idle retirement and drains. Built: the reminder grain and the pinned `Timers` front in `crates/teatro-silo/src/timers.rs` (`Reminders`, `TimersConfig`), the silo's `Clock` with its drain hand-over in `clock.rs`, and `Persistence::Clear` in `crates/teatro-core/src/persistence.rs`. Their rustdoc states the behaviour and the losses.

## Constraints and reasons

- **No task per timer.** A firing is an event in a queue.
- **A reminder grain's turn must never await its target.** A target arming a timer while being fired would wait until timeout, and a stop must be taken at once. Acknowledgements therefore come back as messages.
- **An acknowledgement is the target's turn**, not the mailbox taking the firing. The firing goes one way and its outcome returns through a continuation.
- **Resending a firing is not a transport retry.** It is a new delivery the reminder chose; a frame whose link never answered is still never sent again. Delivery is at least once.
- **A per-silo store cannot move a schedule.** Durability is the store's: there is no hand-over of tables.
- **A durable table must hold bytes** (`ArmEncoded`): stores encode the grain, and a typed request need not serialise. Use a codec given to the host, not the network's, so standalone and embassy silos work.
- **Crash wake-up cannot rely on listing**: `StoreApi` has no list operation.

## Left to build, in order

Names not in the code are proposed.

1. **Faster starts.** Each start saves the whole table, and `Timers` handles starts and stops in write turns that await that save, so they queue one behind another. Each part is measured on the `timers` bench:
   - start and stop become read turns of the front, which has no mutable state. Done when a start for one target does not wait for a slow save of another's;
   - the earliest deadline is kept, and scanned again only when the timer holding it goes or moves later;
   - with a store that does not outlive its silo, a start defers its save. A panic of the reminder grain's task may then lose starts since the last save. A durable store still saves before answering.
2. **Lane 4: acknowledged firing.** A one-shot leaves the table only once delivered; unanswered `Due`s are sent again; an ack deadline is a clock wake-up armed when the firing leaves, so a lost outcome cannot strand an entry; past the attempt limit the loss reaches the undelivered hooks. A remote firing is acknowledged by its turn, which needs `deliver_anywhere` to take a sink. Done when the ignored scenarios naming this lane in `conformance.rs` and `conformance/timers.rs` pass: firing into a full mailbox, a `Due` dropped at a drain window or a full directory view, and a clock that refuses a deadline.
3. **Lane 5: durable timers.** An encoded table, a wall clock for deadlines (turso's `WallClock` is the model; store nanoseconds since the epoch; the epoch source is configurable; embassy without an RTC hosts only memory timers), and crash wake-up. Done when timers fire after their silo restarts (turso) and after it dies (shared store), and downtime produces one late firing each.
4. **Lane 6: one API.** Remove `TimerApi`/`ReminderApi` duplication: the turso and NATS reminder backends, their files and streams, and teatro-test's separate timer support; port the example. Done when the example's tests pass on the one API.

## Crash wake-up options

A restarted or surviving silo has an empty clock. A scan on start suffices for per-silo stores, but needs one list query. For shared stores, **wake slots** need nothing new from stores: stored grains keyed by `(wall-time slot, shard)` hold target keys; a grain enlists when its earliest deadline enters a slot; each silo's clock sweeps ended slots, which post `Due` and clear themselves; a stored cursor covers downtime. Stale `Due`s are harmless. With a per-silo store the slots must stay on that silo. Each enlist rewrites a slot's key set, which the store's value size limit bounds.

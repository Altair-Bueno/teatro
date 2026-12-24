# Reminders of a crashed silo woken by NATS

The clock of a silo knows the deadlines of its reminder grains, and dies with it. After a crash another silo finds them by looking through the store, every five minutes by default. Item 187 of [backlog.md](../backlog.md) asks for a NATS schedule beside the clock, so that nobody has to wait for a look. **Recommended: do not build it. A cluster that cannot wait sets `ScanConfig::every` to a minute.** That needs no code. The design below is what to build if a cluster turns up for which looks cost too much. What was decided about reminders is under "Reminders" in [decisions.md](../decisions.md).

## What it would gain

No wake-up can beat the directory. The reminder grain of a crashed silo cannot live elsewhere until `ClusterConfig::lease` and `renew_every` have passed, 40 seconds by default.

|                            | Late by at most, after a crash | What it costs while nothing crashes                                                                    |
| -------------------------- | ------------------------------ | ------------------------------------------------------------------------------------------------------ |
| a look every five minutes  | 340 s, and the look            | up to 0.11 % of a core on each silo that looks, with 100,000 tables                                    |
| a look every minute        | 100 s, and the look            | up to 0.53 % of a core on each silo that looks; each look reads all tables from the store's server     |
| an alarm in NATS, as below | 60 s                           | up to one publish per reminder grain and `slack`, a second stream, a consumer, and a task on each silo |

The costs of a look follow from the measurements in decisions.md: at most 0.32 s of processor time per look on NATS. A look there took up to 6.2 s in all, so a look every minute still fits.

The work of the server grows with the silos that look. With 100,000 tables, one silo looking each minute reads about 1,700 tables a second, and ten silos 17,000. So a large cluster lets two or three silos look and switches the others off, which `ScanConfig::every` allows already. If all of those are down at once, nobody looks until one is back.

The alarm wins 40 seconds, once per crash. For that it brings a second stream to run, clocks of silos and servers that must agree, and a wake-up that the looks must still back up. That is not worth it today.

## The design, if it is built

**An alarm is a hint.** It names a reminder grain and an instant, and carries no message. The table stays the only record, and the looks go on. This is why it is not one of the wake slots that decisions.md rejects: those had to be right.

### Who sets it, and when

The reminder grain does, at the point where it tells the silo's clock its earliest deadline (`keep` in `reminders/handles.rs`). It sends one way to a pinned grain of its silo, which publishes, and it does not wait. One pinned grain per silo keeps the alarms of a reminder grain in the order they were set.

That is before the turn is saved. If the save is then refused, or the silo crashes, the alarm is stale, which is harmless.

The alarm is a single delayed message as in [ADR-51](https://github.com/nats-io/nats-architecture-and-design/blob/main/adr/ADR-51.md): `Nats-Schedule: @at …` on a subject of its own per reminder grain, whose target is a second subject in the same stream. A new one on the same subject replaces the old one. Single schedules need nats-server 2.12, and teatro-nats asks for 2.14 already. The periods, whole seconds and first firings of the backend removed in 99265326 do not come back, as `@every` is not used.

### Late on purpose

The alarm is not set for the deadline but for `deadline + lease + renew_every + slack`. This does three things:

- While the silo lives, it fires the reminder itself, and the alarm is moved on before it goes off.
- When the alarm does go off after a crash, the lease has ended, so it need not be sent again until then.
- The grain moves the alarm only when the one it set would go off before `deadline + lease + renew_every` of the next deadline, or more than `slack` after that. As long as its deadlines only move on, a grain sets at most about one alarm per `slack`, however short its periods are. With 20 seconds and 100,000 busy grains that is still 5,000 publishes a second; with hourly reminders it is 28.

This is better than an alarm only for deadlines beyond some distance. That rule leaves short periods without one, and those suffer most from a late wake-up.

The grain keeps the instant of its alarm in memory only. After it was activated anew it sets one again.

### Who receives it

All silos that host the reminder grains pull from one durable consumer, and the server gives each alarm to one of them. That silo sends the `Due` that a `Lookout` would send, as a call. The grain is activated where it may live, fires what is due, and has the clock of that silo wake it for the rest. The alarm is acknowledged once the call is answered.

If it is not answered, because the directory still holds the claim or no silo hosts the grain, the alarm goes back with a delay of a few seconds. After some tries it is acknowledged all the same, and left to the looks. A silo only needs the key of the grain, not the messages of its reminders.

### What can go wrong

- **A stale alarm**, of a reminder that was stopped or fired, wakes a grain that finds nothing due. It costs one activation. So stopping a reminder does not cancel the alarm, which would cost a purge each time.
- **A lost alarm**, or a publish that failed, leaves the reminder to the next look. Nobody is told, as nothing is lost. The failure is traced.
- **Two alarms**, or one beside a look, are two `Due`s to the one activation of the grain.
- **NATS was down.** A schedule that is overdue is sent at once when the server is back, says ADR-51.
- **Clocks disagree.** An alarm early by more than `slack` may come while the lease still holds, and goes back. A late one is late by as much.

### Without NATS

`host_reminders` takes an optional place to send alarms to. By default there is none, and the grain has one branch more. The part in teatro-silo knows no NATS: another scheduler can take its place.

### Shared with other items

teatro-nats has what its streams share: `outdated` in `server.rs` refuses an old server, `named` and `encode` in `wire.rs` make subjects, beside hex keys, and `TopicStream::open` in `topic.rs` shows how a stream is created and an unsuitable one refused. The stream is its own. It must allow schedules and per ADR-51 may not refuse new messages when full, and it is a work queue whose consumer is filtered to the target subjects, so that no acknowledgement removes a schedule.

## Decided

It is not built: item 187 of the [backlog](../backlog.md) says what it waits for. The default of five minutes stays, as the server pays for the looks of every silo.

## The work, if it is built

The message that sets an alarm comes first. Then:

- **A. Setting alarms, in teatro-silo.** `reminders.rs`, `reminders/waking.rs` and `reminders/handles.rs`, `RemindersConfig` in `config.rs` with `slack`, and a public way to send a `Due` to an encoded key.
- **B. The stream, in teatro-nats.** A new `alarms.rs` with the pinned grain and the task that receives, `config.rs`, `lib.rs`.
- **C. The scenarios.** `reminders/` of teatro-conformance with scripted alarms: lost, stale, doubled, early. Then `tests/nats/` of teatro-nats with a killed silo.

## Done when

With looks switched off, a reminder of a killed silo fires within `lease`, `renew_every` and `slack` of its deadline or of the crash, whichever is later. With alarms that never come, all reminder scenarios still pass. A silo without alarms publishes nothing and hosts no grain more.

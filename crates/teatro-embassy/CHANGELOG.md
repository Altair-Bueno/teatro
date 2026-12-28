# Changelog

All notable changes to this project will be documented in this file.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.0.0/),
and this project adheres to [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

## [Unreleased]

## [0.1.0](https://github.com/Altair-Bueno/teatro/releases/tag/teatro-embassy-v0.1.0) - 2026-12-25

### Added

- *(teatro-silo)* [**breaking**] count the silo
- *(teatro-embassy)* link two silos on the cores of one chip
- *(teatro-silo)* [**breaking**] let a silo name the flavour of its tasks
- *(teatro-silo)* [**breaking**] let a binding end the tasks of one silo
- *(teatro-silo)* run work that holds its thread in a pool of the silo
- *(teatro-silo)* write a silo that stands alone with silo!
- *(teatro-silo)* [**breaking**] a persistent channel for the one-way messages of an interface
- *(teatro-embassy)* [**breaking**] a binding with channels of fewer than three does not build
- *(teatro-silo)* a silo finds the timers whose silo crashed
- *(teatro-silo)* [**breaking**] calls to a full grain elsewhere wait on their caller's silo
- *(teatro-silo)* bindings tell the time since the Unix epoch
- *(teatro-silo)* [**breaking**] a panic in any grain ends the process
- *(teatro-tokio)* [**breaking**] remove entropy
- *(teatro-silo)* [**breaking**] mint call ids in the calls grain from the silo's seed
- *(teatro-silo)* [**breaking**] keep timers in stored reminder grains woken by one clock per silo
- *(teatro-silo)* [**breaking**] keep every timer of a grain in one book, wherever the directory places it
- *(teatro-silo)* [**breaking**] name a topic's subscribers on its builder and store bundles from one source
- *(teatro-silo)* [**breaking**] host Timers for every runtime, with a pacing setting
- [**breaking**] let timers deliver what only their grain takes
- [**breaking**] let a grain implement the lifecycle besides its interface
- *(example-cloud-to-things)* run the example as a mixed cluster
- *(teatro-silo)* [**breaking**] route messages between silos
- *(teatro-silo)* [**breaking**] drain silos gracefully
- [**breaking**] senders wait for room in full mailboxes
- [**breaking**] lock-free engine, bon configuration and spawner grain
- *(teatro-silo)* [**breaking**] activator grains own activations; silos build then start
- *(teatro-embassy)* embassy binding with embassy-sync channels and no_std system grains

### Fixed

- *(teatro-embassy)* forget dropped sleeps before the driving task runs
- *(teatro-silo)* outcomes find a lane when the spawner is full
- *(teatro-embassy)* senders waiting for room wait in a list that grows
- *(teatro-silo)* the window of a drain ends only that drain's wait
- *(teatro-silo)* every drain tells of the messages given up while it ran
- *(teatro-embassy)* sleeps never end early
- *(teatro-embassy)* [**breaking**] dropped sleeps no longer fill embassy's timer queue
- *(teatro-embassy)* senders waiting for room no longer wake each other
- *(teatro-silo)* peers cannot take the room of a silo's own messages
- *(teatro-silo)* [**breaking**] the spawner keeps a task the executor has no room for
- *(teatro-silo)* [**breaking**] hand a value back when a pinned grain's mailbox cannot take it
- *(teatro-embassy)* hold room for the permits reserve hands out
- drop redundant self imports that clippy rejects
- *(teatro-embassy)* default to the local lock and document capacity and timer queue limits

### Other

- order the dependencies, and say why dev-dependencies name paths
- *(teatro-embassy)* count the counts of a silo that stays
- [**breaking**] count the silos that were written after the handles
- *(teatro-tokio,teatro-embassy)* start silos without a leak
- borrow the clients of the tests and benchmarks
- give each crate a version, changelog and tag of its own
- make twenty crates publishable to crates.io
- *(teatro-embassy)* write the first grain's silo with silo!
- [**breaking**] give the Local traits the plain names
- name the local traits where rustdoc tells what a user writes
- *(teatro-embassy)* count what a stopped silo keeps
- *(conformance)* stop silos on every binding
- show the typed reference to a grain first
- *(teatro-embassy)* [**breaking**] hand room to the sender that waited longest
- *(teatro-tokio)* hide the re-exported memory stores, here and in teatro-embassy
- *(teatro-embassy)* lead with what differs from tokio and a whole silo
- *(teatro)* [**breaking**] show the modules of teatro-core and the macros
- [**breaking**] what teatro schedules is a reminder
- *(teatro-conformance)* [**breaking**] TimerHarness is ReminderHarness
- *(teatro-silo)* [**breaking**] the grain Timers is ReminderFront
- *(teatro-silo)* [**breaking**] prefer_local is prefer_own_silo
- split the test binaries of teatro-tokio and teatro-embassy
- *(teatro-embassy)* bindings on EmbassyChannels need N of at least three
- a clock whose mailbox stays full can stop, and stops the looks
- what a host that looks elsewhere costs and bounds, and how to place it
- *(teatro-embassy)* the suite's time since the epoch in hours
- *(teatro-conformance)* [**breaking**] the conformance suite has a crate of its own
- *(teatro-embassy)* time moves only when no task can run
- merge the test files of six crates into one binary each
- *(teatro-silo)* fenced silos serve their queues within the window and hand over the rest
- *(teatro-embassy)* check the Channels contract through teatro-fixtures
- *(teatro-embassy)* derive Clone and Debug with derive-where
- *(teatro-silo)* host MemoryStore for every runtime
- *(teatro-system, teatro-turso)* [**breaking**] declare StoreApi and DatabaseApi with the macro
- *(teatro-system)* [**breaking**] declare TimerApi with the interface macro
- *(teatro-silo)* [**breaking**] declare the silo's own interfaces with the macro
- *(teatro-silo)* run one set of timer scenarios on every binding
- stop using the example in the tests of library crates
- sort dependencies and share the paths of workspace crates
- format the workspace with nightly rustfmt
- *(teatro-silo)* cover topics on the local flavor
- ban interior mutability, locks and atomics workspace-wide

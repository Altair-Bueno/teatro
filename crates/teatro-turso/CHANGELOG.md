# Changelog

All notable changes to this project will be documented in this file.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.0.0/),
and this project adheres to [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

## [Unreleased]

## [0.1.0](https://github.com/Altair-Bueno/teatro/releases/tag/teatro-turso-v0.1.0) - 2026-12-25

### Added

- *(teatro-silo)* [**breaking**] let a silo name the flavour of its tasks
- *(teatro-silo)* [**breaking**] keep messages on a silo without a network
- *(teatro-core)* [**breaking**] say whether a call was refused for want of room
- *(system)* [**breaking**] remind and forget are the one way to schedule a message
- *(turso)* [**breaking**] the turso reminder backend goes; a silo's timers over its store remind
- *(teatro-silo)* a silo finds the timers whose silo crashed
- *(teatro-system)* [**breaking**] a log tells the newest position it gave out
- *(teatro-turso)* keep the messages of a persistent channel in a log
- *(teatro-system)* [**breaking**] a clear may expect that nothing is stored
- *(teatro-silo)* a store that encodes its grains keeps reminder tables
- *(teatro-turso)* [**breaking**] scan the stored grains in pages
- *(teatro-turso)* [**breaking**] clearing a grain deletes its row
- *(teatro)* [**breaking**] calls tell whether they were refused or got no reply
- *(teatro-silo)* [**breaking**] mint call ids in the calls grain from the silo's seed
- *(teatro-silo)* [**breaking**] a drain takes a DrainConfig with a window and reports how it ended
- *(teatro-silo)* [**breaking**] serve every grain a silo hosts to other silos, without `expose`
- *(teatro-silo)* [**breaking**] name a topic's subscribers on its builder and store bundles from one source
- *(teatro-silo)* [**breaking**] take the first encode buffer size from SiloConfig
- *(teatro-turso)* keep durable reminders in SQLite
- *(teatro-test)* set reminders, hand writes back and say which turn failed
- *(teatro-silo)* [**breaking**] type each route's mailboxes by what its grain takes
- [**breaking**] let only the runtime deliver call outcomes and topic items
- [**breaking**] let a grain implement the lifecycle besides its interface
- *(teatro-macros)* [**breaking**] derive dispatch from the interface only
- trace messages, turns and losses with the tracing crate
- *(example-cloud-to-things)* run the example as a mixed cluster
- [**breaking**] keep topic subscriptions in grains
- *(teatro-silo)* [**breaking**] route messages between silos
- *(teatro-turso)* [**breaking**] one database grain owns the connection
- [**breaking**] senders wait for room in full mailboxes
- [**breaking**] lock-free engine, bon configuration and spawner grain
- *(teatro-silo)* [**breaking**] activator grains own activations; silos build then start
- *(teatro-turso)* add SQLite store grains backed by turso

### Fixed

- make the stack of the local handler traits compile
- *(teatro-nats,teatro-turso)* [**breaking**] refuse requests after a renewal until the log is identified
- *(teatro-turso)* a batch said not to be stored is never recovered
- *(teatro-silo,teatro-nats,teatro-turso)* [**breaking**] the abort names what panicked
- *(teatro-nats)* only the leader ends a scan
- *(teatro-nats,teatro-turso)* [**breaking**] a panic in a backend's loop ends the process
- *(teatro-std)* [**breaking**] every channel reserves real permits
- *(teatro-turso)* port the orchard test to the async client
- *(teatro-turso)* serialize statements on the shared connection

### Other

- order the dependencies, and say why dev-dependencies name paths
- [**breaking**] call the silo's handle SiloHandle
- *(teatro-turso)* start silos by value
- borrow the clients of the tests and benchmarks
- give each crate a version, changelog and tag of its own
- make twenty crates publishable to crates.io
- *(teatro-turso)* show its silos with silo!
- [**breaking**] give the Local traits the plain names
- [**breaking**] leave the last users of the Send traits for the Local ones
- *(teatro-turso)* call the database grain by reference
- *(tonic,turso)* [**breaking**] write each handler of the crates' grains once
- *(tonic,turso)* name the grains of silos written by hand
- call grains by reference in the pages of tonic, turso and test
- name the codec that keeps a channel's messages, and sends a drain keeps
- *(teatro-nats)* name the items of a log by their modules
- close four gaps in the scenarios for a message log
- move the contract of message logs into teatro-conformance
- *(teatro-silo)* [**breaking**] name a topic's flavour instead of its task
- mend what the review of the crate pages found
- *(teatro-turso)* say which tool to pick and what survives a crash
- *(teatro)* [**breaking**] show the modules of teatro-core and the macros
- *(teatro-router)* [**breaking**] put the items in modules named after their use
- *(teatro)* [**breaking**] drop the feature testing
- [**breaking**] the postcard codec is a crate of its own, teatro-postcard
- [**breaking**] what teatro schedules is a reminder
- *(teatro-silo)* [**breaking**] the grain Timers is ReminderFront
- *(teatro-system)* [**breaking**] TimerApi is SetReminderApi
- *(teatro-core)* [**breaking**] call_local is call_on_silo
- *(teatro-macros)* [**breaking**] #[local] is #[silo_only]
- what a persistent channel encodes, and how to delete its entries
- *(teatro-turso)* how a silo puts its log behind a persistent channel
- *(teatro-turso)* a persistent channel over a log in a file, across the end of a process
- *(teatro-turso)* [**breaking**] ask for SharedRoute instead of naming the ends
- *(teatro-turso)* the saved row has a value unlike its key
- *(teatro-turso)* the tables and rows kept in the database are pinned
- *(teatro-conformance)* [**breaking**] the conformance suite has a crate of its own
- a stalled machine no longer has reminders delivered twice
- a shared reminder store needs every message known; file item 113
- *(teatro-turso)* clearing a grain at a low tag frees no higher one
- merge the test files of six crates into one binary each
- *(teatro-tokio)* [**breaking**] rename StdChannels to TokioChannels
- fix intra-doc links that rustdoc rejects
- *(teatro-silo)* say what a stored grain's state does on another silo
- *(teatro-turso)* run the silo, topic and reminder tests on the tokio binding
- *(teatro-turso)* a grain that clears itself leaves nothing in SQLite to reload
- send only messages their grains decode to grains on other silos
- *(teatro-turso)* deliver reminders from database files opened again
- declare the serde std feature the topic tests rely on
- *(teatro-turso)* derive Clone and Default with derive-where
- poll with the patience of teatro-fixtures instead of pasted loops
- use the postcard codec of teatro-core instead of a pasted copy
- *(teatro-turso)* depend on the teatro facade
- [**breaking**] prefix the engine's own names with _teatro
- *(teatro-turso)* run store turns on stages next to the database
- *(teatro-turso)* check again that query hands back the very load it got
- *(teatro-system, teatro-turso)* [**breaking**] declare StoreApi and DatabaseApi with the macro
- *(teatro-nats, teatro-turso)* serve the test grains through the dispatch derives
- implement the test interfaces by hand
- *(teatro-turso)* use the teatro macros, routes! and duplicate!
- [**breaking**] read settings from plain config structs
- stop using the example in the tests of library crates
- sort dependencies and share the paths of workspace crates
- format the workspace with nightly rustfmt
- Merge branch 'worktree-agent-a00b01f28d78ee53b'
- ban interior mutability, locks and atomics workspace-wide
- Merge teatro-turso: SQLite store grains on turso
- *(teatro-turso)* state when the shared connection fails and who may use it

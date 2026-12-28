# Changelog

All notable changes to this project will be documented in this file.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.0.0/),
and this project adheres to [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

## [Unreleased]

## [0.1.0](https://github.com/Altair-Bueno/teatro/releases/tag/teatro-router-v0.1.0) - 2026-12-25

### Added

- *(teatro-router)* [**breaking**] reach the silo through its handle
- *(teatro-router)* host the borders as fields of silo!
- *(teatro-silo)* [**breaking**] let a silo name the flavour of its tasks
- *(teatro-silo)* let a link answer a call with its reply
- *(teatro-macros)* write a type for references to the grains of an interface
- *(teatro-core)* [**breaking**] say whether a call was refused for want of room
- *(teatro-system)* [**breaking**] let a directory answer every silo that serves a grain
- *(teatro-router)* [**breaking**] let messages wait for a person
- *(teatro-router)* [**breaking**] have the local border ask the plugs
- *(teatro-router)* [**breaking**] let a plug ask about each message, and challenge
- *(teatro-router)* [**breaking**] say who vouched for a peer, and feed policies wire names
- *(teatro-router)* [**breaking**] give each border of a silo its own plugs and sessions
- *(teatro-silo)* [**breaking**] one-way messages to a full grain elsewhere wait here
- *(teatro-system)* [**breaking**] a call says how long it may wait at a full grain
- *(teatro-silo)* [**breaking**] a firing asks whether it was handled, not for the reply
- *(teatro-system)* [**breaking**] a receipt for a full grain, and how long a caller waits
- [**breaking**] every silo hears of the messages it gave up
- *(teatro-router)* [**breaking**] change what is known about peers while the border runs
- *(teatro-router)* encode a grain's key as frames name it
- *(teatro-router)* [**breaking**] sessions authenticate again while the border runs
- *(teatro-silo)* [**breaking**] a panic in any grain ends the process
- [**breaking**] frames say whether a call without a reply may have run
- [**breaking**] outcomes and handed-back messages tell whether they may have run
- *(teatro-system)* [**breaking**] a renewal names the lease it renewed
- *(teatro-router)* [**breaking**] replace a silo's routes while it runs
- *(teatro-router)* a border for silos on one thread
- *(teatro-router)* export publishing on a topic
- *(teatro-router)* a directory with routes beyond the domain
- *(teatro-router)* [**breaking**] a border cannot export teatro's own interfaces
- *(teatro-silo)* [**breaking**] one response timeout covers a whole call
- *(teatro-router)* outcomes of `call_into` come back through a border
- *(teatro-router)* a gRPC border binding for silos outside the domain
- *(teatro-router)* client certificates authenticate peers, and rules decide
- *(teatro-router)* [**breaking**] a drain waits until every peer of the border is answered
- *(teatro-router)* [**breaking**] refuse frames a third party could replay
- *(teatro-router)* [**breaking**] the HTTP front-end tells calls refused from calls without a reply
- *(teatro)* [**breaking**] calls tell whether they were refused or got no reply
- *(teatro-router)* an HTTP front-end that terminates bearer tokens
- *(teatro-router)* TokenAuthenticator verifies JWTs and maps scopes to grants
- *(teatro-router)* sharded sessions proxy calls from outside with default deny

### Fixed

- make the stack of the local handler traits compile
- *(teatro-router)* serve what a person confirmed
- *(teatro-router)* ask no plug about a message given up already
- *(teatro-router)* ask again when a plug did not decide
- *(teatro-router)* refuse a frame permitted on a draining edge
- *(teatro-router)* copy the subject only when the plug is asked
- *(teatro-router)* a stale session goes on with the newest credentials
- *(teatro-router)* a one-way message an edge took still expires
- *(teatro-router)* no loop through an edge, no peer named for ever
- *(teatro-router)* asking a plug ends with what waits for the answer
- *(teatro-router)* the first messages of a silo outside are not refused
- *(teatro-router)* a border without the time of day accepts no certificate
- *(teatro-router)* state the control channel bounds of pinned shards
- *(teatro-router)* [**breaking**] a session that ended keeps its place until its messages are answered
- *(teatro-router)* a session whose frames wait for a decision is not idle
- *(teatro-router)* a codec that panics on decoding no longer ends the shard
- *(teatro-router)* [**breaking**] the HTTP front-end sends back requests from early data
- *(teatro-router)* a message whose task panicked gives its place back
- *(teatro-router)* [**breaking**] an answered message gives its place back before the answer
- *(teatro-router)* [**breaking**] a full shard mailbox loses no report of a shard's tasks
- *(teatro-router)* [**breaking**] sessions being authenticated have places of their own
- *(teatro-router)* keep a retired session until its own credentials expire

### Other

- *(teatro-router-jsonwebtoken)* [**breaking**] name the crate after the library it is on
- *(teatro-router-axum)* [**breaking**] name the crate after the library it is on
- order the dependencies, and say why dev-dependencies name paths
- [**breaking**] call the silo's handle SiloHandle
- *(teatro-router)* start silos by value
- borrow the clients of the tests and benchmarks
- [**breaking**] a handle in place of the leaked silo in the engine
- give each crate a version, changelog and tag of its own
- make twenty crates publishable to crates.io
- *(examples)* write every handler as a plain async fn
- *(teatro-router)* show the border's parts on its module pages
- *(teatro-router)* write the border of the crate and HTTP pages with silo!
- [**breaking**] give the Local traits the plain names
- say how to hand a boxed closure to blocking work
- *(teatro-router)* [**breaking**] write each handler once, with the Local traits
- *(teatro-router)* name the grains of silos written by hand
- *(router)* share the running silo with a drain that borrows it
- mend what the review of the module pages found
- *(teatro-router)* say how to use a border, module by module
- *(teatro)* [**breaking**] show the modules of teatro-core and the macros
- *(teatro-router)* [**breaking**] put the items in modules named after their use
- *(teatro-router)* [**breaking**] move the gRPC border binding into teatro-router-tonic
- *(teatro-router)* [**breaking**] move the HTTP front-end into teatro-router-http
- *(teatro-router)* [**breaking**] move the token plug into teatro-router-token
- *(teatro-router)* [**breaking**] move the certificate plug into teatro-router-certificate
- *(teatro-router)* move the shared border silo into teatro-router-fixtures
- *(teatro-router)* name what ends the wait for a person
- *(teatro-router)* say when a message for a person is busy or expired
- *(teatro-router)* report an answer while a session is replaced
- *(teatro-router)* say more exactly what limits a question to a person
- *(teatro-router)* drain an edge while its authoriser is asked
- [**breaking**] the postcard codec is a crate of its own, teatro-postcard
- *(teatro-router)* build the context only when the plug is asked
- *(teatro-router)* keep clippy quiet in the border tests
- *(teatro-router)* say what is apart between the borders of a silo
- [**breaking**] what teatro schedules is a reminder
- *(teatro-system)* [**breaking**] TimerApi is SetReminderApi
- *(teatro-macros)* [**breaking**] #[local] is #[silo_only]
- *(teatro-router)* a border refuses attempts
- *(teatro-router,teatro-tonic,teatro-bench)* [**breaking**] directories answer Located
- *(teatro-router)* name Postcard without linking to it
- *(teatro-router)* [**breaking**] ask for SharedRoute instead of naming the ends
- pass since_epoch on in the bindings that wrap Tokio's
- a type that contains itself bounds its own depth; close item 121
- a drain waits for the requests a border has yet to answer; close item 134
- *(teatro-router)* a new route does not end an activation that already runs
- *(teatro-router)* claims and releases carry a number
- an edge is a domain of its own; lane 5 is gone
- *(teatro-conformance)* [**breaking**] the conformance suite has a crate of its own
- where timers fire and how long firings wait; close item 51
- what a drain of the asking silo loses, and whose time to live counts
- calls take no place among in_flight; what ends without an outcome
- *(teatro-router)* a drain waits for the queries that plugs still run
- *(teatro-router)* a list of grants is decided in one place
- *(teatro-router)* what a drain of a border waits for, and for how long
- *(teatro-router)* say what refreshes, plugs and deadlines rely on
- *(teatro-router)* pin that sessions being opened can keep real peers out
- *(teatro-router)* a replaced token cannot reopen its session once the narrower one expired
- *(teatro-router)* turn on token and http by default
- *(teatro-router)* scenarios for an HTTP front-end terminating JWTs
- *(teatro-router)* scenarios for the border's session core

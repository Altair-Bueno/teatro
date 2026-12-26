# Changelog

All notable changes to this project will be documented in this file.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.0.0/),
and this project adheres to [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

## [Unreleased]

## [0.1.0](https://github.com/Altair-Bueno/teatro/releases/tag/teatro-tonic-v0.1.0) - 2026-12-25

### Added

- *(teatro-tonic)* [**breaking**] serve a silo by a handle that counts
- *(teatro-silo)* [**breaking**] let a silo name the flavour of its tasks
- *(silo)* join a cluster with one call and in the head of silo!
- *(teatro-tonic)* send a quick reply in the answer to its call
- *(teatro-silo)* [**breaking**] tell senders that a grain was full
- *(teatro-core)* [**breaking**] say whether a call was refused for want of room
- *(teatro-system)* [**breaking**] let a directory answer every silo that serves a grain
- *(teatro-tonic)* [**breaking**] the trace context travels as `traceparent` metadata
- *(teatro-silo)* [**breaking**] one-way messages to a full grain elsewhere wait here
- *(teatro-silo)* [**breaking**] calls to a full grain elsewhere wait on their caller's silo
- *(teatro-system)* [**breaking**] a call says how long it may wait at a full grain
- *(teatro-silo)* [**breaking**] a firing asks whether it was handled, not for the reply
- *(teatro-system)* [**breaking**] a receipt for a full grain, and how long a caller waits
- [**breaking**] every silo hears of the messages it gave up
- [**breaking**] frames say whether a call without a reply may have run
- [**breaking**] outcomes and handed-back messages tell whether they may have run
- *(teatro-system)* [**breaking**] a renewal names the lease it renewed
- *(teatro-tonic)* serve peers outside from a silo on one thread
- *(teatro-router)* outcomes of `call_into` come back through a border
- *(teatro-tonic)* [**breaking**] serve peers outside the cluster, replies in the answer
- *(teatro)* [**breaking**] calls tell whether they were refused or got no reply
- *(teatro-etcd, teatro-nats)* [**breaking**] draw directory ids from the silo's seed
- *(teatro-tonic, teatro-nats)* [**breaking**] take a listener's incarnation from its seed
- *(teatro-silo)* [**breaking**] mint call ids in the calls grain from the silo's seed
- *(teatro-silo)* [**breaking**] a drain takes a DrainConfig with a window and reports how it ended
- *(teatro-silo)* [**breaking**] hand a fenced activation's leftovers to the silo that took its grain over
- *(teatro-silo)* [**breaking**] drain fenced activations until their claims lapse, and make senders wait out a fence
- *(teatro-system)* [**breaking**] remove `Kind::Delivery` from the wire
- *(teatro-silo)* [**breaking**] serve every grain a silo hosts to other silos, without `expose`
- *(teatro-silo)* [**breaking**] make remote one-way senders wait for room like local ones
- *(teatro-etcd)* [**breaking**] connect to etcd on the silo's binding
- *(teatro-system)* [**breaking**] end a silo's lease with Leave, not a zero Renew
- *(teatro-silo)* [**breaking**] decode requests from other silos into the grain's mailbox
- *(teatro-silo)* [**breaking**] type each route's mailboxes by what its grain takes
- [**breaking**] let a grain implement the lifecycle besides its interface
- *(teatro-macros)* [**breaking**] derive dispatch from the interface only
- [**breaking**] let the engine keep the silo's lease and fence on time
- [**breaking**] carry the trace context of messages across silos
- trace messages, turns and losses with the tracing crate
- *(teatro-system)* [**breaking**] let frames carry the identity of their message
- *(teatro-tonic)* link silos that keep their grains on one thread
- [**breaking**] let links report the frames they could not carry
- [**breaking**] fence silos at once when their directory lease lapsed
- *(teatro-tonic)* report not serving once the silo drains
- *(teatro-tonic)* link silos over gRPC

### Fixed

- *(teatro-tonic)* answer a call before its time to live ends
- *(teatro-silo)* [**breaking**] a word that settles a turn always finds room
- *(teatro-tonic)* a panic in a border's handler on one thread costs its request alone
- *(teatro-silo)* [**breaking**] no request waits behind the outcomes a border answered with
- *(teatro-tonic)* an outcome sent again gives back one place, not two
- [**breaking**] a frame whose task ends unheard may have been taken
- [**breaking**] whoever made a call learns truthfully whether it may have run
- *(teatro-conformance)* the moved suite and numbered claims compile together
- *(teatro-system)* [**breaking**] the activator numbers its claims
- *(teatro-system)* [**breaking**] a release names the claim it gives back
- *(teatro-tonic)* outcomes from a border are not lost
- *(teatro-tonic)* an outcome from a border is from the silo that asked
- *(teatro-tonic)* no border holds up a link, and no peer a server's end
- *(teatro-tonic)* a frame with a very long time to live is sent
- *(teatro-silo)* [**breaking**] the spawner keeps a task the executor has no room for
- *(teatro-tonic)* a frame whose connection broke is not taken for one that never arrived
- *(teatro-tonic)* [**breaking**] take a frame's sender only from a client certificate naming it
- *(teatro-silo)* report one-way messages to a crashed silo as lost
- drop redundant self imports that clippy rejects
- *(teatro-tonic)* redeliver one-way frames that never arrived

### Other

- order the dependencies, and say why dev-dependencies name paths
- [**breaking**] call the silo's handle SiloHandle
- *(teatro-tonic)* start silos by value
- borrow the clients of the tests and benchmarks
- [**breaking**] a handle in place of the leaked silo in the engine
- give each crate a version, changelog and tag of its own
- make twenty crates publishable to crates.io
- [**breaking**] give the Local traits the plain names
- [**breaking**] leave the last users of the Send traits for the Local ones
- *(teatro-tonic)* call the other tally by reference
- *(tonic,turso)* [**breaking**] write each handler of the crates' grains once
- *(tonic,turso)* name the grains of silos written by hand
- *(teatro-tonic)* box the future of the full grain scenario
- *(teatro-tonic)* say from when half a call's time to live counts
- call grains by reference in the pages of tonic, turso and test
- match a refusal with its cause, and give the expiry scenario slack
- *(tonic)* replies cross past any number of offered requests
- *(teatro-tonic)* drain a silo only once the next one is advertised
- *(teatro-tonic)* have the caller learn of one silo before the next joins
- hold every directory and the engine to sets of silos
- *(teatro-silo)* [**breaking**] name a topic's flavour instead of its task
- mend what the review of the crate pages found
- *(teatro-tonic)* lead with two silos and gather how the links behave
- *(teatro)* [**breaking**] show the modules of teatro-core and the macros
- [**breaking**] the postcard codec is a crate of its own, teatro-postcard
- *(teatro-tonic)* silos with a short timeout retry within it
- *(teatro-tonic)* tests that wait for a timeout use a short one
- [**breaking**] what teatro schedules is a reminder
- *(teatro-silo)* [**breaking**] prefer_local is prefer_own_silo
- *(teatro-core)* [**breaking**] call_local is call_on_silo
- *(teatro-macros)* [**breaking**] #[local] is #[silo_only]
- say what the outcome scenarios cover
- *(teatro-tonic)* outcomes of calls on a shared silo name a fence or a drain
- *(teatro-conformance)* losses for a fence and for a drain are told apart
- *(teatro-system)* [**breaking**] a held message's position travels beside its loss
- *(teatro-router,teatro-tonic,teatro-bench)* [**breaking**] directories answer Located
- *(teatro-tonic)* callers move on from a drained silo's stateless grains
- *(teatro-tonic)* [**breaking**] ask for SharedSilo instead of naming the ends
- *(teatro-tonic)* the refusals of a border are pinned
- *(teatro-tonic)* the address a directory keeps is pinned
- *(teatro-tonic)* the bytes silos put on the wire are pinned
- *(teatro-tonic)* calls nobody serves are declined as busy
- *(teatro-tonic)* pinned and pooled grains elsewhere are reached over gRPC
- *(teatro-tonic)* what a peer hears when a codec panics on its frame
- a drain waits for the requests a border has yet to answer; close item 134
- what a drain of the asking silo loses, and whose time to live counts
- *(teatro-tonic)* drains count one-way messages from any silo
- *(teatro-tonic)* acknowledgement tests wait for what they rely on
- *(teatro-tonic)* servers acknowledge only what their silo took
- *(teatro-tonic)* compare grains reached locally and from another silo
- merge the test files of six crates into one binary each
- *(teatro-tonic,teatro-nats)* fill the full grain's mailbox from its own silo
- *(teatro-silo, teatro-tonic, teatro-nats)* call ids count up, and stale replies never answer
- *(teatro-tonic, teatro-nats)* listeners take their incarnation from their seed
- *(teatro-tonic)* frames sent as a silo the client certificate does not name
- *(teatro-tonic,teatro-nats)* a fenced silo's refusal crosses the wire and the call waits
- *(teatro-tonic,teatro-nats)* messages for a silo that cannot be reached wait for its grain to move on
- *(teatro-tonic,teatro-nats)* fenced silos tell over the wire when their claims lapse
- *(teatro-tonic)* calls beyond `pending_calls` are handed back
- send only messages their grains decode to grains on other silos
- poll with the patience of teatro-fixtures instead of pasted loops
- use the postcard codec of teatro-core instead of a pasted copy
- *(teatro-tonic)* [**breaking**] time frames on the silo's binding
- *(teatro-system)* share the frame builders and what a failed send means
- *(teatro-tonic)* cover failed outcomes and commands to a crashed silo
- *(teatro-tonic)* carry every kind of frame across the wire
- *(teatro-tonic)* carry call outcomes and topic items over gRPC
- *(teatro-tonic)* carry time to live and continuations across the wire
- *(teatro-system)* [**breaking**] declare DirectoryApi, LinkApi and IngressApi with the macro
- *(teatro-etcd, teatro-tonic)* serve the test grains through the dispatch derives
- implement the test interfaces by hand
- *(teatro-tonic)* use the teatro macros, routes! and duplicate!
- [**breaking**] read settings from plain config structs
- sort dependencies and share the paths of workspace crates
- format the workspace with nightly rustfmt
- format the workspace

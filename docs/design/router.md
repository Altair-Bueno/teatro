# The router for untrusted peers

How peers outside a domain reach its grains. The built part is the core, the `AuthenticateApi` and `AuthorizeApi` plugs, `TokenAuthenticator`, `CertificateAuthenticator` with the `AttributeTable` it asks, `GrantsFromSubject`, `RulePolicy`, `PermitExported`, cutting a peer off while the border runs (`reauthenticate`), the HTTP front-end, the gRPC border binding, and what an edge needs to be a domain of its own (`Beyond`, `RouteTable`, `Alone`, `LocalBorder`), all in `crates/teatro-router` but `TokenAuthenticator`, which is in `crates/teatro-router-jsonwebtoken`, `CertificateAuthenticator`, which is in `crates/teatro-router-certificate`, the HTTP front-end, which is in `crates/teatro-router-axum`, and the gRPC border binding, which is in `crates/teatro-router-tonic`; the router's crate rustdoc and `RouterConfig` hold the facts. Trusted links bind a frame's sender to the transport: `Senders` in `crates/teatro-tonic`, and the subjects of `crates/teatro-nats` (`wire.rs`).

## Trust and threat model

Trust lives at domain borders. A domain is a cluster whose silos trust each other; an untrusted edge is a domain of its own, and each side reaches the other through a border, with no access to its directory.

Untrusted peers are a compromised edge gateway, a tenant's silo or another operator's cluster, an on-path attacker, and relays (a hub, the NATS server, a persistent channel). A _member_ of a domain can do the following. Behind the router, a peer must be able to do none of it except drop or delay frames.

| A member can                                       | Behind the router                                                      |
| -------------------------------------------------- | ---------------------------------------------------------------------- |
| call every hosted interface                        | closed: `Exports` and default deny                                     |
| aim replies through `Frame::peer`                  | closed: the router proxies as a client of its own                      |
| forge outcomes                                     | closed: not taken from outside                                         |
| answer a call id it has seen                       | closed: ids are minted by the border silo                              |
| claim or fence other edges' grains, forge presence | closed: no directory access; each side routes by its own configuration |
| name any sender on a link                          | narrowed by the link bindings; the tonic binding covers the host only  |
| replay frames                                      | closed: the router refuses transports that do not prevent it           |

## Constraints and reasons

- **Among members the holes above stay open, by design.** The ignored scenarios naming "router lane 2" pin them there, and so does the ignored `replayed_frames_run_once` of the conformance suite; the router closes them at the border. Checking every member frame would tax the trusted path. Unguessable ids and continuation nonces are possible later hardening. Peers that are members today stay members until they become a domain of their own.
- **Remote grains cannot fully "feel local" across a trust boundary.** An untrusted host can lie in replies, run two activations, ignore a fence or drop messages. Names, failure shapes and who answered can be made local; correct behaviour stays the host's promise, raised only by attestation.
- **Replies cannot be restricted to the silo called inside a domain.** Forwarding and hand-overs make honest replies arrive from silos the caller never called. Only the router, which sees every outside call, can enforce this.
- **Proxying rather than signed replies or capabilities in frames.** Routing answers back through forwarders breaks once a forwarder has drained, capabilities in `Frame` change the trusted wire, and signing each reply is costly.
- **No "runs exactly once".** A peer sending again is a send, and the engine itself re-sends frames under their original call id when it forwards or hands over. Replay protection can only stop third parties, so its counter travels in what the border binding puts around a frame, never in `Header`.
- **NATS does not stamp the publisher**, so the sender is in the subject, and only per-user publish and subscribe permissions make that binding real ([NATS authorization](https://docs.nats.io/running-a-nats-service/configuration/securing_nats/authorization)).
- **Identity is not `Peer`.** A `Peer` changes with each start; the identity of a subject must not.
- **Sessions are sharded pinned grains**, not one grain per connection, which would be a fourth kind.
- **Attestation and registry lookups are never per message**, and authentication is per session, per refresh and per `RouterConfig::reauthenticate_every`.
- **The router never carries grain state, and no ledger belongs in it.** History belongs in a journal grain.

## Steps that wait

Each is an item of [backlog.md](../backlog.md), which names the need that starts it. Test first, with hostile scenarios failing before each step. Names not in the code are proposed.

- **Lane 7: federation, router to router** (item 93): the router advertises imported interfaces in its own directory. This needs the border silo to serve calls for interfaces it only reaches remotely, which the ingress refuses; any such hook must be open to every grain. It also has to carry the hops and the time to live across: a border sends each message anew, so one between two domains that route a grain to each other goes round for ever today. Hub calls come back this way. A rented worker pool is imported so that rented silos reach nothing but answers. Done when an unexported interface answers `NoReply` and a forged `peer` is stripped.
- **Lane 8b: the other bindings** (item 94): `SvidAuthenticator` with federated trust bundles ([SPIFFE](https://spiffe.io/)), a NATS border binding, and Noise or embedded TLS on embassy with the static key vouched for by the transport. Where the transport does not stop replays, a binding reports `Credentials::replay_protected` only if it keeps a sliding window of counters per session, each checked once authenticated, as in [WireGuard](https://www.wireguard.com/protocol/). Datagrams need one, and so does NATS: TLS to a relay does not stop the relay itself from replaying, so there the counter must be authenticated end to end, or the binding reports `false`, unless the operator trusts the server to vouch for its users, as [auth.md](auth.md) has it for MQTT brokers. Without clocks, the epoch is the receiver's handshake nonce, and devices keep a flash counter, reserving blocks per write. Done when a certificate from an unfederated trust domain, another user's subject, a replayed Noise datagram and a frame the NATS server replays are refused, and datagrams reordered inside the window are accepted.
- **Lane 9: attestation and registry plugs** (item 95; RATS; evidence arrives at connect, appraisal goes into the decision `Context`). Defaults answer "not provided", and a policy requiring one then denies. Done when a bad or stale appraisal is denied.
- **Lane 10: provenance plug** (item 96), for relayed or stored frames: origin signature over the header (minus `hops`, `ttl`, `trace`), key, payload digest and target domain, with the origin's TTL signed on its own, since `ttl` shrinks on the way: a router refuses a frame whose TTL exceeds it. It is countersigned by each router, with signed per-origin counters; signing is a `SiloOnly` capability. Direct sessions never sign. Done when a relay replaying a stored frame or extending its TTL is refused.
- **Lane 11: migration across a boundary** (item 97): the destination's router claims the grain in its own directory after `Action::Claim`, and a lapsed session releases it. State moves through a store both sides reach, or a sealed hand-over store with a monotonic version against rollback; the claim epoch travels with the credential. The source may keep a stale activation for its own callers. Done when a claim outside the policy and a late write after the grain returned are refused.

## Prior art for the unbuilt steps

[Akka remote security](https://doc.akka.io/libraries/akka-core/2.9/remote-security.html): its deny-list of message kinds is insufficient alone, hence default deny. NATS account imports and exports (federation).

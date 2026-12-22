# The router for untrusted peers

How peers outside a domain reach its grains. The built part is the core, the `AuthenticateApi` and `AuthorizeApi` plugs, `TokenAuthenticator`, `GrantsFromSubject` and the HTTP front-end, all in `crates/teatro-router`; its crate rustdoc and `RouterConfig` hold the facts. Trusted links bind a frame's sender to the transport: `Senders` in `crates/teatro-tonic`, and the subjects of `crates/teatro-nats` (`wire.rs`).

## Trust and threat model

Trust lives at domain borders. A domain is a cluster whose silos trust each other; untrusted edges attach through the router and have no directory access.

Untrusted peers are a compromised edge gateway, a tenant's silo or another operator's cluster, an on-path attacker, and relays (a hub, the NATS server, a persistent channel). A _member_ of a domain can do the following. Behind the router, a peer must be able to do none of it except drop or delay frames.

| A member can                                       | Behind the router                                                     |
| -------------------------------------------------- | --------------------------------------------------------------------- |
| call every hosted interface                        | closed: `Exports` and default deny                                    |
| aim replies through `Frame::peer`                  | closed: the router proxies as a client of its own                     |
| forge outcomes                                     | closed: not taken from outside                                        |
| answer a call id it has seen                       | closed: ids are minted by the border silo                             |
| claim or fence other edges' grains, forge presence | a peer has no directory access; attached peers are not built          |
| name any sender on a link                          | narrowed by the link bindings; the tonic binding covers the host only |
| replay frames                                      | **open**: no replay window                                            |

## Constraints and reasons

- **Among members the holes above stay open, by design.** The ignored scenarios naming "router lane 2" pin them there; the router closes them at the border. Checking every member frame would tax the trusted path. Unguessable ids and continuation nonces are possible later hardening. Peers that are members today stay members until they are attached through a border.
- **Remote grains cannot fully "feel local" across a trust boundary.** An untrusted host can lie in replies, run two activations, ignore a fence or drop messages. Names, failure shapes and who answered can be made local; correct behaviour stays the host's promise, raised only by attestation.
- **Replies cannot be restricted to the silo called inside a domain.** Forwarding and hand-overs make honest replies arrive from silos the caller never called. Only the router, which sees every outside call, can enforce this.
- **Proxying rather than signed replies or capabilities in frames.** Routing answers back through forwarders breaks once a forwarder has drained, capabilities in `Frame` change the trusted wire, and signing each reply is costly.
- **No "runs exactly once".** A peer sending again is a send, and the engine itself re-sends frames under their original call id when it forwards or hands over. Replay protection can only stop third parties, so its counter must travel in a border envelope, never in `Header`.
- **NATS does not stamp the publisher**, so the sender is in the subject, and only per-user publish and subscribe permissions make that binding real ([NATS authorization](https://docs.nats.io/running-a-nats-service/configuration/securing_nats/authorization)).
- **Identity is not `Peer`.** A `Peer` changes with each start; the identity of a subject must not.
- **Sessions are sharded pinned grains**, not one grain per connection, which would be a fourth kind.
- **Attestation and registry lookups are never per message**, and authentication is per session and refresh.
- **The router never carries grain state, and no ledger belongs in it.** History belongs in a journal grain.

## Left to build, in order

Test first, with hostile scenarios failing before each fix. Names not in the code are proposed.

1. **A bound for sessions still being authenticated**, separate from `sessions_per_shard`. Done when the ignored test `sessions_being_opened_do_not_keep_others_out` passes.
2. **Lane 3: `TransportAuthenticator` over tonic mTLS, and `RulePolicy`** (ABAC rules in a `bon` config: match attributes, grant message and action, give a `KeyRule`). The authenticator derives identity from the certificate (URI SAN, which covers operator-issued SPIFFE IDs) and attributes from a static table. `Exports` still bounds every decision. Done when: credentials the transport did not verify are refused; a key outside `EqualsAttribute(device)` is denied; an overlong identity is refused; an expired certificate with no refresh closes the session after the grace.
3. **Lane 4: replay window**, only where the binding reports `Credentials::replay_protected: false`: a counter per session in a `BorderEnvelope` (own golden file) with a sliding window checked after authentication, as in [WireGuard](https://www.wireguard.com/protocol/). Without clocks, the epoch is the receiver's handshake nonce; devices keep a flash counter, reserving blocks per write. A router refuses a frame whose TTL exceeds its signed origin TTL. Plain unauthenticated links are refused as borders unless they use tokens plus this window. Done when a frame replayed over a link without protection runs once and reordering inside the window is accepted. The ignored `replayed_frames_run_once` also replays bearer tokens, which report the transport as protected; it needs either that declaration changed or a different answer for tokens.
4. **Lane 5: attached peers**: they talk only to their router through a static directory, and name at connect the keys they host. The router asks `Action::Host` for each and advertises only those granted, under its own silo's lease; presence comes from authenticated open and close. Done when claiming another edge's device, fencing it or forging `Joined` fails, and edges are out of the cluster directory.
5. **Lane 6: revocation and attribute changes**: `SubjectChanged` and `Revoked` on a router topic, and `reauthorize_every` as the guarantee, since the topic is best effort. Done when a revoked identity is cut off mid-session (pending calls answer `NoReply`, advertisements withdrawn) and a lowered attribute takes effect within the bound.
6. **Lane 7: federation, router to router**: the router advertises imported interfaces in its own directory. This needs the border silo to serve calls for interfaces it only reaches remotely, which the ingress refuses; any such hook must be open to every grain. Hub calls come back this way. A rented worker pool is imported so that rented silos reach nothing but answers. Done when an unexported interface answers `NoReply` and a forged `peer` is stripped.
7. **Lane 8b: `SvidAuthenticator` with federated trust bundles** ([SPIFFE](https://spiffe.io/)), a NATS border binding, and Noise or embedded TLS on embassy with the static key as transport-verified. Done when a certificate from an unfederated trust domain, another user's subject and a replayed Noise datagram are refused.
8. **Lane 9: attestation and registry plugs** (RATS; evidence arrives at connect, appraisal goes into the decision `Context`). Defaults answer "not provided", and a policy requiring one then denies. Done when a bad or stale appraisal is denied.
9. **Lane 10: provenance plug**, for relayed or stored frames: origin signature over the header (minus `hops`, `ttl`, `trace`), key, payload digest and target domain, countersigned by each router, with signed per-origin counters; signing is a `SiloOnly` capability. Direct sessions never sign. Done when a relay replaying a stored frame or extending its TTL is refused.
10. **Lane 11: migration across a boundary**: the destination's router claims the grain in its own directory after `Action::Claim`, and a lapsed session releases it. State moves through a store both sides reach, or a sealed hand-over store with a monotonic version against rollback; the claim epoch travels with the credential. The source may keep a stale activation for its own callers. Done when a claim outside the policy and a late write after the grain returned are refused.

Also unbuilt and unscheduled: a border silo drain that stops admitting and waits out pending calls before closing.

## Prior art for the unbuilt steps

[Zenoh access control](https://zenoh.io/docs/manual/access-control/) (transport attributes against per-key rules, step 2). [Akka remote security](https://doc.akka.io/libraries/akka-core/2.9/remote-security.html): its deny-list of message kinds is insufficient alone, hence default deny. NATS account imports and exports (step 6).

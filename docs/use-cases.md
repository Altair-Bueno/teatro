# Use cases for attested grains across the cloud-to-things continuum

Research lane, 2026-12-21, on `sweep` @ 04b48cd. Read-only: nothing was built, run or measured. **V** means checked in the code, **W** means taken from a web source (linked), **E** means my estimate.

---

## 1. Framing: five things "attestation" can mean

The idea mixes five different guarantees. Each use case below needs a different subset of them, and each has a different cheapest mechanism.

|                                       | Question                                                                   | Needs                                                                                                                                                                                                                                                                                                                           | Ledger needed? |
| ------------------------------------- | -------------------------------------------------------------------------- | ------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- | -------------- |
| (a) **Peer identity**                 | Who is this silo or device?                                                | Asymmetric keys and certificates: mTLS, NATS nkeys, SPIFFE IDs. A key in plain flash is enough for low assurance.                                                                                                                                                                                                               | No             |
| (b) **Platform integrity**            | What code and configuration is it running?                                 | A hardware root of trust: TPM measured boot, DICE on microcontrollers, a TEE quote (SGX/TDX, SEV-SNP, Arm CCA). Software alone cannot vouch for itself.                                                                                                                                                                         | No             |
| (c) **Message and result provenance** | Who said or computed this, and was it changed on the way?                  | Signatures, which are plain asymmetric crypto. Pick the signing key by the assurance you need: a key in a TEE or secure element makes "this enclave computed it" mean something. Hop countersignatures give a chain.                                                                                                            | No             |
| (d) **Shared ordered history**        | What happened, in what order, such that no single operator can rewrite it? | If one party may run the log and the others only need to _detect_ tampering, a transparency log (Merkle tree, signed tree heads, gossip between auditors) is enough. A blockchain or BFT ledger is justified only when several parties must _write_, none may run the log alone, and they need agreement rather than detection. | Sometimes      |
| (e) **Authorisation**                 | What may this peer call?                                                   | A policy keyed by (a), and optionally by (b) ("only attested firmware may call `Valve::open`"). Capabilities or verifiable credentials carry it between domains.                                                                                                                                                                | No             |

Plainly: asymmetric cryptography alone covers (a), (c) and (e), and the evidence format of (b). A hardware root of trust is needed for (b), and wherever key extraction must be ruled out. A transparency log covers most of (d). A blockchain is the right tool only for (d) with several mutually distrustful writers and no acceptable operator. It is the wrong tool:

- per message, where throughput, latency and cost rule it out;
- for private data, since it publishes, or at least replicates, to every member;
- for offline devices, which cannot reach consensus;
- wherever losing a key must be recoverable, since a ledger has no help desk.

Most "blockchain for IoT" designs, looked at closely, need (a)+(c)+(d) with one operator, which a log does better.

---

## 2. Prior art (current status checked on the web where stated)

| Work                                                                                                                                                                                           | What it solves                                                                                                                                                                                                                                                                                                                                                             | What teatro could borrow or integrate                                                                                                                                                                            |
| ---------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- | -------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- | ---------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| [IETF RATS architecture, RFC 9334](https://www.rfc-editor.org/rfc/rfc9334)                                                                                                                     | The roles: the **attester** produces evidence; the **verifier** appraises it against endorsements (from **endorsers**, such as the chip vendor) and reference values; the **relying party** acts on the attestation result. It defines a passport model (the attester carries its result) and a background-check model (the relying party asks the verifier).              | Use its vocabulary and roles one-to-one as grains: `Attester` pinned on the device, `Verifier` as a grain in the cloud, the router as relying party. Passport fits intermittent devices.                         |
| [EAT, RFC 9711](https://www.rfc-editor.org/rfc/rfc9711) (W: Proposed Standard, April 2025)                                                                                                     | A CBOR or JSON token format for attestation claims, with nested submodules for composite devices.                                                                                                                                                                                                                                                                          | The evidence format a silo presents at join. CBOR fits embassy.                                                                                                                                                  |
| DICE ([TCG](https://trustedcomputinggroup.org/work-groups/dice-architectures/)) and TPM 2.0                                                                                                    | DICE derives a per-boot identity from the device secret and a hash of each firmware layer on small MCUs. A TPM gives measured boot and quotes on gateways and servers.                                                                                                                                                                                                     | DICE is the realistic root for embassy-class silos; TPM for gateways. Integrate, don't build.                                                                                                                    |
| TEEs: Intel SGX/TDX, AMD SEV-SNP, Arm CCA, TrustZone                                                                                                                                           | Isolated execution, with a quote signed by the vendor's chain.                                                                                                                                                                                                                                                                                                             | A silo, or a pinned `Signer`, inside a TEE. Verifying a quote is a library call plus collateral (vendor certificates, revocation lists).                                                                         |
| [SPIFFE/SPIRE](https://spiffe.io/)                                                                                                                                                             | Workload identity: short-lived X.509 or JWT SVIDs, issued after node attestation (TPM, cloud metadata) and workload attestation. Federation across trust domains.                                                                                                                                                                                                          | Make the silo identity a SPIFFE ID; the trust domain maps to a teatro trust domain. Reuse SPIRE's attestors instead of writing join attestation.                                                                 |
| [Sigstore/Rekor](https://blog.sigstore.dev/rekor-v2-ga/), [in-toto](https://in-toto.io/), IETF SCITT ([WG](https://datatracker.ietf.org/group/scitt/))                                         | Transparency logs for signed statements about artefacts. W: Rekor v2 (tile-based) reached GA in Oct 2025, but the public default log stayed on v1 per a later Sigstore post. W: the SCITT architecture is past IESG approval; I could not confirm its RFC number.                                                                                                          | A log of signed statements with inclusion receipts is exactly the "audit trail" shape. SCITT's statement-and-receipt model fits grain-turn audit.                                                                |
| W3C Verifiable Credentials 2.0 / DIDs                                                                                                                                                          | Portable signed claims about a subject, issuer chosen by the verifier's trust list.                                                                                                                                                                                                                                                                                        | Carry authorisation across companies (use case 3), not inside a cluster. DIDs only if no PKI is acceptable.                                                                                                      |
| Verifiable computation                                                                                                                                                                         | Re-execution and quorum; optimistic fraud proofs ([Arbitrum](https://www.usenix.org/conference/usenixsecurity18/presentation/kalodner), [TrueBit](https://arxiv.org/abs/1908.04756)); zero-knowledge proofs.                                                                                                                                                               | Quorum and re-execution map directly onto stateless workers. A TEE quote is the cheap alternative. ZK is impractical for general grain code today (E: prover cost is orders of magnitude above the computation). |
| Orleans ([MSR-TR-2014-41](https://www.microsoft.com/en-us/research/publication/orleans-distributed-virtual-actors-for-programmability-and-scalability/))                                       | The virtual actor model teatro follows. Silos trust each other; security is the deployment's job (TLS between silos).                                                                                                                                                                                                                                                      | Confirms that trust-aware placement is not part of the model.                                                                                                                                                    |
| Akka/Pekko edge, Dapr actors, Ray                                                                                                                                                              | Akka Edge projects events between cloud and edge over gRPC; Dapr uses mTLS through its Sentry CA and per-app access-control lists; Ray assumes one trusted cluster.                                                                                                                                                                                                        | Dapr's per-app ACLs are the nearest existing "per-peer, per-interface admission".                                                                                                                                |
| wasmCloud                                                                                                                                                                                      | Hosts in a "lattice" over NATS; components carry embedded signed claims (ed25519 nkeys); invocations between hosts can be signed with a cluster key ([CNCF self-assessment](https://tag-security.cncf.io/community/assessments/projects/wasmcloud/self-assessment/), [ADR 0005](https://wasmcloud.github.io/adr/0005-security-nkeys.html)). Version details not confirmed. | The closest product to the idea: signed code, signed invocations, NATS. Worth studying before designing teatro's version.                                                                                        |
| Wasm component signing ([wasm-signatures](https://github.com/WebAssembly/wasm-signatures), Sigstore for OCI)                                                                                   | Signing a module's bytes.                                                                                                                                                                                                                                                                                                                                                  | Relevant only if grains ship as wasm.                                                                                                                                                                            |
| Compute markets (Golem, iExec, Akash)                                                                                                                                                          | Selling compute to strangers. iExec relies on TEEs; Akash on reputation and leases.                                                                                                                                                                                                                                                                                        | Evidence that untrusted third-party compute needs a TEE or re-execution; payment rails are out of scope.                                                                                                         |
| Hyperledger Fabric                                                                                                                                                                             | Permissioned ledger: endorse, order, validate. W: [Androulaki et al., EuroSys 2018](https://arxiv.org/abs/1801.10228) report >3,500 tx/s with sub-second latency.                                                                                                                                                                                                          | Counterpoint: Fabric's endorsement policy ("N of these orgs must sign") is the useful idea, and it needs no chain.                                                                                               |
| EBSI (EU)                                                                                                                                                                                      | Public-sector ledger for credential registries (issuer trust lists).                                                                                                                                                                                                                                                                                                       | Only as a trust-list source for verifiable credentials.                                                                                                                                                          |
| Data spaces: Gaia-X, IDSA, [Eclipse Dataspace Protocol](https://projects.eclipse.org/projects/technology.dataspace-protocol-base) (W: 1.0 released 2025) and the Decentralized Claims Protocol | Contract negotiation and usage policy between companies; identities as VCs. Control plane only: data moves elsewhere.                                                                                                                                                                                                                                                      | If use case 3 is targeted, speak DSP at the boundary instead of inventing a contract protocol; a teatro cluster becomes a data plane.                                                                            |

---

## 2b. State of the art in the literature

**Method.** I ran general web searches with generic terms and confirmed each citation below by opening its arXiv or publisher page or resolving its DOI through Crossref; anything I could not confirm is left out. Pages that refused automated access: Springer, IACR ePrint, UCL Discovery, DBLP, HAL, the Málaga repository and TU Delft. For those, Crossref metadata is the confirmation. This is a sample, not a systematic review.

**(i) Actors across the continuum.**

- Persson and Angelsmark, _Calvin – Merging Cloud and IoT_, ANT 2015, Procedia CS, [doi:10.1016/j.procs.2015.05.059](https://doi.org/10.1016/j.procs.2015.05.059). An actor and dataflow runtime from cloud to devices, where actors migrate to a runtime that meets their requirements. The same pattern as teatro's placement and migration, with no trust model: the nearest ancestor.
- Hetzel, Kärkkäinen and Ott, _µActor: Stateful Serverless at the Edge_, MobileServerless '21, [doi:10.1145/3469263.3470828](https://doi.org/10.1145/3469263.3470828). Stateful actors across the edge-cloud continuum, down to microcontrollers that cannot run containers. The same tier span as embassy silos.
- Marcelino, Shahhoud and Nastic, _GoldFish_, IoT 2024, [arXiv:2412.02867](https://arxiv.org/abs/2412.02867). WebAssembly serverless actors with short-term state, compared against OpenFaaS and Spin.
- Near: Villari et al., _Osmotic Computing_, IEEE Cloud Computing 2016, [doi:10.1109/MCC.2016.124](https://doi.org/10.1109/MCC.2016.124). Microservices that move between edge and cloud as conditions change.
- **ERTIS (Málaga).**
  - Carnero et al., _Managing and Deploying Distributed and Deep Neural Models Through Kafka-ML in the Cloud-to-Things Continuum_, IEEE Access 2021, [doi:10.1109/ACCESS.2021.3110291](https://doi.org/10.1109/ACCESS.2021.3110291). It places early-exit DNN stages across cloud, fog and edge over data streams, and measures them against cloud-only deployment.
  - Reyna et al., _On blockchain and its integration with IoT_, FGCS 2018, [doi:10.1016/j.future.2018.05.046](https://doi.org/10.1016/j.future.2018.05.046). It analyses integration topologies and evaluates blockchain nodes on IoT devices.
  - How the idea differs: Kafka-ML is about where pipeline stages run, not about trust. The 2018 paper makes the ledger the integration point, whereas this document makes attested identity the integration point and the ledger the exception. It is useful background on running ledger nodes on devices.

**(ii) Attestation and verifiable execution.**

- Ambrosin et al., _Collective Remote Attestation at the IoT Scale_, IEEE COMST 2020, [doi:10.1109/COMST.2020.3008879](https://doi.org/10.1109/COMST.2020.3008879). A survey of swarm attestation; a building block for fleet-scale join attestation (UC1).
- Scopelliti et al., _End-to-End Security for Distributed Event-Driven Enclave Applications on Heterogeneous TEEs_, ACM TOPS 2023, [arXiv:2206.01041](https://arxiv.org/abs/2206.01041), the "Authentic Execution" line of work.
  - What it is: event-driven modules across SGX, TrustZone and Sancus (an embedded MSP430-based design), connected over attested, authenticated channels, so that every output follows from the source code and an authentic input trace.
  - **The closest prior work found.** It has no virtual actors, directory, placement or migration.
- Sartakov et al., _EActors_, Middleware 2018, [doi:10.1145/3274808.3274823](https://doi.org/10.1145/3274808.3274823). Actors as the programming model for SGX enclaves, with lock-free messaging within and across enclaves; a building block for "a grain placed in a TEE".
- Kumar et al., _Fides_, ASIA CCS 2024, [doi:10.1145/3634737.3657015](https://doi.org/10.1145/3634737.3657015). It checks outsourced ML results with a small verifier inside a TEE: the "cheap verifier grain" of UC4.

**(iii) Ledgers, and the critique.**

- Wüst and Gervais, _Do you need a Blockchain?_, CVCBT 2018, [doi:10.1109/CVCBT.2018.00011](https://doi.org/10.1109/CVCBT.2018.00011). A decision procedure. If there is no shared writable state, or a trusted third party is available, there is no need for a blockchain. The verdicts in section 3 apply it.
- Kalodner et al., _Arbitrum_, USENIX Security 2018 ([page](https://www.usenix.org/conference/usenixsecurity18/presentation/kalodner)). Off-chain execution with on-chain disputes: the optimistic pattern and its challenge-period latency.

**(iv) Trust-bound placement and migration.**

- Forti, Ferrari and Brogi, _Secure Cloud-Edge Deployments, with Trust_, FGCS 2020, [doi:10.1016/j.future.2019.08.020](https://doi.org/10.1016/j.future.2019.08.020) (SecFog). Declarative, probabilistic choice of deployments from the declared security capabilities of nodes and the trust between providers. Trust-bound placement, but at deploy time and without verified evidence.
- Alder et al., _Migrating SGX Enclaves with Persistent State_, DSN 2018, [arXiv:1803.11021](https://arxiv.org/abs/1803.11021). It migrates sealed data and monotonic counters through a migration enclave on each side: what must travel with a migrating grain (UC5).
- Vasileaidis et al., _Reinforcing Secure Live Migration through Verifiable State Management_, preprint 2025, [arXiv:2509.05150](https://arxiv.org/abs/2509.05150) (TALOS). TEE migration that guards against rollback and cloning.

**Gap analysis.**

- I found nothing that combines:
  - a virtual-actor runtime, where location is a directory claim with leases and fencing;
  - one model from microcontrollers to cloud;
  - per-peer admission keyed on attested identity;
  - placement and migration that consult that evidence.
- The pieces exist separately: actors across tiers (Calvin, µActor), attested messaging across heterogeneous TEEs (Authentic Execution), trust-aware deployment (SecFog) and secure TEE migration (Alder, TALOS). Products such as wasmCloud, Dapr and SPIRE cover parts of it without papers.
- **Confidence: medium.** The sample is small, and I searched no paywalled full text.
- What looks novel is **binding virtual-actor claims, fencing and migration to attested identities**. Attestation, signing and ledgers on their own are not.

---

## 3. Use cases

### Shared cost table

These numbers decide what may be checked per message.

| Operation                                       | Server CPU                                                                                      | Cortex-M4 class                                                                                                                                    | Source                                                                                                                                                                                                                                                        |
| ----------------------------------------------- | ----------------------------------------------------------------------------------------------- | -------------------------------------------------------------------------------------------------------------------------------------------------- | ------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| Ed25519 sign                                    | ~14–15 µs                                                                                       | ~240k cycles: E ~4 ms at 64 MHz                                                                                                                    | W [ed25519-dalek docs](https://docs.rs/crate/ed25519-dalek/latest) (i7-10700K); W [FAU Cortex-M4 paper](https://www.fau.edu/engineering/fau-rings/publications/efficient-and-side-channel-resistant-ed25519-on-arm-cortex-m4); the ms figure is my arithmetic |
| Ed25519 verify                                  | ~26–40 µs; batch ~15–19 µs each                                                                 | ~720k cycles: E ~11 ms at 64 MHz                                                                                                                   | same                                                                                                                                                                                                                                                          |
| ECDSA P-256 verify, software                    | tens of µs (E)                                                                                  | W: hundreds of ms in [p256-m's own benchmark](https://github.com/mpg/p256-m) of a size-optimised library; far less with a hardware accelerator (E) |                                                                                                                                                                                                                                                               |
| AEAD on a session (mTLS, Noise) per small frame | ~1 µs (E)                                                                                       | tens of µs, or faster with AES hardware (E)                                                                                                        |                                                                                                                                                                                                                                                               |
| TEE quote or TPM quote verification             | E: milliseconds of CPU, plus fetching vendor collateral (network round trips, cacheable)        | n/a (verify in the cloud)                                                                                                                          |                                                                                                                                                                                                                                                               |
| Transparency log append                         | E: about a second (batched signed tree head); an inclusion proof verifies in µs (log₂ n hashes) | proof verifiable on the device                                                                                                                     |                                                                                                                                                                                                                                                               |
| Permissioned ledger commit                      | W: sub-second at >3,500 tx/s (Fabric, popular configurations)                                   | n/a                                                                                                                                                | [Androulaki et al., EuroSys 2018](https://arxiv.org/abs/1801.10228)                                                                                                                                                                                           |
| Public chain finality (Ethereum)                | W: ~12.8–15 min                                                                                 | n/a                                                                                                                                                | [ethereum.org](https://ethereum.org/roadmap/single-slot-finality)                                                                                                                                                                                             |
| **teatro today, for scale**                     | call on the silo 2.2 µs; kit link 11.7 µs; gRPC call with reply 74–88 µs                        |                                                                                                                                                    | as the backlog recorded them on 2026-12-21, not measured again                                                                                                                                                                                                |

**Consequence.** A per-message Ed25519 signature and verification costs about 40–55 µs. That is 25× a call on the silo and +50–70% on a gRPC call. On a microcontroller, verification caps it at tens of messages per second. So inside a cluster: **identity per session (mTLS or Noise), signatures per message only where provenance must outlive the session** (results, audit, multi-hop), and quotes per join or per epoch.

---

### UC1. Building-automation fleet: cloud, site gateways, controllers

**Story.**

- An operator runs cloud silos.
- Each building has a gateway silo (Linux, TPM) and a dozen embassy controllers on a field bus.
- A building owner lets the operator control the units, but a compromised gateway must not command other buildings or forge their readings.
- `examples/cloud-to-things` has this shape, with each gateway a domain of its own known by its certificate, and without attestation or a bus.

```
 [cloud silos, operator] ──mTLS──► [gateway silo, site A] ──bus──► [MCU silos]
        ▲  trust: operator CA          trust: TPM + operator-issued cert   DICE
        └──mTLS── [gateway silo, site B]      (A must not reach B's grains)
```

**Attestation.**

- At join, each gateway presents a TPM quote and a device certificate. A cloud `Verifier` appraises them and issues a short-lived silo identity (an SVID); the router then admits per session.
- Controllers present DICE evidence to their gateway once per boot.
- Commands carry no per-message signature; the mTLS session proves the peer.

**teatro mapping.**

- `Device`, `Sensor` placed `NextTo` their bus capability. `Installation` is virtual in the cloud.
- New grains:
  - `Verifier`, virtual or stateless in the cloud;
  - `Attester`, pinned on each gateway (TPM);
  - `Policy`, a stateless worker on every silo, fed by a topic of revocations.
- Directory claims for `DeviceApi` keyed by site: a claim must be bound to the claimant's identity, as a claim key carries no owner. A gateway behind the router claims nothing.

**Missing today (V).**

- Frames carry no sender. Every hosted grain that may live elsewhere is served to every peer (`Serves`, cluster.rs:59).
- A connected peer controls three header-adjacent fields that the ingress trusts, all checked by reading:
  - `Frame::peer`: the answer to a `Call` goes to `frame.peer` when it is set, else to the sender (ingress.rs:489, 494), so replies can be aimed at a third silo.
  - `Kind::Moved`: it is accepted from any sender, and the named holder goes into the relocation cache (ingress.rs:1068–1072). Narrowed on 2026-12-21: a notice now counts only when it comes from the silo this one knows to hold the grain. The tonic link still takes the sender's name from the message body, so there this closes fully only once it is bound to an authenticated session. On NATS the subject names the sender, and the server's permissions can bind that to a user.
  - `continuation`, and `Kind::Outcome` frames: they make the receiver deliver an outcome to whichever grain and outcome message they name, provided the grain's interface decodes that outcome (ingress.rs:495, 517–523, 1052–1053). That is a forged reply into a waiting `CallInto`.
- Not checked: whether the calls grain matches `Reply(id)` against the peer it called.

**Cost.** Per join, a quote verification (ms). Per message, AEAD only (~1 µs). No change to the per-call budget.

**Threats.**

- Attacker controls one gateway, its keys and its etcd credentials.
- Must hold: it cannot claim, call or fence anything outside its site; its forged readings are confined to its own devices.
- Out of scope: physical attacks on the controllers' bus.

**Extension: attested rollout.**

- A gateway joins only if its measured silo build matches a release statement in a transparency log (Sigstore or SCITT).
- The router admits interface _versions_ by policy, rather than trusting the header's `version`.
- The golden fingerprints of 04b48cd become the verifier's reference values.

**Verdict.** Asymmetric crypto plus TPM/DICE. No ledger is needed; a transparency log is needed only for the releases. Each site can be a domain of its own behind the router, as the example's edges are.

### UC2. Energy flexibility across companies: a shared ledger that is justified

**Story.**

- Several aggregators, a grid operator and a regulator settle flexibility events: "site X reduced load by 40 kW for 15 minutes when asked".
- Each party runs its own silos; none accepts another's database as the record of who delivered what.
- Payment disputes are adjudicated later.

```
 [aggregator A cluster]   [aggregator B cluster]   [grid operator]   [regulator]
        │ signed meter attestations, bids, activations │
        └──────────────► shared BFT ledger (one node per party) ◄──────┘
```

**Attestation.**

- Meters (DICE or secure element) sign each 15-minute reading.
- The aggregator's `Settlement` grain countersigns and submits to the ledger.
- The other parties verify both signatures when the entry is ordered.
- Join-time identity is per company (verifiable credentials, possibly via a data-space trust list).

**teatro mapping.**

- `Meter` is pinned with a `Signer` capability (a secure element).
- `Settlement` is virtual per site and period.
- `Ledger` is a pinned client grain, one per silo, which submits and watches; a reminder drives period closes.
- Each company is its own cluster. The ledger is the only shared medium, so no silo of A ever calls a silo of B. This is the key design point: the router is not crossed at all.

**Missing today.** A `Ledger` integration (backlog item 28). A `Signer` grain on embedded. No engine change.

**Cost.**

- One signature per meter per period (ms on the MCU, negligible).
- Ledger commit in seconds: fine for 15-minute settlement, impossible per message.

**Threats.**

- Attacker: one company, including its operator, inflating delivered flexibility.
- Must hold: no single party can rewrite or reorder the record, and meter readings cannot be forged without the meter key.
- Out of scope: a meter physically bypassed (a metrology problem).

**Verdict.** A blockchain (permissioned BFT) is justified: several writers, no acceptable operator, and adjudication needs agreement on order. A transparency log run by the regulator would also do, if all parties accept the regulator as operator. Ask that question first.

### UC3. Supplier data shared with a customer: signatures suffice, no ledger

**Story.**

- A component maker's line, running teatro silos on premises, produces test reports for each part.
- A customer's quality system pulls them, and must be able to show months later that a report came from that line's tester and was not edited.

**Attestation.**

- The tester's `Signer` grain signs each report at creation; the key is in a TPM or HSM on the line gateway.
- The customer's `Verifier` checks the signature against the supplier's certificate, plus a timestamp from an RFC 3161 TSA or a transparency-log receipt.
- Cross-company access goes through DSP or a narrow API, not a shared cluster.

**teatro mapping.**

- `TestReport` is virtual (stored).
- `Signer` is pinned `SiloOnly` on the gateway. `Verifier` is a stateless worker on the customer side.
- Exposing reports is an ordinary client call through a gateway.

**Missing today.** Nothing in the engine; a signer capability crate.

**Cost.** One signature per report (µs on the gateway), one verification per read.

**Threats.**

- Attacker: the customer's network path, or an insider editing stored reports.
- Must hold: an edit is detectable.
- Out of scope: a supplier lying at the source with a genuine key, which needs a hardware-measured tester (UC1 machinery) or audits.

**Verdict.** Asymmetric crypto plus a trusted timestamp. A ledger adds nothing that a signed, timestamped document lacks. The supplier is the only writer, and the customer only needs non-repudiation.

### UC4. Outsourced computation on third-party silos: pools, quorum, TEE

**Story.**

- A company bursts batch jobs (simulation steps, image analysis) onto silos run by other parties: a partner's spare gateways or rented cloud.
- Results must be correct even if a host lies.

```
 [owner silos: Job (virtual), Checker]
        │ work items
        ▼
 [third-party silos A, B, C: stateless Worker pool]   (no access to anything else)
```

**Attestation.** Two options:

1. **Quorum or re-execution.** Each item goes to k hosts, or to one host plus a random spot-check on the owner's own silo. The `Checker` compares result hashes. No hardware is needed, but cost is k×. Results are signed by each host so that a liar is attributable.
2. **TEE.** The host's silo runs in SEV-SNP or TDX. Its quote is verified at join and rebound each epoch; each result is signed with a key bound to the quote. Cost is 1×, plus the TEE's overhead and trust in the vendor.

**teatro mapping.**

- A stateless `Worker` interface placed on silos of class "rented", with `Job` virtual on owner silos.
- Missing: placement today knows silos, not trust classes.
  - The work must reach rented silos only for this interface.
  - Rented silos must reach nothing but the reply path.
  - Today a `Worker` runs on the _caller's_ silo (core docs), so "send work to another silo" means a pooled pinned grain or a virtual grain keyed by shard there. Pools reached from another silo are now served (763f616), but the router needs a placement hint naming a trust class.

**Cost.** Quorum: k× compute, plus one signature per result (µs). TEE: about 1–10% overhead (E), plus a quote per join or epoch (ms).

**Threats.**

- Attacker: up to k−1 hosts colluding, or one host with full control of its OS.
- Must hold: a wrong result is never accepted silently.
- Out of scope: side channels on TEEs, and confidentiality of the job under quorum.

**Verdict.** TEE or quorum, chosen by cost. A ledger (optimistic fraud proofs) only makes sense with anonymous hosts and payments, which is out of scope.

### UC5. A grain migrates between trust domains

**Story.**

- A `Vehicle` or `Robot` grain normally lives on a depot's gateway.
- When the robot moves to a customer's site, the operator wants the grain to run on the site's gateway for latency, and to come back later.
- The site gateway belongs to a different operator.

```
 [depot silo, domain D] ──(drain, release claim)──► store ──(claim, load)──► [site silo, domain S]
```

**What actually moves (V from the core docs and backlog item 41 row 8, which says a per-silo store loses state on a move; the store path itself was not traced).** A virtual grain "is its persisted state". Moving means one silo releases or loses its claim and another claims the grain and loads it from the store. Nothing about the grain crosses the link. **So the trust boundary is the store and the directory claim, not the router.**

**Attestation and checks.**

1. **Directory.** Only a silo whose identity is in the grain's allowed set (D or S) may claim it. Claims must be bound to identity, and fencing must still hold across operators (see "What is promised" in the crate docs of teatro-silo).
2. **Store.** Either S can read D's store, which is a cross-domain store credential, or the state is handed over sealed: encrypted to S's attested key and signed by D. This is the Alder/TALOS problem: prevent rollback and cloning with a monotonic version in the signed state.
3. **Receiving silo.** It checks the signature, the version and the code identity (the interface fingerprint and version, already in frames) before `Activated`.
4. **Pinned and `SiloOnly` resources** (keys, bus handles) never move; a grain that needs them is placed `NextTo` and does not migrate.

**teatro mapping.**

- Virtual grain, directory claim, lease, fence, `Activated` turn, and `Persist` for the final save before release.
- New: a `KeyStore` capability per silo; claims with owner and allowed domains; a sealed-handover store backend.

**Missing.** Owned claims; a per-grain placement policy naming domains; state handover between stores. Per-silo `MemoryStores` already lose state on a move (backlog item 41 row 8).

**Cost.** Per migration: one sign, one verify, one quote check if S is TEE-backed. Seconds-scale in total. Rare, so cheap.

**Threats.**

- Attacker: operator S.
- Must hold: S cannot keep a stale copy active after the grain returns, which needs fencing that D's directory enforces; S cannot roll back state; S cannot claim grains it was not allowed.
- Out of scope: S reading the state while hosting it, unless S runs a TEE.

**Verdict.** Asymmetric crypto plus fencing. A TEE is needed only for confidentiality against S. No ledger: the directory is the ordered record of who held what, and it is run by the grain's owner.

### UC6. Regulated audit: a tamper-evident history of what a grain did

**Story.**

- A dosing controller in a water plant (or a medical-device fleet, or a bank-like ledger grain) must keep a record that auditors can check: every command it accepted, from whom, and the resulting state.
- The operator must not be able to rewrite it quietly.

**Attestation.**

- Each accepted request is logged after the turn, with the following:
  - the sender's identity;
  - hashes of the request and of the new state;
  - a turn number.
- Entries are chained (hash of the previous entry) and signed by the silo's `Signer`.
- Periodically, the chain head is anchored in a transparency log run by a third party or the regulator. Auditors replay the requests against the code and compare state hashes.

**teatro mapping.**

- Journal at the ingress or in a journal grain in front of the mailbox. A persistent channel ([design/replay.md](design/replay.md)) also keeps messages only once they are encoded.
- A `Journal` grain, pinned per silo, with a reminder for anchoring.
- `Persist` semantics matter: a deferred save that later fails is "lost although its caller saw it succeed" (core docs). The journal must record the outcome after the save, or record both.

**Missing.**

- A serializable form of the messages that stay on a silo (a persistent channel encodes only the one-way messages of the interfaces routed through it, never calls, `#[silo_only]` messages or those of `SiloOnly` interfaces), and sender identity in the frame header.
- Calls on the silo never become frames, so a journal at the ingress misses them. It needs a hook on the activation path, or every audited interface must be reached only remotely.

**Cost.** One hash chain step per turn (µs) and an optional signature per turn (15 µs server, ~4 ms MCU). One log anchor per minute or hour (E).

**Threats.**

- Attacker: the operator, with root on the silos.
- Must hold: deleting or reordering past entries is detectable after the next anchor.
- Out of scope: suppressing entries before they are anchored (bounded by the anchor interval), and the first unlogged request of a compromised silo.

**Verdict.** A transparency log (SCITT-style receipts). A blockchain only if no single party is accepted as log operator and auditors cannot gossip signed tree heads.

### UC7. Offline-first constrained devices: embassy silos in the field

**Story.**

- Battery sensors and actuators on remote infrastructure (pipelines, agriculture) connect a few times a day through a satellite or LoRa gateway.
- They must accept commands only from the operator, and readings must be provable later.
- They have no reliable clock.

**Attestation.**

- DICE identity at manufacture. The device's alias key is certified by the operator's CA at provisioning.
- Readings are signed in batches (one signature over a Merkle root of N readings) to save energy.
- Commands are signed by the cloud `Signer` and verified on the device (~11 ms each, fine at a few per day).
- Freshness without a clock: a monotonic counter stored by the device, plus a nonce exchanged at each connection; commands carry the counter, never an expiry time.
- Revocation is pushed at next contact; certificates on devices are long-lived and checked by serial against a pushed list, not by date.

**teatro mapping.**

- Embassy silo; `Signer` pinned `SiloOnly`, on the MCU's secure element if present.
- Reminders deliver queued commands when the device appears. Whether they are durable is the silo's choice of store for them (see decisions.md).
- A persistent channel that replays queued one-way sends (owner decision: channels are pluggable).
- The TTL is a duration counted from arrival (V, link.rs:55): good, no clock needed. But a command queued for hours needs "valid until counter N" semantics, not a TTL.

**Missing.**

- Store-and-forward delivery to a silo that is offline for hours: today's links refuse, and the presence lease expires.
- An embassy `Signer`, and an Ed25519 or P-256 crate that fits `no_std`.
- A notion of a peer that is "known but asleep" in the directory.

**Cost.**

- Device: one sign per batch (~4 ms), one verify per command (~11 ms) (E, Cortex-M4 at 64 MHz).
- Cloud: verifying a day's batch costs microseconds.

**Threats.**

- Attacker: the radio link and the gateway, possibly a captured device.
- Must hold: forged or replayed commands are rejected; one captured device cannot speak for others.
- Out of scope: denial of service on the radio.

**Verdict.** Asymmetric crypto with DICE. No ledger: the device could not take part anyway, and it cannot wait for finality.

## 4. Requirements for the untrusted-peer router

Sorted by how many of UC1–UC7 need them. "Where" says which layer owns it: R = router (ingress plus calls), L = link, G = a grain or capability, D = directory, A = activator or placement.

| #   | Requirement                                                                                                                                                                                                                                                                                                                                                                                     | Use cases              | n   | Where                             |
| --- | ----------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- | ---------------------- | --- | --------------------------------- |
| 1   | **Authenticated peer identity per link session**, mapped to a directory peer and a trust class (mTLS certificate, SPIFFE ID, NATS nkey).                                                                                                                                                                                                                                                        | 1, 2\*, 4, 5, 6, 7     | 6   | L supplies, R consumes            |
| 2   | **`Signer`, `Verifier`, `KeyStore` as grains**: `SiloOnly` capabilities placed on a TPM, HSM, secure element or another node, with the same interface on embassy.                                                                                                                                                                                                                               | 2, 3, 4, 5, 6, 7       | 6   | G                                 |
| 3   | **Admission policy per peer class × interface × message**, replacing `expose` (all hosted grains are served today). Default deny for untrusted classes, also for topics (`Delivery`) and pools; admit interface _versions_ by policy.                                                                                                                                                           | 1, 3, 4, 5, 7          | 5   | R, fed by a `Policy` grain        |
| 4   | **Do not trust peer-supplied routing fields.** Answer calls only to the authenticated sender, or to a third party it may name (`Frame::peer`). Accept `Moved` only from the directory or the authenticated holder. Admit `continuation` and `Outcome` frames under the same policy as calls, and match them to a call actually sent to that peer. Treat `hops`, `version` and `trace` as hints. | 1, 4, 5                | 3   | R                                 |
| 5   | **Claims and leases bound to identity**, with the domains allowed per grain; fencing must hold across operators.                                                                                                                                                                                                                                                                                | 1, 5, 7                | 3   | D (backend ACLs or signed claims) |
| 6   | **Join attestation and renewal**: RATS passport or background check at join, re-appraisal per epoch, release measurement checked against a transparency log, revocation pushed on a topic.                                                                                                                                                                                                      | 1, 4, 7                | 3   | R gates membership; `Verifier` G  |
| 7   | **Optional end-to-end signed envelope** for provenance that outlives a session (results, audit, a hop through a hub). It signs the header minus hops and trace, plus key, payload, sender and counter, in a trailer rather than in `Header`. It is a revived form of the 2026-12-12 `Hop`/`CallChain`/`Policy` trait sketch, which is not on `sweep`.                                           | 2, 4, 6 (1 with a hub) | 3–4 | frame extension; signing in G     |
| 8   | **Freshness without wall clocks**: session nonces, per-sender counters, commands valid until a counter, and monotonic state versions against rollback. Keep the TTL a duration.                                                                                                                                                                                                                 | 5, 6, 7                | 3   | R, L, store                       |
| 9   | **Embedded parity**: identity, admission and `Signer` must exist on embassy with `no_std` crypto, CBOR evidence (EAT) and no clock.                                                                                                                                                                                                                                                             | 1, 7                   | 2   | L, G                              |
| 10  | **Hub relay with replies**: an edge calls a grain on another edge through the cloud; the hub re-admits under its own policy and carries the origin's identity onward.                                                                                                                                                                                                                           | 1, 7                   | 2   | R                                 |
| 11  | **Trust classes in placement**: an interface may live only on silos of a class; rented silos see only the reply path.                                                                                                                                                                                                                                                                           | 4, 5                   | 2   | A plus R                          |
| 12  | **Audit hook** at the ingress _and_ the activation path (calls on the silo never become frames), with sender identity, feeding a `Journal` grain; needs the messages that stay on a silo in a serialisable form.                                                                                                                                                                                | 2, 6                   | 2   | R plus activation                 |
| 13  | **What crosses a trust domain**: `#[silo_only]` messages and `SiloOnly` stores never do (`Crosses` already stops `#[silo_only]`). Grain state crosses only sealed and signed. Silos in one process count as one domain only if they share an identity.                                                                                                                                          | 5                      | 1   | compile-time plus store           |
| 14  | **Offline peers**: known but asleep in the directory, with store-and-forward through a persistent channel.                                                                                                                                                                                                                                                                                      | 7                      | 1   | L, D                              |

\* UC2 needs identity only toward the ledger. Requirement 4 is the most urgent: these are concrete holes in today's ingress, found by reading it, and mTLS alone does not close them.

**Replay (added by the owner, 2026-12-21; found by reading, nothing was run).** Today's frames can be replayed. A frame's header carries no sequence number, nonce or message identity, and its TTL is a duration that the receiving silo counts from the frame's arrival, so a captured frame sent again is fresh each time and its message runs again. TLS on a link stops an outsider on that link from replaying, but not a compromised peer, a relaying silo, or anything that stores frames (a persistent channel, a journal). Requirement 8 covers the remedy; it applies to every use case with an untrusted peer, not only 5, 6 and 7.

---

## 5. Recommendation

**Design drivers.**

- **UC1 (building fleet, including attested rollout)** gives requirements 1, 3–6, 9 and 10, the core of any untrusted router, on the shape the example already has.
- **UC5 (migration across domains)** forces the decisions only teatro has to make: claims, fences and state handover bound to identity (5, 8, 13). The literature check suggests this is the novel part.
- **UC4 (outsourced work on pools)** adds trust classes in placement and signed results (7, 11), and exercises the newly served pools.

Together they need 12 of the 14 requirements (all but 12 and 14) with only TPM-class hardware, TLS and signatures. UC7 follows as the embedded check of each decision.

**Prototype first, with no engine change.**

1. **mTLS on teatro-tonic.** `ServerTlsConfig` and `ClientTlsConfig` sit behind its `tls` feature (V: server.rs:83, link.rs:74), and etcd has TLS too. The example does this between its domains; give the links inside its cluster TLS too. This stops strangers connecting. It does not close requirement 4, nor map certificates to directory peers.
2. **A `Signer` and `Verifier` pair as ordinary grains** (pinned and stateless), signing UC3-style reports on tokio and embassy. This tests "keys live where the grain is placed" with no frame change.
3. **A conformance scenario, test-first:** a hostile `KitLink` peer sends a call with a third party in `peer`, a `Moved` naming itself as holder, and an unsolicited `Outcome`. By my reading, all three are honoured today (V for the code paths; nothing was run).

**Defer or drop.**

- **Public blockchains: drop.** No case needs anonymous writers, and finality of minutes plus fees rule them out everywhere but UC2.
- **Permissioned ledgers:** integrate as a `Ledger` grain where several companies must write (UC2), and never build one. Try a transparency log first (UC6, rollout).
- **Per-message signatures by default: drop.** 40–55 µs on a server (W) is about 25× a call on the silo and adds 50–70 % to a gRPC call. ~11 ms on an MCU (E) caps it at tens of messages a second. Session identity plus optional signed envelopes is the established pattern (Dapr, SPIFFE, wasmCloud).
- **Zero-knowledge proofs: defer** for general grain code.
- **Own attestation formats or protocols: don't.** Use RATS roles, EAT, SPIFFE IDs and SCITT receipts. teatro's value is binding them to grains, claims and placement.

**Candid objections.**

1. **The router may duplicate existing protocols.** A cluster per site behind a narrow authenticated gateway (MQTT, gRPC with mTLS) covers UC1 and UC7 with existing protocols. A router for untrusted peers pays off only if remote grains must still feel local _across_ that boundary: calls, replies, migration, topics. UC4 and UC5 need that; UC1 alone does not. Decide this first.
2. **"Verifiable with blockchain" is the wrong default.** One of seven cases (UC2) justifies a shared ledger, and even there a regulator-run log may suffice. The value lies in identity, admission and fencing, which are unglamorous and missing today.
3. **Grains as signers suit keys, not the hot path.** A `Signer` grain per frame adds a grain hop to tens of µs of crypto. Session crypto belongs in the link; `Signer` grains belong to provenance (results, audit, claims).

**Closest prior work and novelty.**

- The closest is Authentic Execution (Scopelliti et al., ACM TOPS 2023): attested, authenticated channels between event-driven modules across SGX, TrustZone and an embedded TEE.
- Next come:
  - Calvin and µActor: actors across cloud and devices, with no trust model;
  - SecFog: trust-aware placement, declarative and at deploy time;
  - Alder et al. and TALOS: secure TEE migration.
- None binds a virtual-actor directory's claims, fencing and migration to attested silo identity under one model from microcontroller to cloud. That binding looks novel (medium confidence). Attestation, signing and ledgers on their own are not.

---

## 6. Open questions for the owner

1. **Target.** Which of the use cases is real for you: building or industrial fleets (UC1), cross-company data (UC2, UC3), or compute bursting (UC4)? The router's default policy differs: deny-by-default between operators versus trust inside one operator.
2. **Router versus gateway.** Must remote grains feel local _across_ trust domains (calls, replies, migration), or is a narrow gateway between per-domain clusters acceptable?
3. **Ledger operator.** If UC2-like cases matter, who would run the ledger nodes, and would a regulator- or consortium-run transparency log be acceptable instead?
4. **Hardware assumptions.** May gateways be assumed to have a TPM 2.0? Do target MCUs have a secure element or DICE support? Are confidential VMs (SEV-SNP or TDX) available where UC4 runs?
5. **Clocks.** May any embedded silo be assumed to have trusted time (GNSS, a network time service with authentication), or must everything be counter-based?
6. **Regulation.** Is a specific regime driving audit (EU Cyber Resilience Act, NIS2, the Data Act, sector rules for medical or metering devices)? It decides UC6's retention and who must be able to verify.
7. **Identity source.** Existing PKI and SPIFFE, or verifiable credentials and DIDs from a data-space trust list? The latter only makes sense if cross-company federation (UC2, UC3) is a target.
8. **Hub topology.** Should edge-to-edge calls through a cloud hub, with replies, come back with the router (requirement 10), or stay removed?

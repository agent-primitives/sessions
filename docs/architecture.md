# Architecture

`agentsessions` is a **narrow waist** for durable agent sessions: one neutral core with three pluggable
seams. Producers plug in on top, compute plugs in underneath, and the harness is brought by the user —
the core knows about none of them specifically.

```mermaid
flowchart TB
  accTitle: agentsessions architecture
  accDescr {
    A producer adapter calls the controller over Sessions gRPC. In the neutral core the
    controller writes the event log and uses the Placer. The controller drives an
    out-of-process harness over the Harness.Connect stream, and the Placer provisions compute
    through the Runtime SPI: runtime/local without memory snapshots, or runtime/substrate with
    them.
  }
  prod[Producer adapter<br/>issue tracker / chat / app] -->|Sessions gRPC| ctrl
  subgraph core[Neutral core]
    ctrl[Controller<br/>single-writer, event-sourced] --> log[(Event log<br/>CAS + fence + hash chain)]
    ctrl --> plc[Placer<br/>CanPlace gate + fence]
  end
  ctrl -->|Harness.Connect stream| har[Harness<br/>BYOH, out of process]
  plc -->|Runtime SPI| rt{{Runtime backend}}
  rt --> pod[runtime/local<br/>MemorySnapshot=false]
  rt --> sub[runtime/substrate<br/>MemorySnapshot=true]
```

## The three contracts (`api/`)

One wire form (`api/*.proto`) + a Go SPI (`api/*.go`). The `Event` type is shared by the session log and
the harness stream, so what is journaled is what the harness emitted.

- **Sessions** (`api/session.proto`, served by `session/`) — the client-facing lifecycle: create, list,
  exec, suspend, resume, fork, replay. This is the seam a producer (GitHub, Foundry, a CLI) drives.
  `CreateSession` persists the session's metadata, so a session is listable and survives a restart
  before it has any events or any compute.
- **Harness** (`api/harness.proto`) — Bring-Your-Own-Harness. `Harness.Run(Start, EventSink)` drives one
  execution (turn): the harness reads `Start` (inputs, replay `History`, identity) and emits typed events
  via the sink (`MODEL_CALL`, `OUTPUT`, `TOOL_CALL`, `TOOL_RESULT`, `USAGE`). The sink hides the
  emit → wait-for-host round-trip.
- **Runtime** (`api/runtime.go`) — the compute SPI: `Create`, `Snapshot(kind)`, `Restore`, `Fork`, `Stop`,
  `Status`, `Capabilities`. Any sandbox (pod, Kata, Cloud Hypervisor, agent-substrate) implements it.

## The durable core

- **Event log** (`eventlog/` reference, `sqlitelog/` persistent) — a single-writer, append-only log with:
  - **CAS** on append (`expectedLastSeq`) — optimistic concurrency, one writer wins.
  - a **fencing token** per incarnation — a resumed incarnation mints a fresh fence; a zombie writer from
    a dead incarnation is rejected.
  - a **hash chain** — each record chains the prior hash, so tampering is detectable.
- **Session metadata** (`sqlitelog/sessions.go`) — the log records what happened; it cannot record what
  a session *is* (its project, name, configured harness and model), because none of that is an event.
  That sits in a row beside the log, written at create time so a session with no events is still
  listable. `compute_state` is a projection
  advanced in the **same transaction** that appends an event, since an event body is an opaque
  blob no query can filter on; being in-transaction is what stops it drifting from the log.
- **Store interfaces** (`session/store.go`) — `session.Service` and `session.HarnessRegistry` take
  the `SessionStore` and `HarnessStore` interfaces rather than `*sqlitelog.Store`, which is the only
  implementation in this repository. Another backend implements both and keeps the transactional
  properties they document. The session metadata and harness catalog types and their sentinel
  errors are still `sqlitelog`'s; the journals a store returns are `eventlog.SessionJournal` values,
  an `eventlog.Store` with a required `CheckWritable` deletion preflight, whose records and
  sentinel errors (such as `eventlog.ErrDeleted`) are `eventlog`'s (spec §6.7).
- **Canonical hash** (`canon/`) — the `content_hash` is **RFC 8785 JCS over proto3-JSON**, computed over
  the proto, not Go's `json.Marshal`. The chain is therefore language-neutral: `hack/verify_chain.py`
  (a ~30-line non-Go verifier) reproduces the Go hash for the golden vector, so any implementation or
  auditor can verify provenance.

## The controller (`controller/`)

The single-writer, event-sourced core. It drives one session's log with one incarnation (fence). Per turn
it appends the input, runs the harness, and **mediates every nondeterministic effect the harness
routes through the sink**, so the effect is recorded before it is observed. The determinism
invariants it enforces (specified in the companion determinism contract, exercised by
`conformance/`):

- **I1 — replay never invokes the model.** On `Replay`, recorded model results are served from the
  journal; the model is called zero times.
- **I2 — reasoning continuity.** Opaque provider reasoning parts are recorded verbatim and replayed, so
  reasoning survives resume/fork on the stateless path.
- **I3 — at-most-once effect re-drive.** A crash between an effect's intent and its result is re-driven
  at most once; host-executed tools carry an idempotency key so the re-drive dedups, and a tool
  intent is re-driven only when its executor declares durable dedup for the tool. A model call cut
  after `MODEL_CALL`, when that call is the turn's last recorded effect, is re-invoked on `Resume`
  when the harness re-issues the same input hash, and its completion is recorded against that call.
  Each cut costs at most one extra provider call within one host, where the per-session guard
  serializes `Exec`, `Suspend` and `Resume`; the bound does not hold across hosts sharing a journal. A
  recovering call that fails is itself a cut, and the next `Resume` re-drives it again. A fork at a
  `MODEL_CALL` costs one provider call when the child resumes. This applies to journals with execution IDs; a v0.1.2 journal
  without them is not re-driven and `Resume` still fails with "recorded completion missing".
- **I4 — memory-restore is not replay.** When a memory snapshot is restored the harness already holds its state
  in RAM, so the journal is **not** replayed into it (replaying would double-apply). The host still
  sends the full prior log as `Start.History`; the `REQUIRES_MEMORY_SNAPSHOT` harness carries this
  rule on its side by never reconstructing state from `History`. Recovery of an interrupted turn
  is refused before `Harness.Run` (`MEMORY_RESUME_UNSAFE`), with one exception: at an owned,
  decided, unreceipted approval gate, the harness continues from memory, so recovery serves from
  the gate and the harness's first call must be the gated call (spec `APR-16`). A receipt without
  `END` is refused too. Completed sessions still restore compute without re-entering a turn.
- **I5 — byte-identical replay.** Replay reproduces the recorded events byte-for-byte (checked against the
  canonical hash), not merely equivalent output.

These numbers are this document's; [spec §8.4](../spec.md#84-determinism-invariants) numbers
some of the invariants differently. An unmediated harness
([spec §8.8](../spec.md#88-harness-classes)) makes model calls that never reach the sink. For those
calls I1, I2 and I5 do not hold (spec `I1`, `EXE-13` and `I0`), nor does I3's re-drive of a cut
model call (spec `EXE-22`), and its executions cannot be reconstructed. I3 still holds for its
host-executed tools, and I4 applies to it in full, since it must declare
`REQUIRES_MEMORY_SNAPSHOT`.

Resume's registry, memory-tier preflight, and controller share an operation-scoped
`controller.ResumeJournal`. Its snapshot is built lazily at memory-tier preflight; stateless
routing keeps fresh reads/projections and uses the normal controller verification path without
copying a snapshot. Each boundary still reads storage, but unchanged memory-tier records reuse chain
verification and execution/approval projections. An independent snapshot is compared with the full
record contents, so matching hashes alone cannot hide changed payloads. A changed verified prefix
or truncation is refused; an appended suffix is verified before rebuilding projections. The view
is discarded before harness Run receives projection payloads and is never shared across Resume
operations. This preserves the pre-Restore memory check and the final connected-harness check.
Verified-prefix evidence is kept independently of the current projection cache. Non-native
domain values use detached protobuf evidence rather than reflective copies of arbitrary private
fields. Their live arguments retain the original concrete types, and each uncached verification
checks the full chain. Reading an unverified append cannot discard the previously verified
prefix's protection against truncation or replacement.
The controller's own remembered journal head is checked before view verification and advances
only after successful verification. Mixed Outputs, Exec, Replay, and Resume calls therefore
retain the same cross-operation truncation and replacement checks.

The Resume benchmarks use a fixed completed journal, no-op compute,
and a fresh operation scope each iteration. Run it with:

```bash
go test ./placement -run '^$' -bench 'Benchmark.*ResumeJournal' -benchmem -count=3
```

On an Apple M3 (darwin/arm64, Go 1.26.12), the table shows medians of three local runs against
baseline `7552bcb` with the same benchmark and the lazy-snapshot implementation.
The typed rows were measured separately against `a4f8889`, after skipping repeat detachment on
the uncached path; their baseline is also `7552bcb` with the same typed fixture.

| Tier / store | Turns | Before ms/op | After ms/op | Before MB/op | After MB/op | Before allocs/op | After allocs/op |
|---|---:|---:|---:|---:|---:|---:|---:|
| Memory / in-memory | 1,000 | 40.46 | 27.87 | 47.88 | 33.67 | 749,758 | 416,661 |
| Memory / in-memory | 2,000 | 77.85 | 48.48 | 96.81 | 68.06 | 1,504,901 | 835,784 |
| Stateless / in-memory | 1,000 | 20.98 | 24.25 | 28.90 | 28.90 | 378,615 | 378,568 |
| Stateless / in-memory | 2,000 | 39.21 | 46.11 | 58.51 | 58.50 | 759,685 | 759,632 |
| Memory / SQLite | 1,000 | 64.16 | 44.59 | 71.49 | 57.26 | 1,068,833 | 735,664 |
| Memory / SQLite | 2,000 | 128.31 | 83.35 | 152.81 | 124.05 | 2,143,999 | 1,474,834 |
| Stateless / SQLite | 1,000 | 37.35 | 38.05 | 52.50 | 52.48 | 697,657 | 697,543 |
| Stateless / SQLite | 2,000 | 78.78 | 74.83 | 114.50 | 114.49 | 1,398,749 | 1,398,659 |
| Memory / in-memory, typed arguments | 1,000 | 98.61 | 99.65 | 88.76 | 109.14 | 1,297,904 | 1,567,940 |
| Memory / in-memory, typed arguments | 2,000 | 156.76 | 200.22 | 178.56 | 219.33 | 2,605,102 | 3,145,083 |

These are local no-op-runtime measurements, not end-to-end Substrate latency. Stateless allocation
counts are essentially unchanged; the small sample and timing variation do not establish a latency
improvement for that path. The SQLite fixture suppresses lifecycle appends to keep journal size
fixed, so it does not measure write throughput. Storage
reads and full equality comparisons remain linear in journal length; reuse removes repeated
canonical hashing and projection of unchanged records. Non-native domain representations that
change in a protobuf round trip take the uncached path to preserve their original semantics.
After the first such miss, the operation stops attempting to detach the whole journal again;
it still retains independent wire-prefix evidence and verifies fresh reads. The
`BenchmarkTypedMemoryResumeJournal` rows cover in-memory journals with `int(3)` tool arguments
at 1,000 and 2,000 turns; SQLite normalizes these values on storage and does not exercise this path.
The typed fixture records a tool call and receipt on every turn, so it has five records per turn
rather than the other rows' three. It still regresses against its own baseline: allocated bytes
increase about 23% and allocation counts about 21%, with variable local timings. Skipping repeated
detachment reduces that overhead but does not eliminate the cost of full verification and detached
wire-prefix evidence. Further optimization of this fallback remains outstanding under
[issue #318](https://github.com/agent-primitives/sessions/issues/318).

## Harness transport (`harnesswire/`)

The controller drives the in-process `api.Harness` interface directly, OR — for a harness in a separate
process/sandbox — over the `Harness.Connect` bidi gRPC stream. `harnesswire` bridges the two: the same
`api.Harness`/`EventSink` contract, tunneled over gRPC, so the determinism guarantees (model mediation,
record-before-effect) hold **across the process boundary** unchanged. A harness plugs in as a thin adapter
and never touches a provider SDK on the replay path.

## Placement (`placement/`)

The `Placer` wires Sessions to the `Runtime` SPI and owns the incarnation lifecycle:

- **Gate** — before provisioning compute, `CanPlace(harness.Capabilities, runtime.Capabilities)` refuses a
  harness the runtime cannot host (e.g. a `REQUIRES_MEMORY_SNAPSHOT` harness on a filesystem-only backend),
  surfaced as `ErrUnplaceable` → `FailedPrecondition`. Honest degradation, before any compute or log write.
- **Fence** — the log is the single fence authority; the Placer mints a fence and binds it to both the
  incarnation and the controller. A `Restore` mints a fresh fence so a new incarnation supersedes a zombie.
- **Dial** — the harness is reached by dialing `Incarnation.Address` with `Incarnation.CallMetadata` on
  every call. One dial path, two address forms: a `unix://` socket for `runtime/local`; the
  `atenet-router` `host:port` for `runtime/substrate`, whose `ate-target-actor` metadata names the actor.
  Before a stateful fork checkpoints its parent the Placer refuses a running turn or an incomplete
  turn that recovery may re-run. A turn may have changed RAM before its next journal write, so
  cancelling and snapshotting it could make recovery apply that mutation twice. An owned undecided
  approval request, an inherited unresolved request, and a partial input prefix before `Harness.Run`
  remain checkpointable under OPS-3. `Suspend` applies the same memory-tier rule and binds its memory
  snapshot to the exact validated journal head with a fence and append CAS.
- **Lifecycle map** — session `Suspend → Runtime.Snapshot` checkpoints compute and `Resume →
  Runtime.Restore` restores it. Execution `END` does not automatically call `Runtime.Stop`.
  `DeleteSession` records permanent `PENDING` intent without releasing actors, pins or snapshots.
- **Fork** — capability-driven. A `STATELESS_REPLAY` session replay-forks (the child cold-boots and
  the copied journal reconstructs it, parent untouched). A `REQUIRES_MEMORY_SNAPSHOT` session holds
  live state the journal cannot rebuild (I4), so the Placer checkpoints the parent via
  `Runtime.Snapshot`, records the ref in a SUSPEND event, and clones every child from it through
  `Runtime.Fork`. An N-way fan-out takes exactly one parent checkpoint, so all children branch from
  identical state.

## Harness registry (`session/harness_registry.go`)

`placement.Registry` maps a harness name to the Placer that runs it. Its entries come from two
sources:

- **Static** harnesses are built into the host or configured when it starts (the built-in `echo` and
  `chat`, and each `agentsessionsd --harness name=address`). They are never stored, always active,
  and read-only. Their names, plus any reserved built-in name the host is not serving right now,
  cannot be registered.
- **Registered** harnesses are added at runtime through the `HarnessRegistry` API
  (`api/harness_registry.proto`) and stored in the `harnesses` table of the journal database
  (schema version 2). At startup the host loads each usable stored registration, retired ones
  included. An unloadable registration stays reserved and visible with `unservable_reason` instead
  of stopping startup.

Several hosts can share one journal, and their static names can differ. A name must not be static on
one and registered on another: the registered harness's sessions would run on the static one, and
retiring it would refuse new sessions on the static one. Four checks keep the two apart:

- At startup a host records its static and reserved names in the `reserved_harness_names` table, in
  one transaction with a check that none of them is registered. `NewHarnessRegistry` does this, and
  so does `agentsessionsd`, whether or not its operator listener is enabled. Embedded `agentctl`
  reserves its static names with `session.ReserveStaticHarnessNames` but does not serve the registry.
  A host refuses to start if one of its names is registered.
- The migration to schema version 2 reserves every harness name a version 1 journal uses, in the
  transaction that creates the table: each session's harness and each harness recorded on an
  `EXECUTION_START` marker, since a turn can override the session's harness and Resume re-runs a
  pending turn on the name it recorded. All of them were static, and the host that migrates the
  journal may not serve them.
- `RegisterHarness` refuses a reserved name with `ALREADY_EXISTS`, checked in its own transaction, so
  a host that is already running keeps its names.
- A host that did not reserve its names fails closed: creating or routing a session on a static name
  that has a registration row is `FAILED_PRECONDITION`.

Reservations are never released, because the store cannot tell whether another host still serves the
name.

A registration is immutable. Its identity is the name plus `spec_digest`, a SHA-256 over the RFC 8785
form of the spec's proto3-JSON, the same canonical form the journal hashes.

```mermaid
stateDiagram-v2
  accTitle: Harness registration lifecycle
  accDescr {
    Register creates an ACTIVE registration, and registering the same spec again leaves it
    unchanged. Retire moves it to RETIRED; retiring again keeps the first time and reason.
    Registering the same spec on a RETIRED registration reactivates it.
  }
  [*] --> ACTIVE: Register (CREATED)
  ACTIVE --> ACTIVE: Register same spec (UNCHANGED)
  ACTIVE --> RETIRED: Retire
  RETIRED --> RETIRED: Retire (keeps first time and reason)
  RETIRED --> ACTIVE: Register same spec (REACTIVATED)
```

- A different spec under a taken name is `ALREADY_EXISTS`; a new spec needs a new name.
- **`CreateHarness` creates only.** It is `ALREADY_EXISTS` for any taken name, the same spec and a
  `RETIRED` row included, and changes nothing then. The absence check and the insert are one store
  transaction, so of concurrent creates for a name on any hosts sharing the journal at most one
  succeeds. A client that wants "create only if never registered" uses it instead of `GetHarness`
  followed by `RegisterHarness`, which races with another writer and reactivates a name retired in
  between. A create that timed out may have committed: inspect with `GetHarness`, do not retry.
- **Retire refuses new sessions only.** The check runs in the same transaction as the session insert,
  so once `RetireHarness` returns no new session can land on the harness. Existing sessions keep
  `Exec`, `Suspend`, `Resume` and `Fork`; fork children inherit the harness.
- **Registered harnesses pin their sessions.** `ExecRequest.harness` that differs from the session's
  harness is `FAILED_PRECONDITION` when either harness is registered, whether or not this host has
  loaded it, so no session can run turns on a registered harness it was not created on, retired or
  not. `Resume` of an interrupted turn recorded on another harness applies the same rule, also when
  the name was registered after the turn was recorded. Overrides that involve no registered harness
  keep working as before.
- **Recovery uses the recorded identity, not the registry's state.** Each turn's `EXECUTION_START`
  records the registry name and the harness's advertised `Descriptor.Version`, and `Resume` of an
  interrupted turn routes to that name, where the controller requires the recorded version (see
  [concepts.md](concepts.md)). A registration is never replaced or removed, and retiring one leaves
  it loaded, so a recorded name keeps resolving to the same `spec_digest`. The registry adds no
  version check of its own: `spec_digest` fixes what the host dials, and the recorded version is
  the only check on what answers there.
- **One session guard per registry.** `Registry.Add` gives a registered harness's Placer the same
  session guard and per-session checkpoint state as the static ones, so overlapping `Exec`,
  `Suspend` and `Resume` on one session are `ABORTED` whichever of its Placers each call reaches,
  a stateful `Fork` through any of them refuses a turn through another without ending it, and a `Suspend`
  and a stateful `Fork` of one session refuse each other (`ABORTED`). A
  `PlacerFactory` returns a new Placer for each call; `Add` refuses one that belongs to another
  registry or has an operation in progress.
- **How placements are served is the host's choice.** A `PlacerFactory` turns a spec into a Placer, or
  refuses a placement the host cannot serve (`FAILED_PRECONDITION`, nothing stored). It must not dial,
  so a harness that is down does not keep the host from starting. A spec with a field or enum value
  the host does not understand is `INVALID_ARGUMENT`. For a `RemotePlacement`, `runtime/remote` is the
  backend, the same one `agentsessionsd --harness` uses.
- **`descriptor_id` is checked on every turn.** The factory builds the Placer with
  `placement.WithDescriptorID(spec.descriptor_id)`, and the registry refuses a Placer that does not
  expect exactly that id, so a factory that drops it fails closed. The Placer then refuses `Exec`,
  `Resume` and `Fork` with `FAILED_PRECONDITION` when the harness's `Describe` reports another id, at
  the same gate that applies `CanPlace`: before compute is touched or anything is journaled, and,
  for `runtime/remote`, again on the connection that runs the turn. The id is self-reported, so this
  catches an address that reaches the wrong harness, not an impostor. Empty means not checked.
- **Known limits.** The declared `capabilities` are stored, not compared with what the harness reports;
  placement still gates every turn on the live `Describe`. `descriptor_id` is not checked at
  registration, only when a call places the harness, and like the capability check it is not bound
  to the turn's `Connect` stream (see [security.md](security.md)). A registration made by another
  process sharing the database is served after this host restarts. Harness-registry deletion is not
  implemented: `DeleteSession` tombstones a session but retains its metadata and audit log, so its
  recorded harness identity remains relevant. Session deletion returns `PENDING` without stopping
  resources. The SQLite allocation-attempt ledger is incomplete; authoritative cleanup inventory
  and teardown remain future work (#88).

The registry is an admin API. `agentsessionsd` loads stored registrations on every start, even
without the operator listener: existing sessions on retired harnesses still route to their backend
when this host can serve the registration. Both new and stored remote registrations require
`-model`; without it, stored remote registrations load as unservable and their existing sessions
fail `FAILED_PRECONDITION`, whether active or retired.
With `-registry-addr 127.0.0.1:8081` it serves `HarnessRegistry` alone on a separate, literal-loopback
plaintext gRPC listener; the Sessions listener serves only Sessions. Its factory attaches remote
harnesses without dialing during registration; this daemon does not support substrate placements.
See [security.md](security.md).

## Runtime backends (`runtime/`)

- **`runtime/local`** — filesystem-only, serves the harness over a unix socket. `MemorySnapshot=false`, so
  `CanPlace` refuses `REQUIRES_MEMORY_SNAPSHOT` harnesses — the honest-degradation counterpart that makes
  the capability tier meaningful.
- **`runtime/remote`** — attaches to a harness already running at a given address instead of
  provisioning one, so a harness is registered by configuration rather than compiled into the
  server. It asks the harness to `Describe` itself, so `CanPlace` gates on the tier the harness
  declares. `MemorySnapshot=false`, and structurally so: it does not own that process.
- **`runtime/substrate`** — agent-substrate (actors on pre-warmed workers, RAM+disk memory snapshots).
  `MemorySnapshot=true`. It depends only on a `ControlClient` interface **defined in the core**; the real
  ate-api adapter lives in a separate module (`integrations/substrate/`) so the core imports zero
  substrate code. Its tier is declared in configuration, and it refuses to cold-create an actor for
  a `REQUIRES_MEMORY_SNAPSHOT` session that already has started turns on that harness
  (`FAILED_PRECONDITION`). See
  [`substrate-conformance.md`](substrate-conformance.md), including the open questions under
  [Substrate placement binding](substrate-conformance.md#substrate-placement-binding).

## Conformance (`conformance/`)

The CSI/CRI-style neutral checks any implementation must pass: replay reconstructs a *genuinely
nondeterministic* output, multi-turn resume-then-continue across incarnations, crash-mid-turn at-most-once
re-drive, fork equivalence (hash-tree), single-writer CAS, the cross-implementation integrity golden
vector, and the mediated-tool idempotency + rejection paths — in-process and over the `harnesswire` gRPC
transport. Passing this suite is the neutrality/leadership deliverable.

## Repository layout

| Path | What |
|---|---|
| `api/` | The wire proto (`*.proto`) + Go SPI (`*.go`): Sessions, Harness, Runtime, Event. |
| `controller/` | Single-writer, event-sourced core: drives one session, mediates the model, enforces the determinism invariants. |
| `eventlog/`, `sqlitelog/` | The durable event log: CAS + fencing token + hash chain (in-memory reference + sqlite backend). |
| `canon/` | Language-neutral canonical serialization (RFC 8785 JCS) for the hash chain. |
| `observability/` | Structured operation logging and gRPC request-correlation helpers. |
| `harnesswire/` | Bridges the in-process `api.Harness` SPI and the out-of-process `Harness.Connect` gRPC stream. |
| `placement/` | The `Placer`: wires Sessions to the `Runtime` SPI, mints/binds fences, gates via `CanPlace`. The `Registry` routes a session to the harness it names. |
| `runtime/local`, `runtime/remote`, `runtime/substrate` | `Runtime` backends: a filesystem-only local backend, an attach-by-address backend for a harness you run yourself, and agent-substrate. |
| `harness/echoagent`, `harness/counteragent`, `harness/chatagent` | Reference harnesses: `STATELESS_REPLAY` echo, `REQUIRES_MEMORY_SNAPSHOT` counter, and a history-aware chat harness. |
| `model/openai` | Chat Completions and explicit [Responses](responses-adapter.md) protocol clients; no vendor SDK. |
| `session/` | The `Sessions` gRPC service: the client-facing seam over the log and the Placer. |
| `client/` | Go client SDK: dialing, the session frame, pagination, and stream draining. |
| `cmd/agentsessionsd` | The Sessions server: a TCP entry point over the journal and the harness registry. |
| `cmd/agentctl` | Client CLI (create / list / get / exec / replay / fork / suspend / resume / approve / deny / delete). |
| `conformance/` | The replay-conformance suite (the neutral determinism checks). |
| `integrations/substrate/` | The substrate `ControlClient` adapter — a **separate module** so the core stays substrate-free. |
| `integrations/claudecode/` | An [unmediated](harness-authoring.md#unmediated-harnesses) harness that runs Claude Code, and the `harnessnode` that serves it — a **separate module** so the core names no model provider. |
| `deploy/substrate/`, `.github/workflows/substrate-e2e.yml` | Manifests + CI for the real-substrate conformance. |

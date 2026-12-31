# AgentSessions Protocol Specification

**Status:** Draft

**Version:** `0.4.0-draft`

**Last updated:** October 27, 2026

## Abstract

AgentSessions defines a durable agent session: an append-only, hash-chained event log plus zero or
one live compute incarnation. A client creates a session, runs executions (turns) against it,
suspends and resumes its compute, forks it into children, reads its log back, and can permanently
tombstone it. An agent implementation (a harness) connects through a streaming protocol in which
the host records every model call it makes for the harness and every host-executed tool call before
the harness observes its result, so a session whose harness routes its model calls through the host
can be reconstructed from its log without calling the model again. A harness that calls its model
from its own compute instead (§8.8) gives up that reconstruction and relies on memory snapshots.

This specification defines the session model, the event log and its append rules, the canonical
encoding and provenance chain, execution, replay and recovery semantics, tool execution and approval
receipts, the harness wire protocol, the placement gate and runtime contract, the API surface, and
conformance classes. It documents the behavior of the reference implementation at
`github.com/agent-primitives/sessions` on `main`. It does not introduce behavior the reference
implementation lacks.

## 1. Conventions

The key words **MUST**, **MUST NOT**, **REQUIRED**, **SHALL**, **SHALL NOT**, **SHOULD**,
**SHOULD NOT**, **RECOMMENDED**, **NOT RECOMMENDED**, **MAY**, and **OPTIONAL** are to be
interpreted as described in BCP 14 ([RFC 2119](https://www.rfc-editor.org/rfc/rfc2119),
[RFC 8174](https://www.rfc-editor.org/rfc/rfc8174)) when, and only when, they appear in all
capitals.

Requirements carry identifiers such as `LOG-3`. Identifiers are stable within a draft version and
are the unit that reviews and conformance reports cite.

Unless stated otherwise:

- message, field, enum, and RPC names refer to the protobuf package `agentsessions.v1` in
  [`api/`](api/); their field-level reference is [docs/api-reference.md](docs/api-reference.md),
  which this document does not repeat;
- a sequence number (`seq`) is a signed 64-bit integer scoped to one session;
- a hash is lowercase hexadecimal SHA-256 with no algorithm prefix, except where a field is
  defined with a `sha256:` prefix;
- "status code" means a gRPC status code.

### 1.1 Terminology

- **Host**: the process that serves the Sessions API, owns the event log of the sessions it runs,
  and drives harnesses. The reference host is `agentsessionsd` (or `agentctl` in embedded mode).
- **Harness**: an agent implementation that serves the `Harness` service, or the in-process Go
  `api.Harness` interface. It runs one execution per invocation.
- **Mediated harness**, **unmediated harness**: the two harness classes (§8.8). A mediated harness
  makes every model call through the host; an unmediated harness makes some or all of its model
  calls from its own compute, through the runtime's egress. The class concerns model calls only and
  is independent of tool `Mediation` (§9.1).
- **Producer**: a client of the Sessions API (an issue tracker, chat platform, or application).
- **Runtime**: a compute backend implementing the `api.Runtime` Go interface plus `Describe`
  (§13.3).
- **Session**: a durable resource identified by a `uid`, with an event log and session metadata.
- **Execution** (turn): one invocation of a harness against a session, identified by an
  `execution_id`.
- **Record**: one committed log entry (`LogRecord`): an `Event` plus `seq`, `prev_hash`,
  `content_hash`, and `fence`.
- **Head**: the `seq` of the last committed record of a session; 0 for an empty log.
- **Fence**: a per-session, monotonically issued integer token that identifies the current writer
  (incarnation).
- **Host-owned event**: an event kind only the host may journal: `EVENT_EXECUTION_START`,
  `EVENT_APPROVAL_REQUEST`, `EVENT_APPROVAL_RESULT`, and lifecycle markers.
- **Reconstruction replay**: re-running a harness against recorded effects, as distinct from the
  `Replay` RPC, which only reads records.

### 1.2 Reference CLI contracts

`create`, `get`, `suspend`, `resume` and `delete` accept `--json` and return a protobuf `Session`;
`list` returns an aggregated `ListSessionsResponse` with no next-page token, `fork` a `ForkResponse`,
and `approve`/`deny` an `ApproveResponse` with the original decision and resumed session.
All CLI JSON, including harness output, uses protobuf JSON with proto field names:
snake_case names, full enum names, string-encoded int64s,
omitted default-valued fields and preserved message presence. `replay --json` emits JSON Lines,
one full protobuf `LogRecord` per line in sequence order, with unshortened hashes; it overrides
`-v`, performs no model calls and does not add chain verification. Empty replay emits nothing.
The content, not whitespace or key order, is the contract. Proto field naming matches `CHAIN-1`,
but CLI JSON is not the RFC 8785 canonical bytes used for hashing. A successful response requires
a successful command exit;
an RPC, encoding or output failure is not converted into a success. Approval recovery failure
still reports that the decision committed. JSON serialization does not change canonical bytes,
the hash chain or the journal format.

`exec --json` emits JSON Lines, one protobuf `ExecUpdate` per line in the order the stream delivers
them: `session` frames and committed `record`s, each record the same `LogRecord` `replay --json`
prints. The first line is the session frame `Exec` sends before the turn runs. A turn that pauses
for approval exits successfully and ends with a `session` frame: a snapshot of the session when the
stream closes, which carries `pending_approval` unless a concurrent decision has already resolved
it. Only a recorded `END` shows that a turn completed. Streamed `delta` chunks are not committed and
are omitted; readers ignore update kinds they do not expect. A stream error leaves the lines already
written and exits unsuccessfully, without retrying the turn. A failed stdout write, including a pipe
whose reader has exited, ends the command unsuccessfully after the stream is read to its end, so the
turn is not cut short. Without `--json`, `exec` keeps the default Unix behavior and exits on SIGPIPE
when its pipe closes. That ends its stream, which cancels a turn still running, embedded or remote;
since the turn may already have ended, the outcome is unknown until the journal is read, and the
turn is not retried.

Without `--json`, `create` retains its bare UID output, and the human output of `exec`, `replay` and
`fork` is not a stable contract; scripts use `--json`. Harness JSON content is unchanged. Approval
JSON changes from lowerCamelCase to snake_case field names. Non-JSON diagnostics, including the
deletion PENDING warning, go to stderr even in JSON mode.
Session commands default their endpoint from
`AGENTSESSIONS_SERVER`; explicit `--server` wins, including an empty value to select embedded mode.
An environment-selected target is announced on stderr before making requests; failure to write
that notice refuses the operation. Explicit `--journal` with a remote target is an error.
Remote errors never fall back to embedded mode. Harness commands require a separate explicit
operator endpoint. See [CLI output and migration](docs/quickstart.md#cli-output-and-server-defaults).

## 2. Scope

This draft specifies:

- the session resource, its two-axis state, its deletion state, and its metadata (§5);
- the event log: record shape, event kinds, sequence assignment, compare-and-swap append, fencing,
  and the Go session and harness stores (§6);
- the canonical encoding and the provenance hash chain, including fork lineage (§7);
- executions, the determinism invariants, reconstruction replay, and crash recovery (§8);
- tool execution modes, receipts, and at-most-once re-drive (§9);
- the durable approval gate for `STATELESS_REPLAY` and `REQUIRES_MEMORY_SNAPSHOT` harnesses
  (§10);
- the Sessions lifecycle operations, including permanent soft deletion, and their status codes
  (§11);
- the `Harness.Connect` wire protocol (§12);
- placement, resumability tiers, and the runtime contract (§13);
- the operator-facing harness registry (§14);
- the API surface and conformance classes (§15, §16).

## 3. Non-goals

This draft does not specify:

- a credential format, authorization policy, transport assembly, or tenancy isolation (see §17
  for optional Go authentication and embedded RPC authorization);
- a storage schema for the event log; the SQLite layout in [`sqlitelog/`](sqlitelog/) is an
  implementation detail;
- erasure of a session's journal or metadata, or reclamation of its compute on deletion:
  `DeleteSession` records durable intent only (§11.8);
- in-flight cancellation (`Cancel` is declared and returns `UNIMPLEMENTED`);
- an HTTP/JSON mapping of the API; the only transport is gRPC;
- a warm (resident) pause; `COMPUTE_WARM` is declared but never reported;
- approval policy, expiry, or automatic decisions;
- a policy language for the pre-dispatch tool policy hook (§9.4);
- any compute, sandbox, cloud, or vendor technology. Backends such as agent-substrate are examples
  of the runtime contract (§13.4), not requirements;
- compaction or retention of the log (`LIFECYCLE_BASELINE` is declared but has no defined
  semantics).

## 4. Conformance classes

| Class | Implements | Sections |
|---|---|---|
| Sessions host | `Sessions` service, controller semantics, harness driving | §5, §6.3 to §6.5, §8 to §12, §13.1 to §13.3, §15 |
| Event-log store | the append, head, fence, read and verify contract | §6, §7 |
| Session store | `session.SessionStore` and `session.HarnessStore` (§6.7) | §5.1 to §5.4, §6, §7, §10.2, §11.2, §11.8, §14, §17 |
| Harness | `Harness` service (`Describe`, `Connect`) or `api.Harness` | §8.4, §9, §10.3, §12 |
| Runtime backend | `api.Runtime` plus `Describe` (§13.3) | §13 |
| Chain verifier | independent recomputation of `content_hash` | §7 |

An implementation MAY claim several classes. Passing one class does not imply another.

```mermaid
flowchart LR
  P[Producer] -->|Sessions gRPC| H[Host]
  O[Operator] -->|HarnessRegistry gRPC, separate listener| H
  H -->|append / read / fence| L[(Event-log store)]
  H -->|Describe, Connect| N[Harness]
  H -->|Describe, Create, Snapshot, Restore, Fork, Stop| R[Runtime backend]
  V[Chain verifier] -->|reads| L
```

## 5. Session model

### 5.1 Resource

- `SES-1`: `CreateSession` MUST assign a new `uid`. A caller-supplied `metadata.uid` is ignored.
  The reference format is `sess-` followed by 24 hexadecimal characters; clients MUST treat the
  `uid` as opaque.
- `SES-2`: `CreateSession` stores only `project`, `name`, `harness`, `model`, `labels`,
  `annotations`, `origin`, and `identity`. Output-only fields in the request (`exec_state`,
  `compute_state`, `pending_approval`, `deletion_state`, `deletion_requested_time`, `last_seq`,
  `parent_uid`, `fork_seq`, `compute`) MUST be ignored.
- `SES-3`: An empty `project` MUST be replaced by the host's default project. An empty `harness`
  MUST be replaced by the host's default harness.
- `SES-4`: `CreateSession` appends no event. A new session reports `last_seq = 0`.
- `SES-5`: `labels`, `annotations`, `origin`, and `identity` MUST be returned unchanged by
  `CreateSession`, `GetSession`, and `ListSessions`, with one exception: an `origin` or
  `identity` that is set but has no populated field is stored as absent and returned unset.
- `SES-6`: `identity` is recorded provenance. A host conforming to this draft MUST NOT treat it as
  an authorization decision (§17).
- `Session.compute` (`ComputeRef`) is not populated by the reference host. The suspend snapshot
  reference is carried on the `LIFECYCLE_SUSPEND` record instead (§13.3).

### Model defaults

- `SES-15`: A host MAY configure an explicit default model and allowed model IDs per harness
  route. The reference host exposes `placement.WithModelPolicy` to Go embedders; daemon binding
  configuration is not provided. IDs are opaque. The default MUST be nonempty and in the allowed
  set, which MUST NOT contain an empty ID. `Descriptor.models` MUST NOT supply a default.
- `SES-16`: When policy is configured, registration MUST check that every `Descriptor.models`
  entry belongs to the host's allowed set before making the route usable or persisting a new
  registration. An empty declaration is valid and never widens that set. The reference host bounds
  this `Describe` to 10 seconds; failure refuses registration without exposing peer diagnostics.
  A policy mismatch is `FAILED_PRECONDITION`; a failed policy Describe is `UNAVAILABLE`, unless the
  caller's cancellation/deadline caused it (`CANCELLED`/`DEADLINE_EXCEEDED`). A policy-enabled
  static route can therefore refuse startup, and a failed stored route remains unservable until
  restart. Routes without policy retain their existing no-probe registration behavior.
- `SES-17`: Every newly created session MUST be eligible for selected-route model admission,
  independently of whether its creation route currently has policy. Model admission runs after
  any §17 authorization. At `CreateSession`, a configured policy MUST reject a nonempty
  `Session.model` outside its allowed set with `INVALID_ARGUMENT`,
  before persistence. Empty means that route's explicit default; metadata keeps the requested value,
  including empty. New executions MUST apply any current selected-route policy, including a harness
  override from an initially unconfigured route, and reject a disallowed session default with
  `FAILED_PRECONDITION` before provisioning compute. Policy activation on the original route also
  applies to these new sessions. A route without policy retains its existing model behavior while
  it is unconfigured.
- `SES-18`: Genuine pre-policy sessions MUST retain existing behavior even if policy is configured
  later, including sessions with no events. The reference SQLite v6 `model_policy` integer stores
  independent host-owned flags: bit 0 records creation-time policy opt-in, bit 1 marks a new session
  even on an unconfigured route. Zero is legacy; bit 0 alone also marks a session eligible.
  All new service-created sessions set bit 1; normal metadata updates MUST NOT clear either
  flag. Fork inherits both flags with `model`, never marking a legacy child as new. For modern
  children, inherited route/default/admission metadata MUST commit with the first child row, before
  fan-out finalization: a later clone failure or interruption MUST NOT leave a runnable legacy
  child.
  No old event or hash is rewritten. Unsupported flag bits refuse Get/List reads rather than
  silently disabling admission.

### 5.2 Two-axis state

A session reports an execution axis (`exec_state`) and a compute axis (`compute_state`). There is
no flattened lifecycle enum.

- `SES-7`: `exec_state` MUST be derived from the log at `last_seq`, by reading it or from a
  projection updated in the same transaction as the append (`LOG-8`), which is what the reference
  host reads. The value is:
  - `EXEC_RUNNING` when the projection lags the journal head, missed earlier records, or the
    reporting evidence is ambiguous (invalid execution/approval structure or incomplete declared
    inputs). The reference store never skips a projection gap to regain reporting authority;
  - `EXEC_AWAITING` when a valid, owned, unanswered host approval request exists in the latest
    execution (§10);
  - otherwise `EXEC_PENDING` when the log has no execution records (lifecycle-only histories
    remain pending);
  - otherwise `EXEC_COMPLETED` when the latest execution's last non-lifecycle event is an
    `EVENT_END` with a body;
  - otherwise `EXEC_FAILED` when that event is an `EVENT_ERROR` with a body;
  - otherwise `EXEC_RUNNING`.

  Latest means first-seen execution order, not the execution ID of the last record. ID-less
  legacy execution records share one reporting identity; their last non-lifecycle event selects
  the outcome. An ID-less non-lifecycle record after modern execution begins violates `EXE-16`:
  reporting corruption is sticky, reports RUNNING and suppresses pending approval references.
  A valid unanswered approval otherwise takes precedence over a recorded ERROR.
  Deletion leaves this value as it was: a deleted session with a valid unanswered request still
  reports `EXEC_AWAITING`, but without `pending_approval` (`SES-12`).
  Other lifecycle records preserve the execution outcome; FORK excludes inherited approval calls
  under §10. A fork cut mid-execution therefore reports RUNNING until later execution records
  change it, without asserting the child is actively executing.
- `EXEC_RUNNING` means unfinished or uncertain, not confirmed controller liveness. Crashed
  executions may remain RUNNING; execution leases and liveness reporting are separate work
  ([#213](https://github.com/agent-primitives/sessions/issues/213)).
  FAILED does not make a modern execution unrecoverable (`EXE-6`): subsequent journaled progress
  reports RUNNING, or END reports COMPLETED. Merely taking a fence or entering Run changes no
  execution records and therefore does not clear FAILED.
  These values grant no admission or recovery authority. The reference host does not report
  `EXEC_CANCELED`; Cancel remains unimplemented.
- `SES-8`: `compute_state` MUST be updated in the same transaction as the append that changes it:
  - `LIFECYCLE_SUSPEND` and `LIFECYCLE_FORK` set `COMPUTE_COLD`;
  - `LIFECYCLE_RESUME` sets `COMPUTE_LIVE`;
  - any non-lifecycle event other than `EVENT_APPROVAL_REQUEST` and `EVENT_APPROVAL_RESULT` sets
    `COMPUTE_LIVE`;
  - `LIFECYCLE_BASELINE`, `LIFECYCLE_CANCEL`, `LIFECYCLE_DELETE`, and approval events leave it
    unchanged;
  - a session with no events reports `COMPUTE_NONE`.
- The reference host never reports `COMPUTE_WARM` or `COMPUTE_TERMINATED`.

### 5.3 Listing

- `SES-9`: `ListSessions` MUST enumerate sessions from durable metadata, including sessions with no
  events. `project` is an exact-match filter; empty selects the default project. A deleted session
  (§5.4) and an unpublished fork child (`OPS-27`) MUST be omitted before paging, so neither
  takes a page slot.
- `SES-10`: Paging MUST be keyset over `(create_time DESC, uid ASC)`. A `page_token` the host
  cannot parse MUST be `INVALID_ARGUMENT`. `next_page_token` is empty on the last page.
- `SES-11`: A `page_size` of 0 or less selects the server default (50 in the reference host). A
  value above the server maximum (500) is clamped, not rejected.

### 5.4 Deletion state

`deletion_state` is a third axis, independent of `exec_state` and `compute_state`.

- `SES-12`: A session MUST report `DELETION_ACTIVE` until `DeleteSession` commits (§11.8), and
  `DELETION_PENDING` from then on. `deletion_requested_time` is unset while `ACTIVE` and, while
  `PENDING`, is the time the host recorded in the deletion transaction (`OPS-31`). A `PENDING`
  session MUST NOT report `pending_approval`.
- `SES-13`: `PENDING` is a permanent tombstone and durable intent, not a report that compute or
  snapshots were reclaimed (`OPS-35`). No transition leaves it. The reference host never reports
  `DELETION_STATE_UNSPECIFIED`; the internal completion state reserved for cleanup has no wire
  value and is never written.
- `SES-14`: `GetSession` MUST keep returning a deleted session, with its metadata, lineage,
  `last_seq` (which counts the `LIFECYCLE_DELETE` record), and `update_time` (equal to
  `deletion_requested_time` in the reference host).

## 6. Event log

### 6.1 Records

- `LOG-1`: A record MUST consist of `seq`, `prev_hash`, `content_hash`, `fence`, and `event`
  (`LogRecord`). `Event` carries no sequence or hash fields; field numbers 1, 5 and 6 are reserved
  for that reason.
- `LOG-2`: Records are totally ordered per session by `seq`. The first record has `seq = 1`. Each
  append assigns `seq = head + 1`; the caller never chooses `seq`.
- `LOG-3`: `fence` records the token of the writer that appended the record. It is not covered by
  `content_hash` (§7.1).
- `LOG-4`: An event carries `execution_id`, `ts`, `schema_version`, `kind`, `actor`, and at most one
  body. The reference host leaves `schema_version` unset and sets `ts` only on
  `EVENT_APPROVAL_RESULT`, except on `LIFECYCLE_DELETE`, which carries `schema_version = 1` and a
  `ts` equal to `deletion_requested_time` (`OPS-31`); other events carry whatever their producer
  supplied.

### 6.2 Event kinds

| Kind | Body | Written by | Notes |
|---|---|---|---|
| `EVENT_EXECUTION_START` | `ExecutionStart` | host | First record of every new execution (§8.1). |
| `EVENT_INPUT` | `Message` | host | One per input message. |
| `EVENT_MODEL_CALL` | `ModelCall` | host | Recorded before the provider is invoked. Journal form keeps `model`, `params`, `input_hash`, `id` and `result_correlation`; the reference host records only `model`, `input_hash`, `id` and the correlation mode, so `params` is covered by `input_hash` alone (`EXE-11`). |
| `EVENT_OUTPUT` | `Message` | host | The finalized model completion (`EXE-12`), with `model_call_id` naming its `MODEL_CALL` for new records; or text the harness emits through `Output`, with no model-call ID: one `assistant` text record per call (a wire harness's message keeps only its text parts). Streaming deltas (`ExecUpdate.delta`) are never journaled. |
| `EVENT_TOOL_CALL` | `ToolCall` | host | Intent, recorded before a host-executed tool runs. |
| `EVENT_TOOL_RESULT` | `ToolResult` | host | Receipt, or a harness-reported result. |
| `EVENT_APPROVAL_REQUEST` | `ApprovalRequest` | host only | §10. |
| `EVENT_APPROVAL_RESULT` | `ApprovalResult` | host only | §10. |
| `EVENT_USAGE` | `Usage` | host | Per-call usage reported by the harness. |
| `EVENT_LIFECYCLE` | `Lifecycle` | host only | `SUSPEND`, `RESUME`, `FORK`; `DELETE`, written only by `DeleteSession` with an empty `execution_id` (§11.8); `BASELINE`, `CANCEL` declared, unused. |
| `EVENT_END` | `HarnessEnd` | host | Written with `state = "COMPLETED"` on success. |
| `EVENT_ERROR` | `Error` | host | Best-effort record of a failed execution or recovery. |
| `EVENT_PARKED` | `ApprovalRef` | harness | Transport only; never journaled (§10.3). |
| `EVENT_RECONSTRUCTION_INFO` | `ReconstructionInfo` | harness | Stream-bound class metadata before reconstruction `Start`; transport only, never journaled (`WIRE-3a`). |

- `LOG-5`: A host MUST NOT journal `EVENT_PARKED` or `EVENT_RECONSTRUCTION_INFO`. The host-side sink
  has no operation that emits either. The wire client accepts the former only as the park
  acknowledgement (§10.3) and the latter only before reconstruction `Start` (`WIRE-3a`), and
  refuses either as an ordinary harness event.
- The reference SQLite store refuses to append both transport-only kinds. The in-memory reference
  store refuses `EVENT_RECONSTRUCTION_INFO`; it retains its legacy acceptance of `EVENT_PARKED`.
- `LOG-6`: The reference host writes `EVENT_ERROR`, not `EVENT_END`, when an execution fails. It
  never writes `HarnessEnd.state` values other than `COMPLETED`.
- `LOG-18`: `LIFECYCLE_DELETE` MUST be written only by the deletion transaction (`OPS-31`), never
  through `Append`. The reference SQLite store refuses an `Append` of it. The in-memory reference
  store does not check the kind, and has no deletion.

### 6.3 Append and compare-and-swap

- `LOG-7`: `Append(expected_last_seq, fence, event)` MUST commit the event as `seq = head + 1` only
  if `expected_last_seq` equals the current head. Otherwise it MUST fail with a conflict error
  (`eventlog.ErrConflict`) and commit nothing.
- `LOG-8`: The head read, the sequence check, the fence check, the insert, and any projection
  updates (`compute_state`, execution/approval projection) MUST be atomic. Two concurrent appends at the
  same head MUST NOT both commit; if either carries the current fence, exactly one commits. The
  loser fails with the conflict error, or with the fenced error (`LOG-12`) when its fence is stale
  and it reaches the store first.
- `LOG-9`: When both the sequence and the fence are stale, the reference store reports the conflict
  error, because the sequence check runs first.
- `LOG-10`: A host MUST map the conflict error to `ABORTED`.

### 6.4 Fencing

- `LOG-11`: `NewFence` MUST atomically advance and return the session's fence. The first token is
  1. A token of 0 is never minted.
- `LOG-12`: `Append` MUST fail with a fenced error (`eventlog.ErrFenced`) when `fence` is lower than
  the session's current fence, and commit nothing. A host MUST map it to `ABORTED`.
- `LOG-13`: A writer that receives the fenced error has been superseded and MUST NOT retry the
  append. When the fenced error reaches the host, the host MUST end that operation and report
  `ABORTED`.
- In the reference host a fenced append is not sticky in the sink, except for the approval
  request and approval receipt appends (§10). Every later append fails fenced too, so the
  superseded writer journals nothing more. A wire harness's sink errors reach the host unchanged,
  and a harness that returns without error fails on its `EVENT_END` append. An in-process
  `api.Harness` that returns its own error without wrapping the sink error (`%w`) is reported
  `INTERNAL`; to have `ABORTED` reported, it returns the sink error unchanged or wrapped with `%w`.
- The reference store accepts a `fence` equal to or greater than the current fence and does not
  store a greater value as current. For a session with no metadata row, the current fence is 0.
- TODO(spike): Should a store reject a `fence` greater than the last minted value? The reference
  store accepts it and no test pins either behavior.
- `LOG-14`: Every operation that starts writing to a session (Exec, Resume, Suspend, Approve, the
  approval repair in §10.4, Fork children) MUST mint a fresh fence before its first append, so that
  any earlier writer is superseded. `DeleteSession` advances the fence in the same transaction as
  its append (`OPS-31`).
- `LOG-19`: A store that supports deletion MUST refuse `Append` and `NewFence` for a deleted
  session with a deleted error (`eventlog.ErrDeleted`) and commit nothing, whatever the fence and
  cursor, and MUST NOT rewrite a deleted session's metadata. A session with no metadata row is
  writable. The reference SQLite store enforces this and checks deletion first, so a deleted
  session reports the deleted error, not a conflict or fenced error. The in-memory store has no
  deletion. A store MAY also expose a read-only writable check (`CheckWritable`), which the
  reference host runs before any runtime call (`OPS-34`); a wrapper around such a store has to
  forward it to keep that ordering. The journals of a Go session store MUST expose it
  (`STORE-7`).

### 6.5 Idempotency

- `LOG-15`: `Append` has no idempotency key. A retried append after a successful commit fails with
  the conflict error; it is never deduplicated by the store.
- The Sessions RPCs carry no request id. The exceptions are `Approve` (an exact retry returns the
  existing decision, §10.2) and `RegisterHarness` (idempotent on the spec digest, §14).
  `CreateHarness` is deliberately not idempotent (`REG-3a`).
- Tool-level deduplication is the executor's responsibility (§9.3).

### 6.6 Reads

- `LOG-16`: `Read(from_seq)` MUST return all records with `seq >= from_seq` in order, with the
  stored `prev_hash` and `content_hash` (not recomputed).
- `LOG-17`: The `Replay` RPC streams committed records only. `from_seq <= 0` reads from 1;
  `to_seq = 0` reads to the head. It never emits deltas and never runs a harness.
- The reference SQLite-backed `Replay` reads stored protobuf events directly (through the
  journal's `ReadProto`, §6.7), preserving field presence, including present empty messages,
  rather than round-tripping through domain events. It returns the stored hashes without
  verifying or recomputing them.
- The reference host returns an empty, successful stream for an unknown or empty session on
  `Replay`; it does not return `NOT_FOUND`. An unpublished fork child is treated as unknown.
- `Replay` of a published, deleted session MUST keep returning its records, including
  `LIFECYCLE_DELETE`.

### 6.7 Session and harness stores

The reference host reaches durable state through two Go interfaces in
[`session/store.go`](session/store.go): `session.SessionStore` (session metadata, journals,
listing, deletion), taken by `session.NewService`, and `session.HarnessStore` (the harness
catalog), taken by `session.NewHarnessRegistry` and `session.ReserveStaticHarnessNames`.
`*sqlitelog.Store` implements both and is the only implementation in this repository. The
session metadata and harness catalog types (`SessionMeta`, `SessionInfo`, `HarnessRecord` and
their list options) and the sentinel errors for them are `sqlitelog`'s. The journals a store
returns are `eventlog.SessionJournal` values (`STORE-7`), each an `eventlog.Store` with a
required `CheckWritable` deletion preflight: their records and sentinel errors,
`eventlog.ErrDeleted` among them, are `eventlog`'s, and they meet §6.1 to §6.6 and §7. This
section adds what the host needs from the rest. It specifies no storage schema (§3). A host that
serves sessions gives both interfaces the same store, because session admission (`STORE-3`)
reads the catalog that registration writes; the reference daemon does.

- `STORE-1`: A store MUST return these sentinel errors, wrapped so that `errors.Is` matches, for
  these conditions:
  - `sqlitelog.ErrSessionNotFound`: `SessionInfo` or `DeleteSession` of a `uid` with no metadata
    row;
  - `sqlitelog.ErrSessionExists`: `CreateOwnedSession` of any existing `uid`, deleted or created
    by a journal write included;
  - `sqlitelog.ErrInvalidPageToken`: a `ListSessions` page token the store cannot parse
    (`SES-10`);
  - `sqlitelog.ErrHarnessNotFound`: `Harness` or `RetireHarness` of a name with no registration,
    and admission (`STORE-3`) of a registered name with none;
  - `sqlitelog.ErrHarnessRetired`: admission of a registered name whose registration is retired;
  - `sqlitelog.ErrHarnessNameCollision`: admission of a static name that has a registration,
    active or retired, and `ReserveHarnessNames` of such a name;
  - `sqlitelog.ErrHarnessSpecConflict`: `RegisterHarness` of a taken name with a different
    `SpecDigest` (`REG-3`);
  - `sqlitelog.ErrHarnessExists`: `CreateHarness` of a name with a registration, active or retired
    and whatever its spec (`REG-3a`);
  - `sqlitelog.ErrHarnessNameReserved`: `RegisterHarness` or `CreateHarness` of a reserved name;
  - `eventlog.ErrDeleted`: `PutSession` or `PutSessionOnActiveHarness` of a deleted session (the
    latter before its harness check), and the journal writes in `LOG-19`.
- `STORE-2`: `SessionInfo` and `ListSessions` MUST reflect every journal append and
  `DeleteSession` that returned before the read: `last_seq`, `exec_state`, `compute_state` and
  `pending_approval` come from the committed journal or from projections updated in the
  append's transaction (`LOG-8`, `SES-7`, `SES-8`). `ListSessions` MUST meet `SES-9` to
  `SES-11`, and filter by `opts.Owner`, when set, before paging (§17).
- `STORE-3`: Admission. `PutSessionOnActiveHarness` and `CreateOwnedSession` take `registered`,
  the caller's statement that the harness name is not one of its static harnesses. Each MUST check
  the catalog and write the session row in one transaction, and write only when the check passes:
  a registered name with an active registration, or a static name with no registration. A
  `RetireHarness` or a registration that committed earlier, on any host sharing the store, is
  therefore always seen (`OPS-4`, `REG-4`). `CreateOwnedSession` MUST also refuse an existing
  `uid` and record `owner` in that transaction. `PutSession` is an upsert with no admission check.
- `STORE-4`: `RegisterHarness`, `CreateHarness` and `ReserveHarnessNames` MUST each check and
  write in one transaction, and each MUST check the others' rows, so a name is reserved or
  registered, never both, and of concurrent `CreateHarness` calls for one name at most one
  succeeds (`REG-3a`), however hosts sharing the store interleave. A refused `CreateHarness`
  changes nothing. A failing `ReserveHarnessNames` reserves none of its names, and a reservation
  is never released. `HarnessNameReserved` reports a reservation; the registry uses it only as a
  preflight, so it MAY read outside any transaction. `RegisterHarness` of the same digest returns
  the stored registration, reactivating a retired one (`REG-3`); `RetireHarness` of a retired one
  changes nothing (`REG-4`). `ListHarnesses` MUST return registrations in name order after
  `opts.After` and, unless `opts.IncludeRetired` is set, only active ones, and fewer than
  `opts.Limit` only when none remain, because the registry pages until then.
- `STORE-5`: `DeleteSession` MUST commit `OPS-31` in one transaction (the `LIFECYCLE_DELETE`
  append, the fence advance, and the deletion fields) or commit none of it, and meet `OPS-32`.
  Once it returns, every journal the store returns for the session refuses writes (`LOG-19`),
  including on other hosts sharing the store (older binaries are `OPS-36`), and `PutSession` and
  `PutSessionOnActiveHarness` refuse with `eventlog.ErrDeleted`.
- `STORE-6`: `SessionLog(uid)` MUST write nothing when called. `IsSessionPublished` MUST
  report whether the session exists and is public (including after deletion) without decoding
  metadata or journal projections, so public Replay can read the journal independently.
  `ReserveFork` MUST atomically reserve fresh child UIDs and inherited metadata, including
  model-policy flags (`SES-18`), without publishing them. The journal remains accessible to the
  host to perform the fork.
  `PublishFork` MUST publish the whole batch, including preparing the response before commit,
  or publish none. `AbortFork` ends the fork and MUST write the reserved batch's tombstones
  atomically without making it visible, or return a write error and leave the batch hidden and
  `ACTIVE` (`OPS-27`).
  A store MAY implement `DiscardFork` to atomically remove an effect-free unpublished reservation
  and its speculative rows (`OPS-27`). Without that method, or if discard fails, the host uses
  `AbortFork`.
- `STORE-7`: Every journal `SessionLog` returns MUST implement the deletion
  preflight `CheckWritable` (`LOG-19`); its `eventlog.SessionJournal` result type requires it,
  and a journal that wraps another MUST forward it. `CheckWritable` writes nothing. It MUST return
  an error wrapping `eventlog.ErrDeleted` once `DeleteSession` of the session has returned,
  including on other hosts sharing the store, and `nil` for a session that is active or has no
  metadata row; any other error fails the operation. The reference host calls it before
  `Describe`, a fence or a runtime call, and before `Approve` answers an exact retry (`OPS-34`).
  Without it, a deletion that commits after the host's lookup stops an operation only at its first
  fence or append, after its runtime work (`STORE-5`), and never stops an exact approval retry,
  which writes nothing (`APR-7`). A journal MAY also implement both `BeginAllocation(ctx,
  backend, operation)` and `ConfirmAllocation(ctx, attempt, incarnation)`. When it does, the
  reference host calls `BeginAllocation` before each runtime `Create` and `Restore` and
  `ConfirmAllocation` with the incarnation returned, and fails the operation if either call
  fails. A journal without them runs without the allocation ledger (§13.4, `OPS-35`). To record a
  resource plan (`RT-4j`) a journal MAY also implement `BeginPlannedAllocation(ctx, backend,
  operation, resources...)`, used in place of `BeginAllocation`, and for fork children
  `BeginUnpublishedAllocation` with the same arguments; without them the host records no plan, and a
  fork child forks untracked. A journal
  MAY also implement `ReadProto(from_seq)`, returning the records of `LOG-16` with their stored
  protobuf events. The reference host's `Replay` uses it when present (§6.6); otherwise it
  converts the `Read` records, which keep the stored hashes but not field presence, so an audit
  client cannot detect presence-only tampering. A journal MAY also implement both `CurrentFence()`
  and `NewFenceIfCurrent(expected_last_seq, fence)`. `CurrentFence` MUST return the session's
  current fence, including one minted by another host sharing the store, and mints and writes
  nothing. `NewFenceIfCurrent` MUST mint as `NewFence` does (`LOG-11`) if `expected_last_seq` is the
  head and `fence` is the current fence. Otherwise it MUST return the conflict or fenced error
  `Append` would (`LOG-7`, `LOG-12`) and change nothing. The comparisons and the mint are one atomic
  step. Both return an error wrapping `eventlog.ErrDeleted` for a deleted session. The reference
  host uses them in a `Resume` from the session's own checkpoint (`OPS-19`), to snapshot the compute
  again after a failure and to mint the turn's fence only if the journal has not moved, and in every
  `Resume` to check that no peer has fenced before it releases compute (`RT-7`). Without them it
  never takes that snapshot or mints a fence for it, the compute follows `RT-7` without that check,
  and a write between the source check and the mint can still be fenced out by a `Resume` that is
  then refused.
- No conformance test runs a second store. `session/store_test.go` drives the reference host
  through a wrapper that exposes only these interfaces, with and without the optional allocation,
  `ReadProto` and conditional fence methods, and commits a deletion between each operation's lookup
  and its guarded work (§16.2).

## 7. Provenance chain and canonical encoding

### 7.1 Canonical form

- `CHAIN-1`: The canonical bytes of an event MUST be the RFC 8785 (JCS) transform of its
  proto3-JSON form, produced with proto field names (not lowerCamelCase), enum values as names,
  and unpopulated fields omitted. Under proto3-JSON, `int64` is a string and `bytes` is standard
  base64.
- `CHAIN-2`: `content_hash` MUST be:

  ```text
  content_hash = lowercase-hex( SHA-256( JCS({
      "event":     <proto3-JSON(Event)>,
      "prev_hash": <prev_hash string>,
      "seq":       <seq as a decimal string>
  }) ) )
  ```

- `CHAIN-3`: The first record of a session MUST use `prev_hash = ""` (the empty string). Every
  later record MUST use the `content_hash` of the record at `seq - 1`.
- `CHAIN-4`: `fence` is outside the hashed envelope. Copying a record into another session with a
  different fence does not change its hash.
- `CHAIN-5`: Fields that are wire-only MUST NOT be in the journal form and therefore are not hashed:
  `ModelCall.messages`, `ModelCall.tools`, and `ModelCall.tool_choice`. The model input is covered
  by `ModelCall.input_hash` instead (§8.3).
- `CHAIN-6`: A zero `ts` is omitted. `optional` fields keep presence: `ExecutionStart.input_count =
  0` is emitted, an absent count is not.
- `CHAIN-7`: Structured content (`google.protobuf.Struct`: tool args, outputs, `DataPart`) is
  JSON-shaped. Integers above 2^53 inside a `Struct` are not exactly representable; producers
  SHOULD NOT put them there.
- Externalized payloads (`FilePart.uri`, `ReasoningPart.opaque_uri`, `ToolResult.output_uri`)
  carry their own digest field, so the chain covers them by reference. The host does not fetch or
  check the referenced bytes.

### 7.2 Fork lineage

- `CHAIN-8`: A fork child MUST contain the parent's records `1..at_seq` with identical `seq`,
  `prev_hash`, `content_hash`, and event, under the child's own fence, followed by a
  `LIFECYCLE_FORK` record whose `prev_hash` is the parent's `content_hash` at `at_seq`. The chain is
  a tree rooted at the first ancestor.
- The reference host writes `Lifecycle.detail = "parent@<at_seq>"`. The parent uid is recorded in
  session metadata (`parent_uid`, `fork_seq`), not in the detail string. When `Fork` returns a
  compute instance (`RT-4h`), the marker records it in `Lifecycle.compute_instance`; an empty one
  is omitted from the canonical bytes, so a marker without it hashes as before.

### 7.3 Verification

- `CHAIN-9`: A verifier MUST walk records from `seq = 1` with expected `prev_hash = ""`, check that
  each record's `prev_hash` equals the expected value, recompute `content_hash` per `CHAIN-2`, and
  report a mismatch of either as tampering.
- `CHAIN-10`: A verifier MUST recompute hashes from the event content, not trust stored hashes.
- `CHAIN-12`: A host MUST verify a session's records per `CHAIN-9` and `CHAIN-10` before
  reconstruction (§8.5) serves them, recovery (§8.6) re-drives them, `Exec` (§11.4) appends a new
  execution after them, an approval-request repair (`APR-13`) appends to them, or `Fork` (§11.7)
  copies them into a child, or `Sessions.Suspend` uses them to choose a route or take a memory
  snapshot. On a mismatch it MUST refuse before the harness runs, before any model or tool call, and
  before the operation appends anything (for `Suspend`, also before routing or snapshotting; for
  `Fork`, also before the parent is checkpointed and before any child is provisioned, fenced or
  written: copying re-hashes the prefix, so an unchecked copy would turn a changed record into a
  child chain that verifies); the session service reports `DATA_LOSS`. Recovery refuses even when
  its no-op case (`EXE-20`) would apply.
- The reference controller (`controller.ErrJournalTampered`, wrapping `eventlog.ErrTampered`, which
  is `sqlitelog.ErrTampered`) normally verifies the whole journal on its first read and afterwards only the
  records appended since, after checking that the last verified record still has the same seq and
  `content_hash`. A record below that point whose event changes later in the same controller's life
  is not re-checked.
- Memory-tier Resume additionally uses a verified view scoped to one serialized Resume operation,
  not a persistent or cross-session cache. After routing and harness admission, placement reads
  the journal, checks any expected cursor against that read, and verifies/classifies it before
  Restore, allocation tracking, or fencing (`EXE-46`). After Restore and the connected-harness
  checks, the controller reads storage again before Run. It may reuse the preflight's verification
  and projections only when the observed contents match the independent snapshot. If the later
  read no longer contains the verified prefix (truncation or changed contents, including a
  validly rehashed replacement), it refuses with `ErrJournalTampered`, reported as `DATA_LOSS`,
  before Run or a recovery append. An unchanged prefix with appended records verifies the suffix
  before rebuilding projections. Non-cacheable domain values retain detached wire-prefix
  evidence and take full-chain verification. Reads of an unverified suffix do not discard prior
  verified evidence. The controller also checks its own remembered head before view verification
  and advances that checkpoint only on success, preserving mixed-operation checks. The operation
  view is cleared before Run receives its payloads; stateless Resume uses the normal controller
  verification path without snapshot copying.
- In the reference host the check runs in the controller, in placement before it answers an owned
  gate with no decision (`APR-13`: the park and the request repair both refuse, so a tampered parked
  journal is `DATA_LOSS` on `Resume` and input-less `Exec`), and at the start of `Fork`. On `Exec`
  and `Resume` earlier steps still run on unverified records: on `Exec`, approval inspection,
  admission (`Describe`), runtime `Create` and the fence mint; on `Resume`, approval inspection,
  recorded-harness routing and admission, and, on the stateless path, `Restore` and the fence mint.
  Memory-tier Resume instead verifies before Restore as described above. A tampered record that makes
  one of those steps fail is reported with that step's error, not `DATA_LOSS`. `Fork` checks the
  copied records `1..at_seq` before admission, the memory-tier parent snapshot and `SUSPEND`
  (`OPS-25`) and any per-child `Runtime.Fork` (`OPS-24`), and placement checks them before a
  `Suspend` trusts approval evidence for routing or takes a memory-tier snapshot; the controller
  checks the fork prefix again before each child is fenced. `Approve` and the `Replay` RPC (§6.6) do
  not verify; `Replay` returns the stored hashes so the caller can. `GetSession` and the session
  frame `Exec` sends before the
  turn report the stored session row, including `pending_approval`, not journal records, and are not
  gated.
- The chain is unkeyed. `CHAIN-12` catches storage corruption and edits that do not recompute the
  hashes. A journal writer that rewrites an event and recomputes every later hash before any
  trusted observation is not detected. A differing prefix observed within a memory-tier Resume
  operation is refused against its pre-Restore evidence even if the replacement chain verifies.
- `agentctl verify --session UID` reads the reference host's session head and records through the
  Sessions API and verifies that prefix locally, preserving protobuf field presence. It refuses
  sequence gaps, hash/link mismatches, and a prefix shorter than the reported head; it does not run
  a harness or call a model. A captured head of zero verifies the empty prefix without calling
  `Replay`, so later appends are excluded in that case too. This is not an independent external
  head anchor.
- Verification proves internal consistency only. Removing records from the end of a log, or
  replacing the whole log, is not detectable from the log alone; detecting it requires an external
  anchor (for example a recorded head hash), which this draft does not define.
- TODO(spike): Define an external head anchor (signed or published head `content_hash`) so that
  tail truncation is detectable.

### 7.4 Golden vectors

- `CHAIN-11`: A chain verifier MUST reproduce the golden vectors pinned in
  [`canon/canon_test.go`](canon/canon_test.go) and [`hack/verify_chain.py`](hack/verify_chain.py)
  (`python3 hack/verify_chain.py --golden`). They cover an output event, three `EXECUTION_START`
  shapes (opaque config with an int64 cursor above 2^53, `input_count` 0, `input_count` 2), a
  policy-aware start with `model` and `input_count` 0, and an
  output carrying a tool-call part with `Struct` args, each at `prev_hash = ""` and `seq = 1`.
- `hack/verify_chain.py --journal` audits a SQLite journal end to end with an independent Python
  implementation. `hack/verify_chain.sh` runs it against a recorded journal and against a tampered
  copy, which must fail.
- TODO(spike): The independent verifier is exercised on golden vectors and echo-harness journals.
  The tool-call vector pins one exactly representable float (`1.5`). Parity with the Go encoder is
  not verified for floats that are not exactly representable or that serialize in exponent form
  (for example `0.1`, `1e21`), for negative zero (`-0`, which RFC 8785 serializes as `0`), or for
  timestamps with fractional seconds.

### 7.5 Related digests

- The harness registry's `spec_digest` is `sha256:` followed by the lowercase hex SHA-256 of the
  canonical bytes (`CHAIN-1`) of the `HarnessSpec` message (§14).

## 8. Executions

### 8.1 Execution records

- `EXE-1`: Every new execution MUST begin with a host-written `EVENT_EXECUTION_START` record, before
  any `EVENT_INPUT` or effect. It carries the execution's `config` bytes verbatim,
  `resume_from_seq`, `input_count` (always set, including 0), the host-resolved harness name, the
  harness's advertised `version`, and, when the backend reports one, the compute instance the turn
  was placed on (`compute_instance`, `RT-4h`). Policy-enabled executions also record their effective
  default in `ExecutionStart.model` and deliver it in `Start.model`; empty retains pre-policy
  behavior. Replay/resume MUST restore this recorded default, not today's policy default.
- `EXE-2`: The caller's compare-and-swap cursor (§11.4) applies to the `EXECUTION_START` append. If
  it fails, the harness MUST NOT run.
- `EXE-3`: One `EVENT_INPUT` per input message MUST follow `EXECUTION_START`. Each later append in
  the execution is made at the current head under the execution's fence.
- `EXE-4`: Every event the host appends for an execution MUST carry its `execution_id`, except
  records appended while recovering a legacy execution (§8.7), which carry none. The reference
  host generates a random 16-hexadecimal-character id.
- `EXE-5`: A successful execution MUST end with `EVENT_END` (`state = "COMPLETED"`). A failed
  execution ends with a best-effort `EVENT_ERROR` and no `EVENT_END`. An execution that parked at
  an approval gate (§10) ends with neither.
- `EXE-6`: Outside the legacy execution (§8.7), an execution is complete if and only if it has an
  `EVENT_END`. `EVENT_ERROR` does not complete such an execution; a later recovery may still
  finish it. The legacy execution's completion rule is `EXE-29`.
- `EXE-7`: `Start.history` for a new execution MUST be every event before its `EXECUTION_START`,
  with `ApprovalResult.verified_approver` left empty (`APR-8`). The reference host always sends the
  full prior log, including after a memory restore.
- `EXE-45`: Before recording a new execution for a harness that supports run preparation, the host
  MUST prepare the actual Run without invoking the harness or sending `Start`. A preparation failure
  appends no execution records, so the caller may retry `Exec` at the same journal cursor. The
  successful preparation MUST be used for that execution at most once, and MUST be closed unused if
  a record append fails. Only after `EXECUTION_START` and every `INPUT` commit may the host send
  `Start`. Once preparation succeeds, a caller cancellation, send failure or receive failure does
  not prove non-delivery: any recorded execution remains durable and visible in later history under
  `EXE-7` and `EXE-17`.

### 8.2 Effects

The host mediates exactly these harness operations, in the Go SPI as `api.EventSink` and on the
wire as §12 frames: model call, output, tool call, reported tool result, and usage. A harness that
makes model calls without the model call operation is unmediated (§8.8): the host journals its
other operations but never sees those calls.

- `EXE-8`: The host MUST serialize the sink operations of one execution. After the harness's run
  returns, further sink calls MUST fail.
- `EXE-33`: A failed sink operation reaches the harness as an error it can handle only in the Go
  SPI. An in-process `api.Harness` can handle that error and continue, within `EXE-14` (sticky
  divergence), `APR-2` (a park answers every later call), and `LOG-13` (a fenced writer appends
  nothing more). `ControllerFrame` has no error reply, so over `Harness.Connect` the reference
  host ends the invocation on any sink error other than an approval park: it returns that error
  as the run's result and cancels the stream. The harness's pending call fails with the stream,
  nothing it does afterwards is journaled, and the execution fails (`EXE-5`, `EXE-23`). The rules
  below that return an error to the harness, including `EXE-22`, `EXE-30`, `TOOL-6`, and
  `TOOL-10`, therefore fail the execution of a wire harness. An approval park is the exception:
  the host sends `ControllerFrame.park`, waits for `EVENT_PARKED` and the stream's close, and the
  execution ends parked, not failed (`APR-3`, `APR-10`).
- `EXE-9`: There is no mediated clock or randomness operation. A harness that uses wall-clock time
  or randomness to decide its actions is not reconstructible; this is a harness obligation
  (§8.4), not something the host enforces.

### 8.3 Model calls

- `EXE-10`: On the live path the host MUST append `EVENT_MODEL_CALL` (with `input_hash`, a fresh
  call id and `result_correlation = BY_ID`) before invoking the provider, then append the completion
  as `EVENT_OUTPUT` with `model_call_id` present and equal to that call id. `EventSink.Output`
  produces a direct `OUTPUT` with no `model_call_id`. Replay and recovery consume a new call's
  provider result only when the IDs match; an empty or different present ID is sticky divergence.
  A markerless call retains the positional interpretation of pre-v11 journals: an immediately
  following ID-less `OUTPUT` is its completion. This compatibility rule cannot distinguish a
  historical fallback output and therefore does not retroactively repair old ambiguous histories.
- `EXE-11`: `input_hash` MUST cover the full model request: model, messages, params, tool
  definitions, and tool choice. In the reference host it is SHA-256 over the Go JSON encoding of
  `api.ModelRequest`, with later-added fields omitted when empty so older hashes stay stable. It is
  host-internal: only the host that wrote it is required to reproduce it.
- TODO(spike): `input_hash` is not language-neutral. Should it be redefined over canonical bytes
  (`CHAIN-1`) so a journal written by one host implementation can be replayed by another?
- `EXE-34`: For an invocation with a nonempty `ExecutionStart.model`, an empty
  `ModelRequest.model` MUST resolve to that recorded default before hashing, journaling and provider
  dispatch; a nonempty model ID is a per-call override. Each live request, including a trailing
  intent re-driven by Resume, MUST belong to the current configured host allowlist before provider
  IO.
  A rejection MUST be execution-fatal even if the harness catches it: no provider call, no new
  `MODEL_CALL` appended, no later harness effects, best-effort `ERROR` and no `END`. An existing
  trailing `MODEL_CALL` intent remains recorded. The reference Sessions API reports
  `FAILED_PRECONDITION`. This fatal rule prevents an unrecorded handled refusal from making a
  successfully completed execution unreplayable. `ERROR` still does
  not complete a modern invocation (`EXE-6`); retrying Resume rechecks live requests.
- `EXE-35`: Recorded replay/recovery prefixes MUST use the original effective per-call request
  and hash, independent of today's allowlist. Completed effects MUST NOT call a provider again.
  New live effects of a policy-aware invocation face the current policy, if configured. Removing
  policy removes membership checks, not the invocation's recorded default. Invocations with an
  empty recorded default, including markerless journals, retain their old model behavior without
  default resolution or membership checks. Per-call model IDs remain in `ModelCall.model`; their
  format is unchanged. New calls use `ModelCall.id` for the independently generated call-correlation
  token and also declare their result-correlation mode (`EXE-10`).
- `EXE-12`: Model streaming deltas (`ExecUpdate.delta`) MUST NOT be journaled. Exactly one
  `EVENT_OUTPUT` records each finalized completion. Text a harness passes to `Output` is not a
  delta: each call is journaled as its own `EVENT_OUTPUT`.

### 8.4 Determinism invariants

These are named in the reference controller. The numbering is the code's. `I0`, `I1`, and
`EXE-13` assume a mediated harness; §8.8 states what an unmediated harness gets instead. `I3`
concerns host-executed tools and applies to both classes.

- `I0`: On reconstruction replay, each model call the harness re-issues MUST have the same
  `input_hash` as the recorded `MODEL_CALL` at that position, its correlated provider output MUST
  name that call for new records, its output text MUST equal the recorded `OUTPUT` text, and
  reported usage MUST equal the recorded `USAGE` (except in the legacy execution, `EXE-32`). Any
  mismatch is divergence (`ErrReplayDiverged`). Recovery checks served effects the same way, except
  that a `REQUIRES_MEMORY_SNAPSHOT` recovery at a decided approval gate starts serving at the gate
  and does not check the prefix before it (`APR-16`).
- `I1`: Reconstruction replay MUST NOT invoke the model provider or the tool executor. Recorded
  completions and receipts are served from the log.
- `I3`: A host-executed tool intent recorded without a receipt is re-driven on recovery under the
  same recorded call and idempotency key when its executor declares durable dedup for the tool,
  and refused otherwise (§9.3).
- `EXE-13`: A harness MUST be deterministic given its `Start` (config, history, inputs, cursor) and
  the served model and tool results. A harness MUST replay `ReasoningPart` content verbatim. A
  `REQUIRES_MEMORY_SNAPSHOT` harness restored at a decided approval gate continues from its
  restored memory instead and MUST emit the gated call first (`APR-16`).
- `EXE-14`: Divergence MUST be sticky: once detected, every later sink operation in that execution
  fails with the same error, and the execution fails even if the harness swallowed the error.
- `EXE-15`: A reconstruction that consumes fewer recorded effects than the execution recorded MUST
  fail as divergence.

### 8.5 Reconstruction replay

- `EXE-16`: Events MUST be grouped into executions by `execution_id` in first-seen order.
  Lifecycle events are skipped. Any other event without an `execution_id` after the legacy prefix
  (§8.7) is an invalid log.
- `EXE-17`: Reconstruction replay re-runs only completed executions and appends nothing. Failed or
  unfinished executions remain visible in later executions' history. The legacy execution (§8.7)
  is the exception: a log that is only a legacy prefix is replayed whole even if unfinished, and a
  legacy prefix followed by modern executions is replayed up to its last `END` (not at all if it
  has none; an `ERROR` does not count here, unlike `EXE-29`). `EXE-32` defines how the legacy
  execution is replayed.
- `EXE-18`: Before running any harness, reconstruction MUST check the chain (`CHAIN-12`) and every
  selected execution's recorded harness identity (§8.6) and input completeness (§8.6).
- `EXE-19`: Inputs, config, and `resume_from_seq` MUST come from the journal, not from the caller.

### 8.6 Recovery (Resume)

- `EXE-20`: Recovery MUST select the latest execution. If the log has no execution (it is empty or
  holds only `LIFECYCLE` records) or that execution is complete (`EXE-6`; for the legacy
  execution, `EXE-29`), recovery is a no-op once the chain verifies (`CHAIN-12`): it performs no
  harness identity check and no `Describe` of its own. `Resume`'s admission (`RT-1`) still runs
  before recovery.
- `EXE-21`: Recovery serves recorded effects as in §8.5 until they are exhausted, then switches to
  the live path for new effects only. The exception is a `REQUIRES_MEMORY_SNAPSHOT` execution whose
  latest gate is decided without a receipt: recovery serves from that gate (`APR-16`).
- `EXE-22`: Model cut rule, outside legacy recovery (`EXE-30`): if the trailing effect is a
  `MODEL_CALL` with no correlated `OUTPUT` and the re-issued `input_hash` matches, recovery MUST
  invoke the provider once and append the `OUTPUT` after the existing `MODEL_CALL`, carrying that
  call's ID. A hash mismatch is divergence: the provider is not called and no `OUTPUT` is appended
  (the failed run's `EVENT_ERROR`, `EXE-23`, still applies). A non-trailing `MODEL_CALL` without
  `OUTPUT` MUST NOT reach the provider: the re-issued call returns an error to the harness, which is
  not divergence. The execution fails only if the harness does not handle that error; over
  `Harness.Connect` it always fails (`EXE-33`).
  When recovery returns an error for a markerless pre-v11 call without a completion, whether because
  legacy recovery refuses its re-drive (`EXE-30`) or a modern recovery's re-drive fails, the call
  MUST NOT be followed immediately by direct output: later replay would interpret that ID-less
  output as the old call's positional completion. The reference host returns sticky divergence
  before appending it. The harness MAY instead issue a new model call, whose `BY_ID` marker makes
  its later result unambiguous.
- `EXE-23`: Recovery that fails after the harness has started running appends a best-effort
  `EVENT_ERROR`; recovery that succeeds appends `EVENT_END`. Failures raised before the harness
  runs (a chain mismatch `CHAIN-12`, invalid log, incomplete invocation `EXE-24`, harness identity
  `EXE-25`, inherited intent `EXE-26`, an undeclared trailing tool intent `TOOL-10`, an unfinished
  legacy execution without a session uid `EXE-30`) append nothing. A run stopped after an approval
  intent is recorded (a park, or a failure recording the approval request or receipt, §10) appends
  neither `ERROR` nor `END`.
- `EXE-24`: Input completeness, for an execution that has an `EXECUTION_START`: a missing or
  negative `input_count`, an `EVENT_INPUT` with no message, or a count different from the
  committed `EVENT_INPUT` records is an invalid log for a completed or selected execution. A
  trailing execution with fewer inputs than `input_count` is incomplete
  (`ErrIncompleteInvocation`). Both MUST be raised before the harness runs. An execution without
  an `EXECUTION_START` (§8.7) has no completeness check.
- `EXE-25`: Harness identity: a non-empty recorded `ExecutionStart.harness` MUST equal the name the
  host resolved for this run. A non-empty recorded `harness_version` MUST equal the served
  `HarnessDescriptor.version` exactly, and an empty served version is a mismatch. An empty recorded
  version imposes no check.
- `EXE-26`: Recovery of a fork child MUST refuse an unresolved tool intent copied from before the
  child's `LIFECYCLE_FORK` (`ErrInheritedToolIntent`, `FAILED_PRECONDITION`), before `Describe`,
  run, or any append.
- `EXE-46`: Recovery MUST NOT re-enter an ordinary unfinished `REQUIRES_MEMORY_SNAPSHOT`
  execution. Retained or restored RAM may already contain mutations absent from the journal;
  serving recorded effects cannot make re-entry safe. Refuse before `Harness.Run` and without
  appending `ERROR`, `END`, or `RESUME` (`ErrUnsafeMemoryResume`, `FAILED_PRECONDITION`, reason
  `MEMORY_RESUME_UNSAFE`). This applies to both harness classes, identity-less legacy turns,
  zero-effect turns, and receipted approval gates without `END`. The exception is an owned,
  decided, unreceipted gate's continuation (`APR-16`); pending request repair/park and inherited
  intent refusal still perform no Run. Every selected invocation that would Run MUST successfully
  `Describe` its harness, including identity-less legacy recovery. Empty/completed recovery
  retains `EXE-20`. Placement MUST preflight this rule against its admitted memory descriptor and
  verified journal before Restore, allocation tracking, or fencing; the controller MUST repeat
  the classification against its own verified journal and supplied harness. A late refusal can
  follow runtime I/O and retains `RT-7` handling. Neither actor status nor `SnapshotRef.Memory`
  authorizes re-entry. This is not a cross-host execution lease or a rollback of the failed turn.
- TODO(spike): The code labels Resume recovery as invariant `I4`; docs/architecture.md and
  docs/concepts.md use `I4` for "memory restore is not replay" and add an `I5`. Which numbering is
  authoritative?

### 8.7 Legacy journals

v0.1.x hosts journaled no `execution_id` and no `EXECUTION_START`. The reference host reads those
journals by the rules below, which differ from §8.1-§8.6. They also differ from v0.1.x recovery:
v0.1.x `Resume` treated a turn as complete only when an `END` followed its last `INPUT`, so it
re-ran a turn that had ended in `ERROR`. `EXE-29` treats that `ERROR` as completing the legacy
execution, so `Resume` is a no-op for it. A harness invocation for a legacy execution
(reconstruction, or recovery of an unfinished one) also needs a session uid (`EXE-30`, `EXE-32`
and the wire execution id below), which v0.1.x did not. `Resume` of a complete legacy execution
invokes no harness and stays a no-op without one.

- `EXE-27`: The records at the start of the log, up to the first `EXECUTION_START` or the first
  non-`LIFECYCLE` record that carries an `execution_id`, MUST be read as one legacy execution if
  any of them is not `LIFECYCLE`. Only `INPUT`, `MODEL_CALL`, `OUTPUT`, `TOOL_CALL`,
  `TOOL_RESULT`, `USAGE`, `END`, `ERROR`, and interleaved `LIFECYCLE` are allowed in it; any other
  kind is an invalid log. A log that holds only `LIFECYCLE` records has no execution.
- `EXE-28`: If the legacy execution's last non-`LIFECYCLE` record is neither `END` nor `ERROR`
  (an unfinished legacy tail), the record that ends it MUST be an `EXECUTION_START`; any other
  record with an `execution_id` there is an invalid log. Reconstruction, recovery, and `Exec`
  raise it before the harness runs and append nothing; `Exec` and `Resume` fail
  `FAILED_PRECONDITION`. An `EXECUTION_START` supersedes an unfinished legacy tail: `Exec` on such
  a log starts a new execution and never recovers the tail.
- `EXE-29`: Recovery selects the legacy execution only when no modern record follows it. For
  recovery, the legacy execution is complete if it has no `INPUT`, or if an `END` or an `ERROR`
  follows its last `INPUT`; recovery of a complete legacy execution is a no-op (`EXE-20`). An
  `ERROR`, including one appended by a failed legacy recovery, therefore ends the legacy
  execution, and a later `Resume` does not retry it.
- `EXE-30`: Recovery of an unfinished legacy execution MUST use only its last `INPUT` as
  `Start.inputs` and every record before that `INPUT` as `Start.history`, with empty `config` and
  `resume_from_seq` 0. It serves the `MODEL_CALL`, `OUTPUT`, `TOOL_CALL`, and `TOOL_RESULT`
  records after that `INPUT` as in §8.5 and re-drives or refuses a trailing tool intent
  (`TOOL-10`). It differs from modern recovery as follows:
  - Recorded `USAGE` is not an effect. Served completions carry no usage, and a harness `Usage`
    call is accepted without comparison while recorded effects remain and journaled after they
    are exhausted.
  - A trailing `MODEL_CALL` without `OUTPUT` is not re-driven (`EXE-22` does not apply), whether it
    is markerless or `BY_ID`: the re-issued call returns an error to the harness and the provider is
    not called. If the call is markerless and the harness handles that error, direct output
    immediately afterwards MUST be refused as sticky divergence before append because replay would
    interpret it as the old call's positional completion. This refusal does not apply after a
    `BY_ID` call because replay never consumes an ID-less direct output as its result. The harness
    MAY instead issue a fresh model call, whose `BY_ID` marker makes a later result unambiguous. If
    the run fails (over `Harness.Connect` it always does, `EXE-33`), its `ERROR` completes the legacy
    execution (`EXE-29`).
  - A `REQUIRES_APPROVAL` tool call that passes `APR-1` is refused (`ErrInvalidApprovalCall`)
    before any append; `APR-2` does not apply.
  - Records it appends carry no `execution_id` (`EXE-4`).
  - Without a session uid it fails (`ErrMissingSessionUID`) before the harness runs and appends
    nothing.
- `EXE-32`: Reconstruction runs the replayed legacy prefix (`EXE-17`) as one invocation, as v0.1.x
  did: `Start.inputs` is every legacy `INPUT` in it, `Start.history` is that prefix itself, and
  `config` and `resume_from_seq` are empty. Recorded `USAGE` is neither served nor compared. A
  legacy log with more than one turn can therefore fail reconstruction as divergence.
- The reference host derives a wire execution id for a legacy execution
  (`legacy-` + hex SHA-256 over the session uid, `seq`, and canonical event) and never journals it.
  Reconstruction derives it from the first legacy `INPUT` (or the first non-`LIFECYCLE` record
  when there is none); recovery derives it from the last `INPUT`, so retries keep the same id.
  Without a session uid, reconstruction fails like recovery of an unfinished legacy execution
  (`EXE-30`).
- `EXE-31`: An execution whose records carry an `execution_id` but that has no `EXECUTION_START`
  (written by unreleased hosts between v0.1.2 and the start marker) is otherwise a modern
  execution: `EXE-6` decides completion and §8.6 applies. It is read with defaults: empty
  `config`, `resume_from_seq` 0, no recorded harness identity (`EXE-25` imposes no check;
  recovery routes as in `OPS-8`), and no input-completeness check (`EXE-24`). An
  `EXECUTION_START` that is not the first record of its execution, or that has no payload, is an
  invalid log.

### 8.8 Harness classes

Every harness belongs to one of two classes, set by where its model calls originate. The author
declares the class in `HarnessDescriptor.harness_class`; the host trusts that declaration because it
cannot observe a model call that does not reach it. `HARNESS_CLASS_UNSPECIFIED`, omitted by harnesses
from before the field existed, is read as `MEDIATED` for compatibility. A new harness SHOULD declare
its class. A wire value the host does not understand is not read as `MEDIATED`: reconstruction replay
fails closed. The class concerns model calls only; tool `Mediation` (§9.1) is independent of it.

- `EXE-36`: A **mediated** harness makes every model call through the model call operation
  (`EventSink.Model` in the Go SPI, `EVENT_MODEL_CALL` on the wire). The host makes the call with a
  credential it holds and journals it (`EXE-10`). Rules about model calls elsewhere in this
  specification describe calls made through the model call operation, by either class.
- `EXE-37`: A harness that makes any model call outside the model call operation is
  **unmediated**. Those calls originate in its own compute and leave through the runtime's
  egress. An agent CLI that calls its provider itself, such as Claude Code, is an example.
- `EXE-38`: An unmediated harness MUST declare `REQUIRES_MEMORY_SNAPSHOT` (§13.1). Its conversation
  state lives in its compute, and the log, which holds no record of the model calls it makes outside
  the model call operation, cannot rebuild that state. The reference host rejects an explicitly
  `UNMEDIATED` descriptor with any other tier before compute or `Harness.Run`, and before any record
  of an execution it would start. An ordinary `APR-13` call-only repair may append
  `APPROVAL_REQUEST` without admission; an override on a memory-capable backend performs the
  override admission before repair. Admission after a decision still refuses the contradictory
  descriptor before compute or `Harness.Run`.
- `EXE-39`: An unmediated harness reports what its model produced on a call outside the model
  call operation through the output, reported tool result (`TOOL-2`), and usage operations. On the
  live path the host journals each report as given: no `MODEL_CALL` precedes such an `OUTPUT`, and
  nothing ties the report to a provider response.
- `EXE-40`: The value of the provider credential an unmediated harness uses MUST NOT enter the
  harness's compute: not its environment, its filesystem, its memory, or a snapshot of any of
  them. The harness holds only a placeholder, which the runtime's egress replaces with the
  credential on the way to the provider. The host takes no part in that exchange and cannot check
  it (§17).
- `EXE-41`: For each model call it makes outside the model call operation, an unmediated harness
  gives up what rests on the host making the call. A call it makes through the model call operation
  is handled as for a mediated harness: the host applies the model policy and journals the call
  (`EXE-10`).
  - Host-bounded spend. For a mediated harness every model call passes through the host, which
    applies the model policy (`EXE-34`, `EXE-35`) and is the place a deployment can bound spend;
    the reference host enforces no call, token, or cost budget. The host neither sees nor limits
    an unmediated harness's calls outside the model call operation, and the policy and recorded
    default do not apply to them. Spend on those calls is bounded only by the harness, the
    runtime's egress, and the provider account.
  - Model-call audit. No `MODEL_CALL` or `input_hash` is journaled for those calls. The log holds
    what the harness reported, not what the provider received or returned.
  - Replay. `I0`, `I1`, `EXE-13`, and the model cut rule (`EXE-22`) do not hold for those calls.
    Reconstruction replay (§8.5) of an unmediated execution is not supported: re-running the
    harness calls the provider again and diverges (`I0`) unless the new output repeats the recorded
    text. The reference controller reads the supplied harness's current declaration and refuses
    `UNMEDIATED` before its first run; omission retains the legacy mediated behavior, so the
    declaration must be truthful. Reading the log with the `Replay` RPC and verifying the chain
    (§7.3) are unaffected.
- `EXE-42`: An unmediated harness MUST NOT continue or re-run an interrupted execution. The host
  refuses ordinary memory-tier recovery before Run (`EXE-46`). For callers using older hosts or
  invoking a harness directly, a harness given a `Start` whose `execution_id`
  names an execution it already started MUST fail the run without calling its model, so the
  execution stays incomplete (`EXE-23`), and the caller re-prompts with a new `Exec` (§11.4), which
  starts a new execution. The exception is an execution the harness left parked at an approval
  gate: recovery at the decided gate (`APR-16`) continues it from memory with the gated call, as
  for any `REQUIRES_MEMORY_SNAPSHOT` harness.
- TODO(spike): How does an unmediated harness recognize recovery of an execution that its restored
  memory holds no record of, and can a session reach that state past `RT-4h` and `RT-4i`?
- `EXE-43`: Mid-turn memory loss. If an unmediated harness loses its compute, and with it its
  memory, while an execution runs, that `Exec` fails: the host journals a best-effort `EVENT_ERROR`
  (`EXE-5`) and does not continue the execution, then or on a later `Resume` (`EXE-42`). The user
  re-prompts. Once the compute that held the memory is gone (`RT-4e`), or replaced on a backend
  that records `ComputeInstance` (`RT-4h`, for example `runtime/substrate`), every later `Exec` and
  `Resume` on the session fails `FAILED_PRECONDITION`, so the re-prompt goes to a new session; the
  failed session's log stays readable. When the compute and its memory are known to survive, or
  preparing the harness Run failed so no execution was recorded (`EXE-45`), the re-prompt is an
  `Exec` on the same session. Cancellation after a successful preparation, or a stream failure once
  sending begins, does not prove that memory survived or that the harness did no work; any recorded
  attempt remains in later history. An unmediated harness with no state for a session whose history
  records an earlier execution MUST fail the run as possible state loss rather than start an empty
  conversation.
- `EXE-44`: Wrapper delegation. When a host-side wrapper performs work before delegating to an
  unmediated harness, a recorded execution that the wrapper positively knows was not delegated MUST
  be omitted in full from `Start.history` on later calls to that underlying harness. This is a
  derived inner call: the outer journal and the `Start.history` the host sends the wrapper remain
  unchanged under `EXE-7` and `EXE-17`. Absence of an event emitted by the underlying harness is not
  proof that delegation did not occur: it may have changed memory or called its provider before
  emitting one. If delegation or delivery is uncertain, the wrapper MUST retain the execution.
- TODO(spike): How long does a reference substrate `Exec` take to fail after the session's actor
  dies mid-turn, and is the failure the stream's end or a router timeout?

## 9. Tool execution and receipts

### 9.1 Modes

| `Mediation` | Who executes | What the host records |
|---|---|---|
| `MEDIATION_CONTROLLER_MEDIATED` | host executor | `TOOL_CALL` intent, then `TOOL_RESULT` receipt |
| `MEDIATION_REQUIRES_APPROVAL` | host executor, after a decision | `TOOL_CALL`, `APPROVAL_REQUEST`, decision, receipt (§10) |
| `MEDIATION_IN_HARNESS_REPORTED` | harness | `TOOL_RESULT` only, as reported |

- `TOOL-1`: The tool-call effect MUST accept only `CONTROLLER_MEDIATED` and `REQUIRES_APPROVAL`.
  `UNSPECIFIED`, `IN_HARNESS_REPORTED`, or an unknown value MUST be rejected
  (`ErrUnmediatedToolCall`) before anything is recorded. There is no defaulting of an unset
  mediation.
- `TOOL-2`: A harness that executes a tool itself MUST report the result as `EVENT_TOOL_RESULT`
  (`Report` in the Go SPI). The host appends it as given, records no intent, and sends no reply.
- `TOOL-3`: A reported result MUST NOT carry approval sequence numbers and its `code` MUST be
  `CODE_UNSPECIFIED` or `EXECUTOR_ERROR`; it MUST NOT target an approval-gated call id.

### 9.2 Host-executed tools

- `TOOL-4`: A host-executed call MUST carry a non-empty `idempotency_key`. A call without one MUST
  be rejected (`ErrMissingIdempotencyKey`) before `TOOL_CALL` is recorded.
- `TOOL-5`: The host MUST append `TOOL_CALL`, then call the executor with the session uid as scope,
  then append `TOOL_RESULT` with `id` set to the call id. A host MUST NOT run a tool executor
  without a non-empty session uid.
- `TOOL-6`: For an ordinary host-executed call, an executor that returns a transport error leaves
  the intent without a receipt; the error is returned to the harness (over `Harness.Connect` it
  ends the invocation, `EXE-33`) and no `TOOL_RESULT` is written. An approved
  `REQUIRES_APPROVAL` call is different: an executor error becomes a durable receipt with
  `code = EXECUTOR_ERROR` and `is_error` set (§10), unless the host ended the recovery (`APR-14`).
  A refusal from the host's pre-dispatch policy hook is not an executor error (§9.4).
- A reference host with no tool executor configured records `TOOL_CALL`, then fails the call ("no
  tool executor configured") and the execution ends with `EVENT_ERROR`. The intent stays without a
  receipt, as in `TOOL-6`.
- `TOOL-7`: An ordinary receipt MUST NOT carry approval fields, and its code MUST be
  `CODE_UNSPECIFIED` or `EXECUTOR_ERROR`, or `POLICY_DENIED` with `is_error` set when the host wrote
  it (`TOOL-16`).

### 9.3 At-most-once and re-drive

- `TOOL-8`: On reconstruction or recovery, a re-issued call MUST match the recorded `TOOL_CALL` in
  `id`, tool name, mediation, `idempotency_key`, and normalized args, or fail as divergence before
  any effect. Args the journal form cannot represent are divergence.
- `TOOL-9`: A recorded call with a receipt MUST be answered from the receipt; the executor MUST NOT
  be called. A receipt whose `id` differs from the call is divergence.
- `TOOL-10`: A trailing host-executed `TOOL_CALL` without a receipt, other than an approval-gated
  call (§10.4), MUST be re-driven on recovery with the recorded call (same `idempotency_key`) and
  the same session uid only when the executor declares durable dedup for that tool (`TOOL-11`).
  Otherwise recovery MUST refuse it (`ErrUnansweredToolCall`, `FAILED_PRECONDITION`: "tool call has
  no recorded result; repeating it could repeat the action") after the chain check (`CHAIN-12`) and
  `EXE-26` and before the controller's own `Describe`, run, or any journal append, so a later
  stateless recovery with a declaring executor can still re-drive it after admission. Declaring
  durable dedup does not make ordinary interrupted memory-tier re-entry safe (`EXE-46`). If
  admission saw a stateless descriptor but the supplied harness requires memory, this refusal
  can precede the controller's tier check; a declaring executor then reaches `MEMORY_RESUME_UNSAFE`
  instead of running the turn. A journal that fails `CHAIN-12` is
  refused as tampered whether or not the tool is declared, and its call is never re-driven. A host
  may act before that refusal without appending: the reference `placement.Placer.Resume` admits
  through the backend's `Describe`, restores compute, and may `Describe` a connected harness first.
  The reference host declares per tool name (`controller.WithDurableDedup`,
  `placement.WithDurableDedup`); the stock daemon declares its `durable_dedup: true` routes and the
  tools it refuses before dialing ([tool executors](docs/tool-executors.md)). With no executor
  configured it does not refuse: the re-issued call fails as on the live path (§9.2). A non-trailing
  `TOOL_CALL` without a receipt MUST NOT be re-executed: the re-issued call returns an error to the
  harness, which is not divergence. The execution fails only if the harness does not handle that
  error; an in-process harness that handled it originally can continue and complete. Over
  `Harness.Connect` the execution fails (`EXE-33`).
- `TOOL-11`: An executor that declares durable dedup for a tool MUST deduplicate its calls on
  (session uid, `idempotency_key`) and MUST NOT repeat the external effect for a key it has already
  applied, or the tool MUST be safe to repeat (read-only or naturally idempotent). The host
  re-drives on every recovery that finds a declared intent unresolved, so at-most-once holds only
  if the declaration is true. First attempts and served receipts do not consult the declaration.
- `TOOL-12`: `idempotency_key` is unique only within a session. Inherited intents across a fork are
  refused (`EXE-26`) rather than re-driven in the child.
- `IN_HARNESS_REPORTED` tools have no intent record and therefore no host re-drive or at-most-once
  guarantee. On reconstruction a reported result consumes the next recorded `TOOL_RESULT` without
  comparing its content.
- TODO(spike): Should reconstruction compare a re-reported `IN_HARNESS_REPORTED` result with the
  recorded one, as it does for output text?

### 9.4 Pre-dispatch policy

- `TOOL-13`: A host MAY install a pre-dispatch policy hook (`controller.WithToolPolicy` or
  `placement.WithToolPolicy` in the reference host). Without one, dispatch is unchanged. The hook
  runs on every executor dispatch, after the host's own checks and right before the executor: for an
  ordinary host-executed call after its `TOOL_CALL` is appended, live or re-driven (`TOOL-10`), and
  for an approved `REQUIRES_APPROVAL` call after the `APR-14` hash check. It does not run for a
  denied decision, a call answered from its receipt (`TOOL-9`), reconstruction replay, a reported
  result, or a host with no executor. Its input is the session uid, the execution id, a copy of the
  call in its journaled form, the verified caller of the `Exec` or `Resume` that dispatches the call
  (empty when authentication is off, §17), and, for an approved call, the committed decision,
  including its `verified_approver` (`APR-8`), and its sequence. The hook is host code, not a
  harness, so `APR-8`'s clearing does not apply to it. It does not receive the decision's
  `Event.actor`, which is caller-supplied. The hook MUST NOT be able to change the call it judges:
  the reference host rebuilds the arguments from the JSON form the `TOOL_CALL` records. Without
  asking the hook, it refuses as a transient refusal (`TOOL-15`) a call whose arguments that form
  cannot represent, and a call whose arguments that form changes, read as the host's typed values or
  as their JSON encoding: an integer with more than 53 significant bits, such as 2^53+1, however it
  is spelled; a decimal number below 2^53 whose value differs from the shortest JSON text of the
  64-bit float the form records, such as `0.30000000000000001` recorded as 0.3; a 32-bit float whose
  JSON text reads as a different 64-bit number, such as 1e20; or a string that is not valid UTF-8.
  The hook would judge one value while the executor receives another. It does not refuse another
  spelling of the recorded value, such as `3e-1` for 0.3, or a nil list or map recorded as an empty
  one. It also refuses a value it cannot compare with that form: a Go struct that its JSON encoder
  writes field by field, and a value or non-string map key whose type supplies its own encoding (a
  Go `MarshalJSON` or `MarshalText` method, as `time.Time` and `big.Int` do), since the form records
  only that encoding while the executor receives the typed value. Below 2^53 in magnitude, a hook
  compares a 64-bit float argument as its JSON value, the shortest decimal that reads back as that
  float (Go's `strconv.FormatFloat(f, 'g', -1, 64)`), not as its exact binary expansion. At or above
  2^53 every such float is an integer and the host dispatches only an argument with exactly that
  value, so the hook reads it exactly: 2^60 is 1152921504606846976, not the 1152921504606847000 its
  shortest text gives.
- `TOOL-14`: The hook returns allow, a transient refusal, or a definitive refusal. Allow calls the
  executor as if no hook were installed. The reference host treats a verdict it does not know,
  including an unset one, as a transient refusal. This specification defines no policy language.
- `TOOL-15`: A transient refusal (a credential refresh failed, a provider is down) MUST NOT call
  the executor and MUST NOT write a receipt. On an ordinary call it is handled as an executor
  transport error (`TOOL-6`): the error goes to the harness and the intent stays without a receipt,
  so recovery re-drives it only under `TOOL-10`; if the refusal ends the execution, the reference
  service reports `FAILED_PRECONDITION`. On an approved call it is an exception to `APR-14`:
  the host writes no receipt, `ERROR` or `END`, the decision stays recoverable, and the call fails
  with `FAILED_PRECONDITION` (`controller.ErrToolPolicyRefused`), as for a missing executor. The
  next recovery asks the hook again.
- `TOOL-16`: A definitive refusal (a grant was revoked, policy says no) MUST NOT call the executor
  and MUST append a `TOOL_RESULT` receipt with the call id, `code = POLICY_DENIED` and `is_error`
  set; on an approved call it also carries the approval sequences (`APR-12`). The reference host
  sets `content` to the fixed text "Tool execution refused by host policy." and puts the hook's
  reason in `error`, which is journaled and sent to the harness, so the reason must not carry
  secrets. The receipt is returned to the harness as a result, not an error, and later recovery and
  replay serve it (`TOOL-9`) without asking the hook or calling the executor. Only the host writes
  `POLICY_DENIED`: an executor result or a harness report carrying it MUST be rejected
  (`ErrApprovalReceiptReport`) before any receipt is written, at both dispatch sites, and MUST NOT
  be rewritten to another code. On an ordinary call the error goes to the harness as for `TOOL-6`.
  On an approved call the host writes no receipt, `ERROR` or `END` for that result, the call fails
  with `FAILED_PRECONDITION`, and the decision stays recoverable: the next recovery calls the
  executor again under the same key, so an executor that applied the effect before returning the
  code must deduplicate on that key (`TOOL-11`) or the effect can repeat.

## 10. Approvals

### 10.1 Gate

- `APR-1`: The approval gate applies to `STATELESS_REPLAY` and `REQUIRES_MEMORY_SNAPSHOT`
  harnesses. A `REQUIRES_APPROVAL` call from an in-process harness that declares any other tier,
  including none (the empty Go value), MUST be refused before an effect (`ErrApprovalUnavailable`),
  and so MUST recovery or reconstruction of an execution holding an approval record. A wire harness
  that omits its tier or sends an unknown one is read as `STATELESS_REPLAY` (`WIRE-3`), so its call
  gets the gate.
- `APR-2`: A live `REQUIRES_APPROVAL` call MUST have a non-empty, unused call id and a non-empty
  `idempotency_key`. The host MUST append `TOOL_CALL`, then `APPROVAL_REQUEST{tool_call_id}`, then
  park the execution. Every later sink call in that execution returns the park.
- `APR-3`: A parked execution MUST append neither `EVENT_END` nor `EVENT_ERROR`. The host then
  closes the harness connection, takes an external snapshot (§13.3), and appends
  `LIFECYCLE_SUSPEND` under the execution's fence before reporting success.
- `APR-4`: Only the host MAY write `APPROVAL_REQUEST` and `APPROVAL_RESULT`. A harness that emits
  either, or `EXECUTION_START`, or an unsolicited `EVENT_PARKED`, MUST fail the execution.

### 10.2 Decisions

- `APR-5`: `Approve` MUST be `INVALID_ARGUMENT` when `session`, `execution_id`, or `tool_call_id`
  is empty, `request_seq <= 0`, or `approved` is absent. An unknown session is `NOT_FOUND`.
  Opt-in authorization (§17) precedes validation and hides inaccessible sessions as
  `PERMISSION_DENIED`, subject to the earlier deletion exclusion (`OPS-30`).
- `APR-6`: A decision MUST target the selected request: the last gated call of the latest
  execution, owned by this session (not copied before a `LIFECYCLE_FORK`), not completed, and
  without a receipt. Otherwise `FAILED_PRECONDITION`.
- `APR-7`: An exact retry (same tuple, `approved`, `reason`, identity, and verified approver) MUST
  return the existing `APPROVAL_RESULT` record and append nothing, even after resolution, unless the
  session is deleted (`OPS-34`). A changed decision MUST be `FAILED_PRECONDITION` and never
  overwrites. The verified approver is compared exactly, issuer and subject, so the same tuple from
  a different verified caller is a changed decision, as is an authenticated retry of a decision
  recorded without an approver, or an unauthenticated retry of one recorded with an approver.
- `APR-8`: A new decision MUST mint a fence and append `APPROVAL_RESULT{tool_call_id, approved,
  reason, request_seq, verified_approver}` with `Event.actor` set from the request's identity, at
  the head observed when the request was selected. `verified_approver` is the issuer and subject the
  host's caller authentication verified for this `Approve` call (Go `authn.Caller`), and MUST NOT
  be taken from any request field; it is empty when the host did not authenticate the caller, and
  the host MUST NOT append one with only issuer or only subject. An opt-in enforcing Go service
  (§17) ignores the request actor, normalizing it to empty before append and retry comparison.
  `verified_approver` is audit state that no harness receives: the host leaves it empty in
  `ControllerFrame.approval` (`APR-11`), in the decision a Go harness receives with a receipt, and
  in every `APPROVAL_RESULT` it sends in `Start.history` (`EXE-7`) on `Exec`, `Resume` and replay.
  The journaled record keeps it.
- `APR-9`: `Approve` MUST NOT resume compute or call the executor. The caller calls `Resume`.
- No expiry or automatic decision applies, and the optional pre-dispatch policy hook (§9.4) runs
  when recovery dispatches the call, not at `Approve`. The default service has no decision
  authorization; an enforcing Go service requires independent read and approve permissions.

### 10.3 Wire handshake

- `APR-10`: While a request is unresolved, the host sends `ControllerFrame.park` with the
  `ApprovalRef`. The harness MUST check the session, execution, call, and `request_seq > 0`, stop
  the run, send exactly one matching `EVENT_PARKED`, and close its sending side without
  `EVENT_END`. The host MUST treat anything else as a failed exchange; the durable request remains
  recoverable.
- `APR-11`: On decided recovery or replay, the host MUST send `ControllerFrame.approval` before the
  correlated `ControllerFrame.tool` receipt, even when the receipt already exists.
- `APR-12`: Receipt rules, enforced by both sides:
  - `approval_request_seq` equals the decision's `request_seq`, and `approval_decision_seq > 0`
    identifies the committed decision in the same session;
  - a denial is `APPROVAL_DENIED` or `NOT_EXECUTED` with `is_error = true`, and the executor MUST
    NOT have been called;
  - an approval is `CODE_UNSPECIFIED` with `is_error = false`, `EXECUTOR_ERROR` with
    `is_error = true`, `POLICY_DENIED` with `is_error = true`, in which case the executor MUST
    NOT have been called (`TOOL-16`), or `OUTCOME_UNKNOWN` with `is_error = true`, which makes no
    claim about the executor (`APR-18`).
  - Only `CloseApproval` writes `NOT_EXECUTED` and `OUTCOME_UNKNOWN` (`APR-18`). A harness report
    carrying either, and an executor result carrying either for an ordinary host-executed call,
    MUST be rejected (`ErrApprovalReceiptReport`) before any receipt is written, and a host MUST
    NOT relay either as the reply to an ordinary call. An executor result carrying either for an
    approved call, whatever its `is_error`, is an executor failure and becomes an `EXECUTOR_ERROR`
    receipt with `is_error = true` (`APR-14`), so a close code never comes from an executor.

### 10.4 Recovery

- `APR-13`: `Resume` (or input-less `Exec`, §11.4) on an owned gate with no decision MUST return
  the current session without runtime IO. If only `TOOL_CALL` was committed before a crash, the host
  MUST first mint a fence and append the missing `APPROVAL_REQUEST`. When that turn ran on an
  override (`OPS-7`) and its backend has `memory_snapshot`, the host first runs admission (`RT-1`)
  on the override's harness, before the fence: an admission error fails the call, and a
  `REQUIRES_MEMORY_SNAPSHOT` harness is `FAILED_PRECONDITION`.
- `APR-14`: After a decision, recovery MUST use the recorded invocation (harness, config, inputs,
  cursor) and snapshot reference. A denial writes an `APPROVAL_DENIED` receipt without calling the
  executor. An approval calls the executor with the recorded call, whether or not the executor
  declares durable dedup for the tool (`TOOL-10` does not apply); an executor failure becomes a
  durable `EXECUTOR_ERROR` receipt. An executor result carrying `POLICY_DENIED` is not an executor
  failure: it is rejected without a receipt (`TOOL-16`). The pre-dispatch policy hook, if one is
  installed, runs after the hash check below and before the executor (§9.4). The decision binds that
  call through the chain: its `request_seq` names the request that follows the call's `TOOL_CALL`
  record, whose `content_hash` covers the canonical args. Before calling the executor, the host MUST
  recompute that `content_hash` over the call it is about to send and, on a mismatch, call nothing,
  write no receipt and fail as a chain failure (`CHAIN-12`, `DATA_LOSS`). When the executor fails
  with an error instead of a result, the reference host sets the receipt's `content` to the fixed
  text "Tool execution failed." and keeps the error text in `error`; a result the executor returns
  with `is_error = true` keeps the `content` it returned. A result carrying a close code with
  `is_error = false` claimed success, so the reference host discards it as it does a failed call's
  partial result: the receipt's `content` is the same fixed text and its `error` is the result's
  `error`, or the fixed text "tool executor returned a result code only the host writes" when that
  is empty (`APR-12`); no other field of that result is kept. An error the host caused by ending the
  recovery is not an executor failure: either the context the recovery runs under is done and the
  executor returned that context's error, or that context's deadline has passed and the executor
  returned a deadline error (a deadline enforced by I/O can surface just before the context reports
  it). The host MUST NOT write a receipt, `ERROR` or `END` for it, and returns the context error, so
  the decision stays recoverable as after a crash and the next recovery calls the executor again
  with the recorded call. The host decides by the recovery context's state when the executor
  returns, not by which context ended the call, and matches the error by kind. An error returned
  while the recovery context is live and before its deadline MUST become an `EXECUTOR_ERROR`
  receipt, including the error from cancelling a context the harness narrowed for that one call
  (`api.Harness`) or from its deadline. A cancellation error returned after the recovery context was
  cancelled, or a deadline error returned after its deadline passed, MUST NOT be receipted, even
  when that per-call deadline expired first. Any other error MUST become an `EXECUTOR_ERROR`
  receipt, including one unrelated to either context returned after the recovery ended. A missing
  executor is `FAILED_PRECONDITION` and leaves the decision recoverable. A transient policy refusal
  (`TOOL-15`) and an executor result carrying `POLICY_DENIED` (`TOOL-16`) are the exceptions to the
  receipt rules above: each is `FAILED_PRECONDITION`, writes no receipt and leaves the decision
  recoverable. A definitive policy refusal writes a `POLICY_DENIED` receipt instead of calling the
  executor (`TOOL-16`).
- `APR-15`: An inherited unresolved gate (copied by a fork) MUST be refused with
  `FAILED_PRECONDITION`. A reference inherited through fork cannot authorize an effect in the child.
- `APR-16`: A `REQUIRES_MEMORY_SNAPSHOT` harness restored at a decided gate continues from memory
  and does not re-emit the execution's prefix. When the latest execution's selected gate is
  decided without a receipt, recovery of such a harness MUST serve from that gate's `TOOL_CALL`,
  not from the execution's first effect (`EXE-21`), and is otherwise unchanged:
  - The gate's `TOOL_CALL`, `APPROVAL_REQUEST` and `APPROVAL_RESULT` MUST be the last effects of
    the execution (`ERROR` is not an effect); otherwise the log is invalid and recovery fails
    before the harness runs.
  - The harness's first sink call MUST be the gated call, matched as in `TOOL-8` (id, name, args,
    mediation, key). Any other first call, or a run that succeeds without one, is divergence
    (`ErrReplayDiverged`, `EXE-14`): no receipt is written, one `ERROR` is appended, and the
    decision stays recoverable. A run that fails before any sink call keeps its own error.
  - A denial returns the `APPROVAL_DENIED` receipt without calling the executor; an approval is
    host executed (`APR-14`). Later effects take the live path.
  - Call ids recorded before the gate stay used (`APR-2`, `TOOL-3`) although they are not served.
  - A memory-tier gate that already has its receipt but no execution `END` is refused before Run
    (`EXE-46`), as is ordinary unfinished legacy memory recovery. Reconstruction replay is
    unchanged. Gate continuation relies on the harness's re-entry contract: the first sink call
    check cannot detect private RAM mutations before that call and does not roll back failed retries.
- Requests and snapshots are retained indefinitely.

### 10.5 Close

`CloseApproval` lets the session owner end a gate the harness can no longer re-issue (its code
changed, or the turn is abandoned), so the session can take a new turn (`OPS-14`). It writes host
records only.

- `APR-17`: `CloseApproval` MUST be `INVALID_ARGUMENT` when `session`, `execution_id`, or
  `tool_call_id` is empty or `request_seq <= 0`. An unknown session is `NOT_FOUND`. Opt-in
  authorization (§17) precedes validation as for `APR-5`, checking read and then `approval.close`.
  The tuple MUST name a journaled `APPROVAL_REQUEST` the session owns; a tuple that names none
  (including a call-only cut, `APR-13`), an inherited request (`APR-15`), or, when the call has no
  receipt, a request that is not the selected one (`APR-6`) is `FAILED_PRECONDITION`, as is a
  deleted session, even for a retry (`OPS-34`). A journal that fails hash-chain verification is
  `DATA_LOSS` (`CHAIN-12`). Contention (`OPS-1`, `OPS-2`), an append CAS conflict, or a superseded
  fence is `ABORTED`. None of these writes anything.
- `APR-18`: When the call already has a receipt, from any writer and with any code, the host MUST
  return its `APPROVAL_RESULT` and `TOOL_RESULT` records, minting no fence and appending nothing, so
  a retry returns the first close's records. Otherwise it MUST mint one fence and append, starting
  at the head it read when it selected the gate:
  - undecided: `APPROVAL_RESULT{tool_call_id, approved = false, reason = "approval closed",
    request_seq, verified_approver}`, with `verified_approver` set from the caller as `APR-8`
    defines it and `Event.actor` empty, then, after that record, a `NOT_EXECUTED` receipt;
  - denied: a `NOT_EXECUTED` receipt;
  - approved: an `OUTCOME_UNKNOWN` receipt. The journal cannot prove the executor never ran (a
    cancelled recovery, a crash after dispatch, another host's recovery in flight), so the receipt
    makes no claim either way. It revokes the approval for later recovery but cannot stop a call
    another host has already dispatched; that host's receipt append then fails (`LOG-13`).

  Each receipt carries the call id, `approval_request_seq`, `approval_decision_seq` and
  `is_error = true`. The reference host sets `content` and `error` to the fixed text "Tool call was
  closed without running." (`NOT_EXECUTED`) or "Tool call was closed; whether it ran is unknown."
  (`OUTCOME_UNKNOWN`). The fixed reason marks a host close in the audit record; an `Approve` denial
  that supplies the same reason cannot be told apart from one. A denied or approved close writes
  only a `TOOL_RESULT`, which has no identity field, so the journal does not record who closed it.
  If the undecided case's receipt append fails after its denial committed, the gate is denied: a
  retry writes the `NOT_EXECUTED` receipt, or returns the `APPROVAL_DENIED` receipt a recovery
  wrote in the meantime. After a close, `Approve` of the gate is `FAILED_PRECONDITION` unless it is
  an exact retry of the recorded decision (`APR-7`). `CloseApproval` MUST NOT call the executor,
  the pre-dispatch policy hook (§9.4), a harness, or the runtime.
- `APR-19`: After a close the call has a receipt, so `Exec` with inputs MUST be admitted (`OPS-14`).
  The host appends no `EVENT_END` for the closed execution, so `Resume` or input-less `Exec`
  re-drives it: a harness that re-issues the call is served the decision and receipt (`APR-11`) and
  can finish the turn; a harness that diverges fails that recovery (`ErrReplayDiverged`) and `Exec`
  stays admitted. A `REQUIRES_MEMORY_SNAPSHOT` harness is the exception: recovery of the receipted
  unfinished execution is refused before Run (`EXE-46`), even if the gate is its first effect.
  `Exec` with inputs remains available but does not roll back earlier RAM mutations or effects. `CloseApproval` does not
  resume compute; the caller calls `Exec` or `Resume`.
  TODO(spike): Should a close also end the closed execution with `EVENT_END` or `EVENT_ERROR`?

## 11. Session lifecycle operations

### 11.1 Concurrency

- `OPS-1`: A host MUST serialize, per session, `Exec`, `Resume`, `Suspend`, `Approve`, and
  `CloseApproval`. An overlapping call MUST fail with `ABORTED` without changing compute or the
  journal. The reference guard is non-blocking.
- `OPS-30`: A host MUST also exclude `DeleteSession` from each of those operations and from a `Fork`
  of the same session, both ways: the call that arrives second fails `ABORTED` without writing. In
  the reference host the exclusion is per `Registry` (one host). For `Exec`, `Resume`, `Suspend`,
  `Approve`, and `CloseApproval` it covers two phases: the session lookup and routing, and the
  guarded operation (`OPS-1`). A deletion can commit between the two; `OPS-34` covers that case. For
  `Fork` it covers the lookup and, separately, provisioning and journal copies, including legacy
  rollback if fan-out fails (`OPS-27`). A deletion can commit after the fan-out and before batch
  publication. Publication depends on the reserved children, not the now-deleted parent. Lookup phases and `Fork` do not exclude each
  other or the operations in `OPS-1`. `DeleteSession` neither waits for nor cancels the holder; the
  caller retries.
- `OPS-2`: A per-session checkpoint mark MUST be held by `Suspend`, `Approve`, `CloseApproval`, an
  approval park handoff, a cursor-checked `Resume` while it mints each fence and re-reads the head
  (`OPS-29`), and a `REQUIRES_MEMORY_SNAPSHOT` fork from checkpoint until its last child is cloned.
  A second checkpoint holder MUST fail with `ABORTED`. `Exec` and `Resume` during a checkpoint MUST
  fail with `ABORTED` unless a check the host runs before the mark check fails or answers the call.
  The reference host checks the mark only after the session guard (`OPS-1`), the deletion check
  (`OPS-34`), the request and harness checks (§11.3), the approval-state checks (`APR-13`, `APR-15`,
  `OPS-14`), admission (`RT-1`) and, on `Resume`, the head check (`OPS-29`) and the snapshot lookup;
  an error from those is returned instead of `ABORTED`. A `Resume` or input-less `Exec` on an owned
  gate with no decision (`APR-13`) is answered before the check. Its call-only repair takes the mark
  only for a `Resume` with `expected_last_seq` set (`OPS-29`); otherwise it can append
  `APPROVAL_REQUEST` under a new fence during a checkpoint. TODO(spike): Should the call-only
  approval repair refuse with `ABORTED` during a checkpoint?
- `OPS-3`: A `REQUIRES_MEMORY_SNAPSHOT` fork MUST refuse a locally active parent execution with
  `ABORTED`, without ending its harness stream, fencing it, snapshotting or writing. A trailing
  execution that is not complete (`EXE-6`; `EXE-29` for the legacy execution) and is not locally
  active MUST be `FAILED_PRECONDITION` (`CHECKPOINT_INCOMPLETE_TURN`) before those effects. This
  includes a turn still running through another writer that shares the journal; once the execution
  becomes complete, a retry passes this completeness check. Its RAM may contain a mutation not
  represented by the journal, and recovery could apply it again. The approval park in `APR-3` is an
  intentional exception while it remains undecided, as are an inherited unresolved gate that
  recovery refuses and a partial input prefix that never reached `Harness.Run`. A decided
  unreceipted gate is refused: a prior recovery may have changed RAM before failing without a receipt.
- `CreateSession`, `GetSession`, `ListSessions`, and `Replay` take no guard. Every Fork takes only
  the deletion exclusion (`OPS-30`) for its full operation. A `REQUIRES_MEMORY_SNAPSHOT` fork also
  takes the `OPS-1` session guard transiently through validation and checkpoint-mark installation,
  then releases it while retaining the checkpoint mark (`OPS-2`) through the fan-out. Thus an active
  or pre-journal local turn is refused, while a later operation sees checkpoint-in-progress.

### 11.2 Create, Get, List

- See §5. `GetSession` with an empty `uid` is `INVALID_ARGUMENT`; an unknown `uid` is `NOT_FOUND`.
  A published, deleted session is returned (`SES-14`) and is not listed (`SES-9`). An unpublished
  fork child is unknown, even if its journal was copied or since tombstoned (`OPS-27`).
- `OPS-4`: `CreateSession` with a harness the host does not know is `INVALID_ARGUMENT`. A known but
  unservable registered harness is `FAILED_PRECONDITION`, refused when the name is resolved, before
  the insert. A retired registered harness, or a static harness name that also has a registration
  row, is `FAILED_PRECONDITION`, checked in the same transaction as the insert.

### 11.3 Harness selection

- `OPS-5`: `ExecRequest.harness` empty selects the session's stored harness. A different name runs
  that execution only; the stored harness does not change, and `EXECUTION_START.harness` records
  the resolved name.
- `OPS-6`: If either the stored harness or the override is a registered harness (§14), a differing
  override MUST be `FAILED_PRECONDITION` (the session is pinned). This check runs before the
  override is resolved.
- `OPS-7`: An override that resolves to another registry entry than the session's stored harness
  MUST be `FAILED_PRECONDITION` (`placement.ErrStatefulOverride`) when either harness is
  `REQUIRES_MEMORY_SNAPSHOT`, before any compute is provisioned, fence minted, or record written.
  `Suspend` and `Fork` follow the stored harness, so they would not checkpoint or clone a
  memory-tier override's memory, and parking only an override cannot checkpoint a memory-tier
  stored harness. An alias of the stored harness's entry is not an override. The reference host
  checks the stored harness's half while routing, by `Describe` on the stored harness when its
  runtime has `memory_snapshot`, and the override's half on the descriptor admission reads
  (`RT-1`), again on the turn's connection for a live-describing backend (`RT-3`). Recovery of a
  turn recorded on an override (`OPS-8`) applies both halves.
- `OPS-8`: Recovery (`Resume`, input-less `Exec` recovery) MUST route by the recorded
  `EXECUTION_START.harness`. A recorded name the host does not serve is `FAILED_PRECONDITION`, with
  no fallback. With no recorded name (a legacy or markerless execution, §8.7; an empty `harness`;
  or a journal with nothing to recover), `Resume` routes to the session's stored harness, or to the
  host's default when the session has none.

### 11.4 Exec

- `OPS-9`: An empty `ExecRequest.session` MUST create a session first (as `CreateSession` with only
  `harness` set) and run against it.
- `OPS-10`: An unknown session is `NOT_FOUND`, except that a non-empty harness override on an
  unknown session is checked first: an unknown name is `INVALID_ARGUMENT` and a known but
  unservable registered harness is `FAILED_PRECONDITION`.
- `OPS-11`: The first frame of a stream that sends any frame MUST be `ExecUpdate.session` with the
  session as it was before the turn. Committed records and deltas follow. A caller MUST read the
  stream to completion. Whether an error arrives before or after that frame depends on the path:
  - Both paths: an overlap with `DeleteSession` (`OPS-30`, `ABORTED`) and a session deleted
    before the lookup (`OPS-34`, `FAILED_PRECONDITION`) end the stream with no frame. A deletion
    that commits after the lookup fails the call after the frame (`OPS-34`).
  - Ordinary execution: the host resolves the session and routes the harness before the frame.
    Auto-create failure, an approval-inspection failure, the approval block (`OPS-14`), every
    session lookup or routing error, a journal head read failure, and a failure to materialize
    the session for the frame end the stream with no frame. Routing errors include an unknown
    session or harness (`OPS-10`), the pin (`OPS-6`), and the stored harness's half of the
    memory-tier override check (`OPS-7`), which runs `Describe` on the stored harness and can fail
    `UNAVAILABLE`, `FAILED_PRECONDITION`, or with a context error. Placement admission (`RT-1`:
    `Describe`, descriptor id, `CanPlace`, and the override's half of `OPS-7`), the chain check
    (`CHAIN-12`), `expected_last_seq` (`OPS-13`), and the run itself fail after the frame.
  - Input-less approval recovery (`OPS-14`): only the session lookup, the approval inspection,
    the journal head read, and materializing the session for the frame precede it. Routing by the
    recorded harness (`OPS-8`), the pin, the memory-tier override check, the deadline,
    `expected_last_seq`, and recovery itself fail after the frame.
- `OPS-12`: On an approval park or input-less recovery, the host MUST send a final
  `ExecUpdate.session` frame with the latest cursor and `pending_approval` before closing the
  stream with OK. A park is not a terminal `END` or `ERROR`.
- `OPS-13`: `expected_last_seq` has explicit presence. When set (including 0, which asserts an
  empty log), the `EXECUTION_START` append MUST use it as the compare-and-swap cursor; a mismatch
  is `ABORTED`. When unset, the host uses the head it read when it accepted the request, so an
  append by another writer between that read and `EXECUTION_START` is still `ABORTED`.
- On an ordinary execution, the reference host checks `expected_last_seq` twice: under the session
  guard after admission and before runtime creation, so a cursor that is already stale creates no
  compute and the message names both values, and again at the append, after runtime creation,
  `Describe`, and fence minting. On the input-less approval recovery path it is checked under the
  session guard before runtime IO or repair.
- `OPS-14`: While the session owns an approval call without a receipt, `Exec` with inputs MUST be
  `FAILED_PRECONDITION`, including after a decision. `Exec` without inputs on a current,
  non-terminal approval-bearing execution MUST recover it via the recorded invocation (§10.4)
  without a new `EXECUTION_START`; request `harness`, `config`, and `resume_from_seq` are ignored.
  Other input-less `Exec` calls start a new execution.
- `OPS-15`: `config` bytes and a non-zero `resume_from_seq` MUST be journaled in `EXECUTION_START`
  before the harness runs. `config` is durable and exposed by `Replay`; it MUST NOT carry
  credentials. The host does not interpret `resume_from_seq`.
- `OPS-16`: `deadline_unix > 0` bounds the execution. A deadline that expires during admission is
  `DEADLINE_EXCEEDED`.

### 11.5 Suspend

- `OPS-17`: `Suspend` MUST call the runtime's `Snapshot(EXTERNAL)`, then append
  `LIFECYCLE_SUSPEND` carrying the returned `SnapshotRef`. It takes no caller cursor. For a memory
  checkpoint the host validates the journal and confirms its head is unchanged before Snapshot,
  mints a fresh publication fence after Snapshot, and appends with a compare-and-swap on that exact
  head. A peer that writes nothing while the capture runs cannot invalidate it with an unused fence.
  A peer append after capture can move the head and fail the post-capture check or append CAS; a
  newer fence minted after the publication fence can also fence out `SUSPEND`. In either case the
  capture remains unrecorded and MUST be quarantined under `RT-4i`. A peer append never widens the
  accepted checkpoint boundary.
  `compute_state` becomes `COMPUTE_COLD` after a successful append.
- Before a `REQUIRES_MEMORY_SNAPSHOT` Suspend, the host applies the incomplete-turn check in
  `OPS-3`. A refusal takes no snapshot and appends no lifecycle record. A `STATELESS_REPLAY`
  Suspend remains allowed because recovery reconstructs the required harness state from the journal,
  regardless of whether the runtime retained process memory in its checkpoint.
- `OPS-18`: `Suspend` routes to the stored harness, except that an owned unreceipted approval routes
  to its recorded harness (`OPS-8`).
- Except for an `OPS-3` incomplete-turn refusal, the reference host accepts `Suspend` on a session
  that is already cold or has never run, and appends another `SUSPEND`. `Resume` without a prior
  `Suspend` is also accepted. The host does not check either case itself; whether the call succeeds
  is up to the backend (`RT-4b`, `RT-4c`). `runtime/local` and `runtime/remote` both succeed. With
  `runtime/substrate`, both fail when no
  actor exists for the session uid, for example a fresh session before any `Create` reached
  `CreateActor` (a fork child gets its actor from `Fork`): `SuspendActor` and `ResumeActor` return
  `NOT_FOUND` and no marker is appended. For a `REQUIRES_MEMORY_SNAPSHOT` harness the backend
  reports that as `api.ErrMemoryStateLost`, which the reference session service reports as
  `FAILED_PRECONDITION`; for a `STATELESS_REPLAY` harness the service reports `INTERNAL` (§13.4). A
  failed `Exec` does not imply that case: when `Create` succeeded and the dial or turn failed, or
  `CreateActor` succeeded and `Create`'s `ResumeActor` failed, the actor remains, since the host
  calls no `Stop` (`RT-7`), and a later `Suspend` or `Resume` reaches it. When `Create` succeeded,
  `runtime/substrate` has no `api.CleanupRuntime`, so unless the journal owns the actor, the error
  is a `placement.ComputeLeftRunningError` naming the actor (`RT-7`). A partial `Create`
  (`CreateActor` succeeded, `ResumeActor` failed) returns no incarnation, so the host has no actor
  to report: the `Exec` error is not a `placement.ComputeLeftRunningError`, and nothing reports
  the actor left behind. The neutral
  `agentsessionsd` builds no substrate placement. Its substrate build
  (`integrations/substrate/cmd/agentsessionsd`) serves one static `-substrate-harness`; neither
  build accepts a registered `substrate` placement (`REG-2a`).
- TODO(spike): Should a repeated `Suspend`, or `Resume` without a prior `Suspend`, be refused or be
  a no-op? Current behavior appends a marker each time the backend call succeeds, and no test pins
  it.

### 11.6 Resume

- `OPS-19`: `Resume` MUST, in order: admit the harness (§13.2), restore from this session's own
  latest `SUSPEND` snapshot reference (one inherited from a parent is skipped; with none, it uses
  `{local: uid}`), open the harness client, mint a fence, run recovery (§8.6), and append
  `LIFECYCLE_RESUME`. A path eligible for the reconciliation below instead tries to mint the turn's
  fence right after restore, before it opens the harness client; for a backend that reports a live
  harness (`RT-4g`) it does so after the `RT-3` check. That mint is conditional
  (`NewFenceIfCurrent`, `STORE-7`): it succeeds only if neither the session's fence nor its head has
  moved since just before restore, because a peer that moved either can hold the compute and must be
  able to finish if this call goes no further. When the mint succeeds, the host checks once its
  harness client is open that this fence is still the current one. If it is not, the call fails
  before recovery runs: with `ABORTED`, unless a recheck of the source finds the session deleted
  (`FAILED_PRECONDITION`, `OPS-34`) or fails verification (`DATA_LOSS`, `CHAIN-12`), which is
  reported instead. If the fence cannot be read, the call fails with the read's error. When the mint
  does not succeed, the call gives up the reconciliation and mints the turn's fence once its harness
  client is open, as other paths do. A cursor-checked `Resume` (`OPS-29`) also mints an early fence
  after admission and before restore. When Resume restored this session's own checkpoint, the append
  is bound to the verified source plus records that recovery itself committed: peer movement after
  Restore is `ABORTED` even without `expected_last_seq`, and the caller must retry from a fresh
  read. Such a call checks that source before it mints the turn's fence, and mints only against the
  source's head where the journal implements the conditional fence methods (`STORE-7`), so that a
  call about to be refused does not fence out the writer that moved the journal. A peer that has
  only fenced is superseded. Other successful Resume paths append at the current head.
  If a non-override path restores this session's current owned checkpoint, and `Restore` reports a
  nonempty `Incarnation.ComputeInstance` or the backend is a non-memory-capable
  `api.CleanupRuntime`, a later failure makes the reference host close the harness connection and
  best-effort snapshot the exact restored compute again on a bounded context, detached from caller
  cancellation. It does so only while the journal still verifies to the head and fences that
  recovery left, still records that checkpoint as the session's latest, and remains safe for a
  memory checkpoint (`OPS-3`). Immediately before the snapshot it also confirms, without minting,
  that the turn's fence is still the session's current one (`CurrentFence`, `STORE-7`), because a
  newer `Resume` can hold the compute before it appends any record. When the fence is superseded or
  the journal has no such methods, it does not snapshot. Fences do not make this exclusive. A peer
  that restored the compute but has not fenced yet, or that fences between that check and the
  snapshot, can still have its compute captured, and a peer whose fence was already outstanding
  before this call's restore is superseded, as by any later `Resume`. Such a peer's own append then
  fails with `ABORTED`, unless it fenced after that check. The host publishes only if the journal
  did not change during the capture (compared as stored protobuf records where the store exposes
  them), and the append still refuses a superseded fence (`LOG-12`).
  A committed reconciliation appends a fresh `LIFECYCLE_SUSPEND`, is reported to a streaming
  observer, and advances the cursor, but does not replace or wrap the original `Resume` error. It
  appends nothing when the runtime returns the reference at which `compute_state` (`SES-8`) is still
  `COLD`. A caller retrying with `expected_last_seq` MUST read the new head. Ineligible paths,
  including stateless Substrate and overrides, retain the `RT-7` compute guard.
- `OPS-20`: `ResumeRequest.boot` is deprecated and ignored.
- `OPS-29`: `ResumeRequest.expected_last_seq` has explicit presence. When unset, `Resume` performs
  no caller-supplied cursor check; the source-binding check in `OPS-19` still applies after
  restoring an owned checkpoint. When set (0 asserts an empty journal), the host MUST compare it
  with the journal head and fail with `ABORTED` on a mismatch; the reference host's message names
  both values. The comparison runs at each of these points that the call reaches:
  - under the session guard, before approval inspection, harness resolution, and invocation
    validation, so a moved head is reported ahead of `EXE-24`, `EXE-26`, and routing errors;
  - after the fence minted for an approval repair (`APR-13`), before the missing
    `APPROVAL_REQUEST` is appended; an undecided approval whose request is committed needs no
    fence and gets only the first check;
  - after an early fence minted after admission and before restore;
  - after the turn's regular fence, once the harness client is open and before the harness runs.
    Where `OPS-19` tries to mint that fence right after restore, the head is also compared there,
    before the client is opened. A call bound to its source (`OPS-19`) also compares the head before
    it mints that fence, and a mismatch there mints none.
- A refusal at the first check mints no fence and performs no runtime IO. A refusal after a fence
  leaves that fence minted, so older writers are superseded (`LOG-12`) even though `Resume` refused.
  A refusal after restore leaves the restored compute to `RT-7`: the harness does not run, and
  because a moved head is evidence of another writer, the reconciliation in `OPS-19` is skipped and
  no `LIFECYCLE_SUSPEND` is appended.
- `expected_last_seq` is not an execution lease and does not make tool execution exactly-once: it
  cannot cancel effects already in flight, and a later writer can still supersede the `Resume`.
- Approval cases are in §10.4.

### 11.7 Fork

- `OPS-21`: A `ForkRequest.identity` that is present, including an empty message, MUST be
  `INVALID_ARGUMENT` before any other check or side effect.
- `OPS-22`: `count > 128` MUST be `INVALID_ARGUMENT`. `count <= 0` is treated as 1. `child_names`
  MUST have 0 or exactly `count` entries, else `INVALID_ARGUMENT`.
- `OPS-23`: `at_seq <= 0` selects the head.
- `OPS-24`: `STATELESS_REPLAY` fork: the parent is untouched. Per child, the host calls
  `Runtime.Fork` with `{local: parent uid}`, copies the parent's records `1..at_seq` (`CHAIN-8`)
  under a new child fence, and appends `LIFECYCLE_FORK`. The child's `compute_state` is
  `COMPUTE_COLD`.
- `OPS-25`: `REQUIRES_MEMORY_SNAPSHOT` fork: `at_seq` other than the head MUST be
  `FAILED_PRECONDITION` before any compute or parent journal effect and before operation or
  checkpoint contention is reported. It applies `OPS-3`, installs the checkpoint mark while still holding transient operation
  admission, fences the parent, re-checks the head (moved is `ABORTED`), snapshots once, appends
  `SUSPEND` to the parent with compare-and-swap at `at_seq`, and clones every child from that one
  snapshot. It never ends a local turn or pre-journal harness preparation. A snapshot without an
  external handle is `FAILED_PRECONDITION`; the parent's `SUSPEND` remains committed.
- `OPS-26`: Children inherit `project`, `harness`, `model`, `annotations`, and `origin`. `labels`
  come from the request only (never merged). `name` is `child_names[i]` or empty. `identity` is
  unset. `parent_uid` and `fork_seq` record lineage. Children are returned in creation order.
- `OPS-27`: The host MUST durably reserve the entire batch after parent admission, prefix
  verification and any required checkpoint, and before recording allocation attempts or allocating
  child compute.
  A refusal during those checks writes no child rows or events. Until the host publishes after
  successful fan-out, `ListSessions` omits its children, `Replay` returns no records for them, and
  `GetSession`, `Exec`, `Resume`, `Fork`, and `DeleteSession` treat their UIDs as unknown. The
  SQLite store discards the reservation and speculative allocation rows if the first `Runtime.Fork`
  directly returns `api.ForkBusyNoEffect` wrapping `ErrComputeBusy` and a zero `Incarnation`.
  Otherwise the host attempts to tombstone the failed reservation. If the tombstone write fails,
  the batch stays hidden and `ACTIVE`. For a durable SQLite journal, recovery skips it until the
  reserving Store closes or its process exits and releases the slot.
  Startup recovery MUST tombstone only abandoned batches, never a batch owned by a live fork
  writer even if its runtime call is stalled. Tombstones and allocation evidence are retained,
  not published.
  On synchronous failure the host attempts exact resource release (`RT-4j`) for children whose
  `Runtime.Fork` succeeded, only with matching plan and ownership evidence, even if allocation
  confirmation fails. No fallback stops children by name, and no release receipt is written.
  Unknown outcomes stay pending, and no rollback undoes a committed parent checkpoint.
  Owned Fork remains unavailable.
- TODO(spike): A stateless fork with `at_seq` above the head records the requested `fork_seq` while
  copying only to the head. Should `at_seq > head` be refused?

### 11.8 Delete and Cancel

`DeleteSession` is permanent soft deletion: it tombstones the `uid` and records durable intent. It
does not erase data or reclaim compute.

- `OPS-31`: `DeleteSession` with an empty `uid` MUST be `INVALID_ARGUMENT`. An unknown `uid` MUST
  be `NOT_FOUND` and MUST NOT create a session or journal. On a `DELETION_ACTIVE` session the host
  MUST, in one transaction: append a host-owned `LIFECYCLE_DELETE` record with an empty
  `execution_id` at the current head (`seq = head + 1`, chained per `CHAIN-3`), advance the
  session's fence, set `deletion_state = DELETION_PENDING` and `deletion_requested_time`, and move
  `last_seq` and `update_time`. It takes no caller cursor. It returns the session as committed.
  The record's `ts` and `deletion_requested_time` are the same instant (`LOG-4`).
- `OPS-32`: `DeleteSession` on a session that is already deleted MUST return the stored session
  and write nothing: no record, and no change to the fence, timestamps, `update_time`, or the
  compute projection. A caller whose reply was lost after the commit learns the outcome this way
  or from `GetSession`; the commit cannot be undone.
- `OPS-33`: Deletion is permanent. The `uid`, its metadata, and its journal are retained, no
  operation returns the session to `DELETION_ACTIVE`, and the `uid` is not reused (`SES-1`).
  `GetSession` (`SES-14`) and `Replay` (§6.6) keep working; `ListSessions` omits the session
  (`SES-9`). Children are unaffected: a fork child keeps its own copied prefix (`CHAIN-8`), stays
  `DELETION_ACTIVE`, and can run and fork.
- `OPS-34`: `Exec`, `Fork` at any `at_seq`, `Resume`, `Suspend`, `Approve`, and `CloseApproval`,
  including an exact retry of a committed decision (`APR-7`), on a deleted session MUST fail
  `FAILED_PRECONDITION` before routing, `Describe`, a fence, a journal write, or a runtime call. In
  the reference host the check follows only the request's own field checks (`APR-5`, `OPS-21`, an
  empty session), the deletion exclusion (`OPS-30`), and the session lookup (`NOT_FOUND`); it
  precedes `Fork`'s `count` and `child_names` checks (`OPS-22`), `Resume`'s cursor check (`OPS-29`),
  and on `Exec` the first frame (`OPS-11`). The host repeats the check under the session guard
  (`OPS-1`) before `Describe` or runtime IO, and `Fork` repeats it for the parent and every child
  before its checkpoint, so a deletion that commits after the lookup also fails
  `FAILED_PRECONDITION` (on `Exec`, after the first frame; on `Approve` and `CloseApproval`, after
  the checkpoint mark, `OPS-2`). The store's refusal (`LOG-19`) backs both checks. A deletion also
  appends a record, so an `Exec`, `Resume` or `Suspend` that finds the head moved checks once more
  and reports a deletion as `FAILED_PRECONDITION`, not as a conflict. If that check fails, the call
  fails with its error, or with `ABORTED` when it has already found its fence superseded (`OPS-19`).
- `OPS-35`: `DELETION_PENDING` acknowledges intent only. The host MUST NOT report deletion as
  reclamation. The reference host calls no runtime method for it (no `Stop`, `RT-7`), releases
  no actor, snapshot, or fork-child pin, and never reports `COMPUTE_TERMINATED` or a completed
  deletion. Retained compute has to be reclaimed in the backend by the operator. The reference
  SQLite store records allocation attempts, but that incomplete intent ledger is not authoritative
  cleanup inventory. Authoritative cleanup inventory and automatic reclamation remain future work
  (#88).
- `OPS-36`: The exclusion in `OPS-30` and the checks in `OPS-34` are per host. Durable refusal
  (`LOG-19`) stops later writes from any host that enforces it, but a host that does not (an
  older binary that already has the journal open, §18) keeps writing, and another host can
  provision compute for the session before its first fence or append fails. Cross-host
  exclusion of compute effects is not guaranteed.
- Other `DeleteSession` failures: a storage fault is `INTERNAL`; the caller's cancellation or
  deadline is `CANCELLED` or `DEADLINE_EXCEEDED`.
- `OPS-28`: `Cancel` MUST return `UNIMPLEMENTED`. The `ControllerFrame.cancel` frame is declared
  but never sent; the host cancels an execution by ending the stream's context.

### 11.9 Status codes

| Condition | Code |
|---|---|
| Missing required field, bad page token, unknown harness name, fork `count > 128`, `child_names` length mismatch, fork `identity` set | `INVALID_ARGUMENT` |
| Unknown session (Get, Exec, Suspend, Resume, Fork, Approve, Delete) | `NOT_FOUND` |
| Compare-and-swap conflict, stale fence, session busy (including an overlap with `DeleteSession`, `OPS-30`), checkpoint in progress, snapshot superseded, compute busy with another operation (`api.ErrComputeBusy`) | `ABORTED` |
| Unplaceable harness, descriptor mismatch, pin violation, memory-tier override (`OPS-7`), retired or unservable harness, static harness name with a registration row, approval state violation, inherited intent, undeclared trailing tool intent (`TOOL-10`), memory fork at a historical `seq`, memory checkpoint with an incomplete turn (`OPS-3`), unsafe memory-tier turn recovery (`EXE-46`, `MEMORY_RESUME_UNSAFE`), deleted session (`OPS-34`), memory-tier compute gone or replaced (`api.ErrMemoryStateLost`, `RT-4e`, `RT-4h`), invalid, stale or local-only runtime checkpoint (`api.ErrInvalidCheckpoint`) | `FAILED_PRECONDITION` |
| A suspended actor's newest checkpoint still uploading to durable storage on `Exec`, `Suspend`, `Resume` or `Fork` (`api.ErrCheckpointPending`), unless permanent memory loss is already proven (`RT-4i`). For `STATELESS_REPLAY` or VOLUMES-only compute, once the upload completes, `Suspend` again to record it before `Resume`. For `REQUIRES_MEMORY_SNAPSHOT`, waiting alone does not validate an unrecorded capture: it becomes `api.ErrMemoryStateLost` unless the original publisher records the matching `SUSPEND`. | `UNAVAILABLE` |
| Harness `Describe` (admission `RT-1`, the `RT-3` recheck, or a `Describe` during the turn) could not reach the harness while the caller's context is live: the peer returned `UNAVAILABLE` or `DEADLINE_EXCEEDED`; or, on admission and the recheck, the host's own bound expired; or, during the turn, the error wraps `context.DeadlineExceeded` | `UNAVAILABLE` |
| Any other `Describe` error on those paths, for example a peer `UNIMPLEMENTED` or `INTERNAL`, or a plain error from an in-process harness (during the turn, even one returned after the host's bound expired) | `INTERNAL` |
| Any `Describe` error in the stored harness's half of the memory-tier override check (`OPS-7`) while the caller's context is live | `UNAVAILABLE` |
| Preparing `Harness.Connect` for a new `Exec` fails with `UNAVAILABLE` or `DEADLINE_EXCEEDED` while the caller is live (`EXE-45`) | `UNAVAILABLE` |
| Caller deadline or cancellation that ends admission, compute allocation/start, any `Describe` above, Connect preparation, a `Suspend` or `Fork` runtime operation, or `DeleteSession`, unless a more specific lifecycle refusal above applies | `DEADLINE_EXCEEDED` or `CANCELLED` |
| Journal hash chain fails verification on `Exec`, `Resume` (including an `APR-13` park or request repair), `Suspend`, or `Fork` (`CHAIN-12`) | `DATA_LOSS` |
| `Cancel` | `UNIMPLEMENTED` |
| Any other failure | `INTERNAL` |

Recognized lifecycle and compute-start failures carry one `google.rpc.ErrorInfo` with domain
`agentsessions`, the reason below and no metadata. Reasons follow the classified condition, not
the method: they apply to Exec, Resume, Suspend, Fork, Approve and CloseApproval wherever the
corresponding condition is classified. DeleteSession reports SESSION_BUSY and SESSION_DELETED;
Exec, Resume, Suspend, Fork, Approve and CloseApproval also report SESSION_BUSY while a
DeleteSession holds the session. HarnessRegistry.RegisterHarness and
HarnessRegistry.CreateHarness report HARNESS_UNAVAILABLE when placement admission cannot reach
the harness. Clients match domain and reason together; details are additive, and an older server
or an unclassified error may supply none.

| Code | Condition → reason (first matching condition within the code wins) |
|---|---|
| `ABORTED` | Append-CAS conflict → `STALE_CURSOR`; local session contention → `SESSION_BUSY`; fork snapshot superseded → `SNAPSHOT_SUPERSEDED`; compute contention → `COMPUTE_BUSY`; checkpoint in progress → `CHECKPOINT_IN_PROGRESS`; superseded writer fence → `FENCED` |
| `FAILED_PRECONDITION` | Deleted session → `SESSION_DELETED`; incomplete memory checkpoint boundary → `CHECKPOINT_INCOMPLETE_TURN`; unsafe memory-tier turn recovery → `MEMORY_RESUME_UNSAFE`; lost memory-tier state → `MEMORY_STATE_LOST`; refused runtime checkpoint → `CHECKPOINT_INVALID`; known invalid compute configuration → `COMPUTE_CONFIG_INVALID` |
| `UNAVAILABLE` | Checkpoint uploading → `CHECKPOINT_PENDING`; unreachable harness → `HARNESS_UNAVAILABLE`; compute unavailable → `COMPUTE_UNAVAILABLE` |
| `RESOURCE_EXHAUSTED` | No eligible compute capacity → `COMPUTE_RESOURCE_EXHAUSTED` |

A stale cursor requires reading the head before retrying. Session/compute contention can be
retried after the current operation finishes; a superseded fence needs a new writer. Contention
with a checkpoint holder reports CHECKPOINT_IN_PROGRESS; an independently stale writer reports
FENCED. Deleted sessions and lost memory state retain FAILED_PRECONDITION, not a retryable compute
outage. Other existing preconditions retain their codes without a reason.

The Go runtime SPI's `ErrComputeUnavailable`, `ErrComputeResourceExhausted` and
`ErrComputeConfigInvalid` explicitly classify compute-start failures. Existing lifecycle refusals
take precedence over these categories. A backend must have evidence for a configuration fault:
an arbitrary transport FAILED_PRECONDITION is not sufficient. No eligible capacity can include
constraints other than full workers; freeing quota alone need not fix it. Concrete runtimes must
opt into these sentinels; unclassified backend errors remain INTERNAL with no invented reason.
Diagnostics wrapped with these sentinels are visible to RPC callers even with authorization
active: the runtime must use credential-safe text, not raw provider bodies or credential-bearing
URLs. The authorization sanitizer handles INTERNAL only; classification is not text sanitization.
Backend transport codes, ErrorInfo and metadata are not copied as host-owned details.

Caller cancellation/deadline is CANCELED/DEADLINE_EXCEEDED with no reason when it interrupts
compute start or a public Suspend/Fork runtime operation and no established lifecycle refusal
applies. An Exec/Resume approval handoff's automatic snapshot retains its operational failure
classification. Lifecycle refusal precedence remains unchanged. A live caller's peer deadline is
not a caller deadline; mid-turn model/Run classification is unchanged. A later journal, independent
confirmation or cleanup failure is not reclassified from the caller context and does not replace
the primary failure's code or reason; the RT-7 compute-left-running warning remains available.
Direct Go calls retain wrapped causes with `errors.Is`/`errors.As`; causes do not cross RPCs, and
authorization-enforced INTERNAL responses retain only their existing fixed, sanitized message.
Exec's terminal status details survive after the first session frame, including through the Go SDK.

## 12. Harness wire protocol

### 12.1 Describe

- `WIRE-1`: `Describe` returns a `HarnessDescriptor`: `id`, `models`, `tools` (with default
  mediation), `capabilities`, an opaque `version`, and `harness_class`. The host MUST bound
  `Describe` (10 seconds in the reference host, never extending an earlier caller deadline); a
  failure appends nothing.
- `WIRE-2`: `version` is owned by the harness author and MUST change when deterministic execution
  or config interpretation changes. It round-trips verbatim, including empty.
- `WIRE-3`: On the wire, the host reads `RESUMABILITY_REQUIRES_MEMORY_SNAPSHOT` as that tier and
  every other value as `STATELESS_REPLAY`: `RESUMABILITY_UNSPECIFIED`, a number this host does not
  know, and an absent `capabilities` message.
- `WIRE-3a`: The host reads `HARNESS_CLASS_UNMEDIATED` as unmediated and
  `HARNESS_CLASS_UNSPECIFIED` as mediated for compatibility. Reconstruction replay MUST refuse
  `UNMEDIATED` and an unknown `HarnessClass` number before the first `Harness.Run`; it does not
  refuse `Exec` or recovery, and raw journal replay is unaffected. On `Harness.Connect`, the host
  sends `ControllerFrame.reconstruction_probe` before `Start`; the server recognizes the probe by
  that explicit `oneof` member with an empty `session` and `execution_id`, and MUST answer with
  transport-only `EVENT_RECONSTRUCTION_INFO` carrying the class of the exact harness serving that
  stream and MUST NOT invoke `Harness.Run` before it receives `Start`; `Describe` remains the
  required side-effect-free metadata operation. The explicit member distinguishes the probe from a
  malformed empty frame and gives non-Go servers a stable discriminator. The host sends `Start`
  only for `MEDIATED` or compatibility `UNSPECIFIED`. A server that cannot determine its class MUST
  return a non-OK status and MUST NOT accept `Start`. A missing, malformed, unmediated or unknown
  response fails closed. The reference host bounds the stream metadata exchange to 10 seconds,
  without extending an earlier caller deadline.
- TODO(spike): Should an unknown `Resumability` number be refused instead of read as
  `STATELESS_REPLAY`? A harness declaring a tier added later is placed as the weakest one.

### 12.2 Connect

`Connect` drives one execution. The host sends `ControllerFrame`s; the harness sends `Event`s.
There is no general protocol-version handshake; compatibility rests on `Describe` and
`HarnessDescriptor.version`. Reconstruction alone has the class probe in `WIRE-3a`.

```mermaid
sequenceDiagram
  participant H as Host
  participant N as Harness
  opt reconstruction
    H->>N: ControllerFrame{reconstruction_probe}
    N->>H: Event RECONSTRUCTION_INFO {harness_class}
  end
  H->>N: ControllerFrame{session, execution_id, start}
  N->>H: Event MODEL_CALL {id, messages, tools}
  Note over H: journal MODEL_CALL, call provider, journal OUTPUT
  H->>N: ControllerFrame{model: ModelResult{model_call_id}}
  N->>H: Event TOOL_CALL {mediation, idempotency_key}
  Note over H: journal TOOL_CALL, execute, journal TOOL_RESULT
  H->>N: ControllerFrame{tool: ToolResult}
  N->>H: Event END {state: COMPLETED}
```

- `WIRE-4`: The first frame MUST carry `start` and a non-empty `execution_id`. The harness MUST take
  the session and execution id from the frame envelope. The reconstruction probe in `WIRE-3a` is
  the only exception; `Start` remains the first execution frame.
- `WIRE-5`: The host sends exactly one `Start` with `config`, `history`, `inputs`, and
  `resume_from_seq`. The reference host does not set `Start.identity`.
- `WIRE-6`: A model call is `EVENT_MODEL_CALL` with `model`, `params`, `messages`, `tools`,
  `tool_choice`, and a fresh `id`. The host answers with `ControllerFrame.model` whose
  `model_call_id` equals that `id`. A `ModelResult` with zero usage leaves `usage` unset.
- `WIRE-7`: A host-executed tool call is `EVENT_TOOL_CALL`; the host answers with
  `ControllerFrame.tool` whose `id` equals the call id.
- `WIRE-8`: Every control frame MUST carry the `Start` `execution_id`. A `ModelResult` MUST carry
  the outstanding `model_call_id`. A tool reply (`tool`, `approval`, `park`) MUST also carry the
  `Start` `session` and the outstanding call id. The reference harness server fails the call on a
  mismatch; it does not check `session` on a model reply. Every event the harness sends MUST carry
  the `Start` `execution_id`; the host fails the execution otherwise.
- `WIRE-9`: An unknown `ToolChoice.mode` MUST be rejected in both directions; it is never treated
  as the provider default.
- `WIRE-10`: The harness MUST issue one model or tool request at a time and wait for its reply.
- There is no error reply frame. When the host's sink operation for a request fails, other than an
  approval park (`APR-10`), the reference host sends no reply and ends the invocation (`EXE-33`).
- `WIRE-11`: A park, and a protocol or correlation failure on a tool reply, MUST be sticky for the
  rest of the execution. In the reference harness server a failed model reply (wrong
  `execution_id` or `model_call_id`) fails that call only and is not sticky.
- TODO(spike): Should a model reply also be checked against `Start.session`, and should its
  correlation failures be sticky like tool replies?
- `WIRE-12`: A normal run MUST end with exactly one `EVENT_END`. The reference harness server sends
  `state = "COMPLETED"`, or `state = "FAILED"` with `error.description`. The host treats any state
  other than `COMPLETED` as a failed execution. An approval park ends with `EVENT_PARKED` instead
  (§10.3). After `EVENT_END` the reference host half-closes its sending side and waits up to 2
  seconds for the harness to end the RPC before cancelling it, so the harness can flush telemetry
  and return its own status. It waits the same way when a sink call fails on the host side, unless
  the caller has already cancelled; the turn still fails with the host's error. After
  `EVENT_PARKED` it already waits for the harness to close (`APR-10`). A stream that closes cleanly
  before `EVENT_END`, or sends a host-owned or unsupported event kind, fails the execution as a
  protocol error; it is never inferred as successful completion. After `EVENT_END{COMPLETED}`, a
  non-OK final RPC status fails the turn while the caller remains live, but caller cancellation or
  deadline during the bounded telemetry-flush wait does not replace the harness's completed result.
- `WIRE-13`: Harness dials in the reference host use no transport security (§17).

### 12.3 Wire conversion

- `WIRE-14`: Unknown `EventKind`, `Mediation`, and `Lifecycle.Kind` values decode to unspecified;
  a tool call with unspecified mediation is then rejected by `TOOL-1`.
- `WIRE-15`: `ToolResult.code` is converted without validation; the checks in `TOOL-3`, `TOOL-7`,
  and `APR-12` reject unexpected codes, including a code the peer's build does not know. A peer
  built before `POLICY_DENIED`, `NOT_EXECUTED`, or `OUTCOME_UNKNOWN` therefore rejects that receipt
  instead of serving it (§18). `Start.history` is not checked: such a peer receives the unknown
  code as its number.
- If an `Event` has more than one body set, only the first in the converter's order is kept.

### 12.4 Per-turn environment in `Start.config` (informative)

The host passes `Start.config` to the harness without interpreting it. The reference Claude Code
harness ([`integrations/claudecode`](integrations/claudecode/)) gives it one optional meaning,
described here as an example of a harness-defined `config` shape. Nothing in this section is a
requirement on a host or on other harnesses.

- Opt-in. The harness reads `env` only when its operator sets `TurnEnvAllowlist`. With the
  allowlist empty, the default, `env` is not read, and a node that predates the feature ignores it
  and runs the turn with its own environment. The harness reads `mcp` as §12.5 describes.
- Shape. `config` is a JSON object whose member `env`, matched case-sensitively, maps variable
  names to string values, for example:

  ```json
  {"env": {"GIT_CONFIG_COUNT": "1", "GIT_CONFIG_KEY_0": "user.name",
           "GIT_CONFIG_VALUE_0": "bot"}}
  ```

  Other members are ignored, so a producer can add its own, except `mcp`: a harness that reports
  `turn_mcp` applies it or fails the `Start` (§12.5, `WIRE-16`). An empty `config`, a missing
  `env` member, or an empty `env` sets nothing.
- Allowlist. Each name must match an allowlist entry: an exact name, or a nonempty name prefix
  followed by `*`. A name that does not match refuses the turn.
- Reserved names. These can be neither set nor allowlisted: `PATH`, `HOME`, `USER`, `SHELL`,
  `TMPDIR`, `LANG`, `LC_ALL`, `LC_CTYPE`, `ANTHROPIC_API_KEY`, `ANTHROPIC_AUTH_TOKEN`,
  `CLAUDE_CONFIG_DIR`, `NODE_OPTIONS`, `BASH_ENV`, `ENV`, `PS4`, `PROMPT_COMMAND`, `ZDOTDIR`, and
  any name starting with `LD_`, `DYLD_`, `BASH_FUNC_` or `CLAUDE_CODE_OAUTH_`. An allowlist entry
  that is, or whose prefix could match, a reserved name is refused when the harness starts, so
  `ANTHROPIC_*` and `CLAUDE_CODE_*` are refused and such settings are allowlisted by exact name.
- Limits. `env` holds at most 256 names, each at most 256 bytes, and at most 64 KiB of names and
  values together.
- Duplicates. With a duplicate name in `env` the last one is used, but a duplicate name whose
  earlier value is a number, boolean, array or object refuses the turn even when a later value is
  a string. An earlier duplicate `env` member is ignored whatever its value.
- Invalid input. The harness refuses the turn, before it starts `claude`, when `config` is not a
  JSON object, `env` is not valid UTF-8 (an escaped unpaired surrogate such as `\ud800` included)
  or not an object of strings (a `null` value included), a name is not a valid variable name, is
  reserved or is not allowlisted, a value holds NUL, or a limit above is exceeded. A refusal from
  a check on one name or its value (an invalid, reserved or not allowlisted name, a `null` value,
  NUL in a value) names the variable, except a name over the length limit. A refusal while
  reading `config` or `env` (a number, boolean, array or object value included) or for the entry
  or size limit names none. No refusal holds a value.
- Effect. The entries replace same-named variables in that turn's `claude` process only; the next
  turn starts again from the harness's base environment: its default variables and the names its
  operator passes through, with the node's values.
- Retry. A `Start` the harness refuses before it marks the execution started because another turn
  is running, a fork is in flight or the turn was cancelled can be retried and reads the same
  journaled `config`. A refusal for lost harness state is not cleared by a retry, which the
  harness refuses the same way before it reads `config`; the user re-prompts as `EXE-43`
  describes. Once the execution is marked started, a refusal for its `config` included, the harness
  does not run it again (`EXE-42`) and the caller sends a new `Exec`. Only the `config` bytes are
  stable: the base environment and the allowlist are those of the node running the turn.
- Security. `config` is durable and returned by `Replay` (`OPS-15`), so a value must not be a
  credential. An allowed variable can redirect where the process sends data or make a tool run
  commands (`GIT_CONFIG_*`, `ANTHROPIC_BASE_URL`), so an operator allowlists only what the
  producer building `config` needs. The reserved list covers the credentials and code-loading
  variables known when written; checking that an allowed name is not a credential is the
  operator's responsibility.

### 12.5 Per-turn MCP servers in `Start.config`

A producer can give one turn remote MCP servers through an `mcp` member of `Start.config`. The
host still passes `config` without interpreting it; the producer that builds `config` checks the
harness's capability.

- `WIRE-16`: A harness that reports `Capabilities.turn_mcp` MUST apply a `Start.config` `mcp`
  member, every server in it, or fail the `Start` before the turn runs; it MUST NOT ignore the
  member. Applying it means writing each server into the configuration of the turn's agent; it
  does not promise a connection. A server the agent then does not connect to, including one that
  a managed MCP policy on the node filters out, does not fail the `Start`: the harness logs it and
  the turn runs without that server's tools. A harness that does not report `turn_mcp` may ignore
  the member, as every harness built before the capability does, so a producer sends `mcp` only to
  a harness whose `Describe` reports `turn_mcp`. The reference host neither reads `config` nor
  checks this rule.
- `WIRE-17`: A `config` has an `mcp` member when it is a JSON object with a member named `mcp`,
  matched case-sensitively. That member is an object whose only member is `servers`: an array of 1
  to 32 objects, each with exactly the string members `id` and `url`, for example:

  ```json
  {"mcp": {"servers": [{"id": "github", "url": "https://gateway.example/mcp/github"}]}}
  ```

  `id` is a DNS-1123 label (lowercase letters, digits and `-`, starting and ending with a letter or
  digit) of at most 32 bytes, unique in the list. `url` is at most 1024 bytes of printable ASCII,
  starts with `https://`, has a host, is on port 443 (explicit or default), and has no userinfo,
  query or fragment. Each server is a remote MCP server reached over streamable HTTP; an entry names
  no other transport, no command and no headers. No member name is repeated in `mcp` or in an entry.
  A harness that reports `turn_mcp` refuses an `mcp` member of any other shape. A `config` with no
  `mcp` member, one that is not a JSON object included, is outside this rule: the harness treats it
  as it would without the capability.
- Server ids across turns (informative). `WIRE-17` makes an `id` unique in one turn's list and says
  nothing about other turns of the session, and no harness or host checks how a producer reuses
  one. An agent that keeps its context across turns can go on using what an earlier turn showed it
  of a server's tools, so a producer treats an `id` as a stable tool contract within a session: it
  keeps the tool names and input schemas behind a reused `id` compatible with earlier turns, and
  uses a new `id` when a schema changes. In one report with Claude Code 2.1.345, a turn reused an
  `id` after the server renamed a tool's required argument: Claude Code fetched the new tool list,
  but the model was still given the earlier schema, so its call failed. A new `id` avoided it.
- Credentials. `config` is durable and returned by `Replay` (`OPS-15`), so an entry carries no
  credential, which is why it has no headers, userinfo or query. That covers the whole `url`: a
  harness refuses userinfo, a query and a fragment, but cannot tell a token in the path
  (`https://gateway.example/mcp/<token>`) from any other path, so keeping it out is the producer's
  job. The harness authenticates to each server with a credential of its own; an unmediated harness
  holds only a placeholder that the runtime's egress replaces, as for its provider credential
  (`EXE-40`).
- Reference harness (informative). [`integrations/claudecode`](integrations/claudecode/) reports
  `turn_mcp` only when its operator sets `AllowTurnMCP`, which also needs a placeholder token
  (`MCPAuthToken`). Without it, a `Start` whose `config` has an `mcp` member is refused before
  `claude` starts, with a fixed error. A `config` with no `mcp` member, one that is not a JSON
  object included, runs the turn as before with or without it; only the `env` allowlist (§12.4)
  refuses a `config` that is not a JSON object. With it, the harness also refuses an `id` that
  Claude Code reserves as a server name, which it would skip at startup, a `url` with a `$`, which
  Claude Code expands from its environment, and a `url` whose host has a percent-encoded octet:
  Claude Code decodes the host and some escapes (`%25`, `%2F`, `%FF`) give it an invalid URL, so
  the harness refuses every escape in a host, as one rule. For each turn with servers the harness:
  - writes them to a new file in its temp directory, which must be outside the work dir, with mode
    0600, and removes the file when the turn ends, a failed or cancelled turn included, even when
    the directory was renamed while the turn ran;
  - adds `Authorization: Bearer <placeholder>` to each server, so no credential needs to be in the
    journaled `config`, and Claude Code does no OAuth discovery;
  - passes `--mcp-config <file>`, then `--allowedTools mcp__<id>` for each server, then
    `--strict-mcp-config`, so the work dir still adds no server and each list ends at a flag;
  - leaves Claude Code's tool search at its default (it does not set `ENABLE_TOOL_SEARCH`);
  - logs each server that Claude Code's `system/init` does not report as `connected`. Claude Code
    gives no reason, and the turn goes on without that server's tools. A managed MCP policy on the
    node (`allowedMcpServers`, `deniedMcpServers`) can drop a requested server, which the harness
    logs as `not_reported`.

  Its refusals name no id, URL or token, and come before any `env` refusal. A file it cannot write
  refuses the turn with a fixed error, as does a temp directory replaced or removed since the
  harness started, since `claude` reads the file by its path, or moved into the work dir since then.
  With a duplicate `mcp` member the last one is used. Retry and rerun follow §12.4.

## 13. Placement and runtime contract

### 13.1 Resumability tiers

| Tier | Requires from the runtime | Suspend | Resume | Fork |
|---|---|---|---|---|
| `STATELESS_REPLAY` | nothing | `Snapshot(EXTERNAL)`; memory capture not required | `Restore`; reconstruct from the log | no snapshot; copy the log prefix; any `at_seq` |
| `REQUIRES_MEMORY_SNAPSHOT` | `memory_snapshot` | `Snapshot(EXTERNAL)` capturing memory | `Restore` memory; continue | snapshot parent once at head; clone children |

- The tier states what the host relies on, not what a backend captures. `CanPlace` admits a
  `STATELESS_REPLAY` harness on any runtime (`RT-2`), and `Suspend` and `Resume` make the same
  runtime calls for both tiers (`OPS-17`, `OPS-19`).
- For `STATELESS_REPLAY` the host relies only on the log: it sends the full prior log on every
  start (`EXE-7`) and reconstructs from it (§8.6). A backend MAY capture memory anyway and report
  `memory = true` (`RT-5`); `runtime/substrate` does when it observes MEMORY fidelity,
  while `runtime/local` and `runtime/remote` do not
  (§13.4). Its `Restore` MAY recreate the incarnation or bring back what it captured.
- For `REQUIRES_MEMORY_SNAPSHOT` the host relies on the backend: `Restore`, and `Create` on a
  suspended session (`RT-4e`), MUST bring back the captured memory, because the harness does not
  rebuild that state from the log.
- An unmediated harness (§8.8) MUST declare `REQUIRES_MEMORY_SNAPSHOT` (`EXE-38`): with no
  `MODEL_CALL` for the calls it makes outside the model call operation, the log cannot rebuild its
  state, so `STATELESS_REPLAY` would be false.
- The host does not read `SnapshotRef.memory` to choose a path. It records it on `SUSPEND`
  (`RT-5`) and decides by the harness tier.
- Neither tier promises that `Suspend`, `Resume`, or a memory-tier fork succeeds while the backend
  has no incarnation for the session. The host makes the same `Snapshot` and `Restore` calls, and
  the backend MAY refuse them (`RT-4b`, `RT-4c`).

### 13.2 Admission

- `RT-1`: Before `Create` (Exec), `Restore` (Resume), and the fork source step, the host MUST run,
  in order: the backend's `Describe` (`RT-4f`, bounded as in `WIRE-1`); the expected descriptor
  id check if the harness was configured with one (`ErrDescriptorMismatch`); then `CanPlace`
  (`ErrUnplaceable`). Both refusals are `FAILED_PRECONDITION`.
- `RT-2`: `CanPlace` MUST refuse a `REQUIRES_MEMORY_SNAPSHOT` harness on a runtime without
  `memory_snapshot`. It checks nothing else: `requires_gpu`, `fork_safe`, `streaming`, `cow_fork`,
  `attest`, and `gpu_state` are not compared.
- `RT-3`: For a backend that reports a live harness (`RT-4g`), `Exec` and `Resume` MUST repeat the
  admission check on the execution's own connection after the host opens the execution's harness
  client, before it opens the `Harness.Connect` stream and mints the turn's regular writer fence,
  because a second dial can reach a different replica.
- `RT-3` does not cover fences minted before the execution has a connection:
  - the approval repair fence (`APR-13`), minted before admission; that call parks and returns
    without admission or a connection, except the override check `APR-13` runs before the fence;
  - the early fence of a cursor-checked `Resume` (`OPS-29`), minted after the first admission and
    before restore.
- A refusal at the repeated check of a cursor-checked `Resume` leaves its early fence minted, so
  older writers are superseded (`LOG-12`) even though `Resume` refused.
- `Fork` opens no execution connection and does not repeat admission.
- On a backend that advertises `memory_snapshot`, `Suspend` runs admission to determine whether the
  harness is `REQUIRES_MEMORY_SNAPSHOT` and must apply `OPS-3`; a refusal occurs before a fence,
  snapshot or lifecycle append. A backend without memory snapshots retains no Suspend admission.

### 13.3 Runtime SPI

The runtime contract is Go, not a wire protocol in this draft. A backend is the interface
`api.Runtime` in [`api/runtime.go`](api/runtime.go) plus `Describe(ctx) (api.Descriptor, error)`.
The reference host takes it as `placement.Backend` in
[`placement/placement.go`](placement/placement.go) (`placement.New`); a type that implements only
`api.Runtime` cannot be attached to it.

- `RT-4`: Methods: `Describe`, `Create`, `Snapshot(kind)`, `Restore(ref)`, `Fork(ref)`, `Stop`,
  `Status`, `Capabilities`. The host identifies an incarnation only by the session uid and keeps no
  runtime handle between calls.
- `RT-4a`: A runtime MUST key each incarnation by its session uid. `Create` receives it as
  `SessionSpec.SessionUID`. The only other fields the reference host sets are
  `SessionSpec.StartedTurns`, a function that counts the turns the journal records as started on the
  harness being placed (`RT-4e`), and `SessionSpec.RecordedCheckpoint`, a function that reads the
  session's recorded checkpoint (`RT-4i`); `Image`, `Harness`, and `Identity` are empty. `Fork`
  receives the child's uid as `ForkOpts.ChildSessionUID`, and a later `Restore` of the child arrives
  as `{local: child uid}` until the child writes its own `SUSPEND` (`RT-4c`).
- `RT-4b`: `Snapshot` and `Stop` receive an `Incarnation` carrying `ID` (the session uid). `Suspend`
  and the memory-tier fork source step also pass the latest recorded `ComputeInstance` to `Snapshot`
  (`RT-4h`), empty when none is recorded, and the recorded checkpoint in `RecordedCheckpoint`
  (`RT-4i`), zero when none is; nothing else is set. The runtime MUST resolve everything
  it needs from those. The host does not check that the uid has an incarnation: `Suspend` (`OPS-17`)
  and the memory-tier fork source step (`OPS-25`) call `Snapshot` for a uid the backend may hold
  nothing for, for example a `Suspend` before any `Exec`. Whether one exists is the backend's state,
  not the journal's: a failed `Exec` can leave one behind (`RT-7`). A backend MAY fail `Snapshot`
  for a uid it has no incarnation for; the host returns the error and appends no `SUSPEND` (`RT-5`).
  `runtime/local` and `runtime/remote` accept it; `runtime/substrate` fails it (§13.4).
- `RT-4c`: `Restore` receives this session's own latest `SUSPEND` ref, or `{local: uid}` when the
  session has none (`OPS-19`). A `STATELESS_REPLAY` `Fork` receives `{local: parent uid}`
  (`OPS-24`). A `REQUIRES_MEMORY_SNAPSHOT` `Fork` receives the ref the parent's `Snapshot(EXTERNAL)`
  returned in the same call; the host refuses one without `external_uri` before calling `Fork`
  (`OPS-25`). `Fork` is not told the tier: `runtime/substrate` chooses clone or replay from the
  descriptor it was built with. `{local: uid}` can name a uid the backend holds no incarnation for,
  for example on `Resume` before any `Exec` (§11.5). A backend MAY fail that `Restore`; the host
  returns the error before it dials and appends nothing. `runtime/local` and `runtime/remote` accept
  it; `runtime/substrate` fails it (§13.4). When the backend implements `api.InstanceRestorer`, the
  host calls `RestoreInstance` in place of `Restore`, with a reader for the latest recorded compute
  instance (`RT-4h`). The backend may call it before resuming, to refuse compute whose nonempty
  instance differs from the recorded one, and again after a failed restore, to see turns journaled
  meanwhile; `runtime/substrate` refuses without resuming when the first read fails. A
  `REQUIRES_MEMORY_SNAPSHOT` backend reports `api.ErrMemoryStateLost` (`FAILED_PRECONDITION`) from
  `Restore` only when it finds the compute that held the session's memory gone or replaced, or back
  without that memory (`runtime/substrate`: resumed on a worker that restored only its volumes,
  §13.4), since a retry cannot help then, or, with no compute instance recorded to compare
  (`RT-4h`), finds compute it cannot tell from a replacement; otherwise it returns the restore
  error, since compute that is still there can fail a restore for another reason. With no recorded
  instance, `runtime/substrate` reports lost after a `NOT_FOUND` resume whenever the actor does not
  hold the session's snapshot, if a lifecycle change races the held-ref preflight (§13.4).
- `Create` and `Restore` MUST return a nonempty `Incarnation.ID`, regardless of the host's log
  implementation. SQLite-tracked placement enforces this before dialing: an empty ID fails with
  `sqlitelog.ErrAllocationConflict` after the runtime call, leaving the allocation attempt unresolved.
  Logs without allocation recording do not enforce this requirement and retain the diagnostic-only
  use of ID. Every in-repo backend sets it to the session uid; it is not the
  immutable compute-instance identity used to detect replacement (`RT-4h`).
- `RT-4d`: The `Incarnation` returned by `Create` and `Restore` MUST carry an `Address` at which
  the harness is reachable (the reference dialer takes `unix://<path>` or `host:port`). The host
  dials that address and attaches the incarnation's `CallMetadata` to every call it makes to the
  harness, replacing any value set for the same keys. `CallMetadata` is routing (for example,
  naming a sandbox behind a shared ingress), not authentication. The reference host discards the
  `Incarnation` returned by `Fork`; a child is reached through its own later `Create` or `Restore`.
- `RT-4e`: The host calls `Create` at the start of every `Exec`, not only the first. It passes no
  snapshot ref, and the uid can already have an incarnation: a live one from an earlier turn, a
  forked child's from `Fork`, or a suspended one, since `Exec` on a cold session goes through
  `Create`, not `Restore`. `Create` MUST NOT fail because the incarnation exists. For a
  `REQUIRES_MEMORY_SNAPSHOT` harness it MUST attach to a live incarnation and bring back a
  suspended one's captured memory rather than start a fresh one; `runtime/substrate` does both,
  and fails with `api.ErrMemoryStateLost` when the actor comes back without that memory (§13.4).
  When no incarnation exists for such a harness and `StartedTurns` reports any, `Create` MUST fail
  with `api.ErrMemoryStateLost` (`FAILED_PRECONDITION`) instead of starting fresh compute: the
  journal cannot rebuild the lost memory. A `STATELESS_REPLAY` backend MAY start fresh, since the
  host sends the full log (`EXE-7`).
- `RT-4h`: A backend MAY set `Incarnation.ComputeInstance`, an opaque identity that differs between
  two compute instances reusing one session uid (`runtime/substrate`: the actor's UID, set only for
  a `REQUIRES_MEMORY_SNAPSHOT` harness). The host records the one `Create` returns in the turn's
  `EXECUTION_START.compute_instance` (`EXE-1`) and the one `Fork` returns on the child's
  `LIFECYCLE_FORK` (§7.2). The latest recorded instance is the last one named after the session's
  last `LIFECYCLE_FORK`, that marker included, counting only the `EXECUTION_START`s of turns the
  host attributes to the same harness; a fork child's copied prefix does not count. `Exec` and
  `Resume` MUST fail `FAILED_PRECONDITION` (`api.ErrMemoryStateLost`) when the incarnation `Create`
  or `Restore` returned names another instance; the reference host checks after it mints the turn's
  regular fence and before it appends any record or runs the harness. A backend that sets
  `ComputeInstance` MUST refuse a `Snapshot` given one (`RT-4b`) with `api.ErrMemoryStateLost` when
  another instance, or none, is there, before it returns a ref. An empty instance records nothing
  and is not compared, so records written before the field existed are not compared.
- `RT-4i`: The host hands the backend the checkpoint the session's journal last recorded: the
  `SnapshotRef` of the session's latest own `LIFECYCLE_SUSPEND` (one whose `local` names the
  session, as `RT-5` reads it), or none. `Create` gets a reader for it in
  `SessionSpec.RecordedCheckpoint`, `Snapshot` gets it in `Incarnation.RecordedCheckpoint` (from
  `Suspend` and a stateful fork's capture of the parent), and `Restore` gets it as its ref. A
  backend serving a `REQUIRES_MEMORY_SNAPSHOT` harness whose compute can hold a snapshot the journal
  never recorded MUST refuse, with `api.ErrMemoryStateLost` (`FAILED_PRECONDITION`) and before it
  resumes, attaches to or suspends anything, compute that holds another one;
  `runtime/substrate` does (§13.4). This obligation does not apply to a `STATELESS_REPLAY`
  checkpoint, whose required harness state recovery reconstructs from the journal (`EXE-7`). Such a
  backend MUST repeat this check on compute its `Create` or `Restore` resume reports before handing
  it out, and refuse compute that then holds another checkpoint; that compute is left running and
  not handed out, and the host records nothing. A checkpoint identity used for these comparisons
  MUST identify one immutable capture generation: distinct captures cannot reuse an identity, and a
  backend that cannot prove exact equality (or no capture when none is recorded) MUST refuse with
  `api.ErrMemoryStateLost`. A more specific `api.ErrComputeBusy` refusal or proven permanent loss (a
  replaced or missing instance, or memory not restored) takes precedence. Otherwise, an
  otherwise-placeable suspended incarnation whose newest capture is still uploading MUST be
  `api.ErrCheckpointPending` (`UNAVAILABLE`) before attaching, resuming or recapturing. Once the
  upload settles, exact identity is required; an unrecorded capture is `api.ErrMemoryStateLost`, so
  waiting does not make it valid. From a stateful `Fork` it MAY refuse a clone its resume reports
  holding a capture of its own, since the child records none; that refusal is
  `api.ErrComputeBusy` (`ABORTED`), not `api.ErrMemoryStateLost`, since the parent keeps its
  snapshot and a retry clones a new child. A clone the backend cannot show holds none (its client
  does not report it) is refused with `api.ErrMemoryStateLost` (`FAILED_PRECONDITION`) instead,
  since a retry is refused alike. The backend attempts exact release, logging failures at `WARN`
  with the unresolved resource identity, and the host attempts to tombstone the unpublished batch
  (`OPS-27`). This reads only fields the journal already has; a backend that does not need it
  ignores it.
- `RT-4j`: A runtime with dedicated per-session resources MAY implement
  `api.ResourceCleanupRuntime`. `CleanupKey` names the control plane as the runtime's configuration
  identifies it, not a harness alias; an empty key opts out. Two control planes configured alike
  share a key unless the operator names them (the substrate daemon's `-substrate-control-plane-id`).
  `CleanupResources(operation, session_uid)` returns the complete plan before I/O: opaque references
  with no UID, and at most one borrower each, which must be released first. The runtime returns the
  UIDs it proved it created in `Incarnation.Cleanup`, also alongside an error. The host records the
  plan before I/O and confirms only planned references with unchanged UIDs and borrowers. It never
  adopts an object it finds by name, and an unknown outcome stays unconfirmed. A success that proves
  no UID (an Exec that re-attaches, a stateless Resume) created nothing the runtime owns: the host
  drops its plan and confirms its session handle instead. Fork records each child's plan without
  publishing the child, just before that child's runtime `Fork` (§13.4). A runtime MAY also
  implement `api.ResourceReleaseRuntime`: `ReleaseResource` accepts the matching cleanup key,
  planned reference and nonempty provider UID. It MUST act on that exact identity at deletion,
  not look up or mutate a resource by name alone. Only successful deletion or authoritative
  absence acknowledges release; a UID conflict or uncertain result leaves the resource unresolved.
- `RT-4f`: `Describe` returns the harness descriptor the host admits on. It MUST NOT provision
  compute: the host calls it before `Create`, `Restore`, and the fork source step (`RT-1`), in the
  memory-tier override check (`OPS-7`), and when the registry reports a harness's observed
  descriptor. A backend returns either a declaration fixed when it was built (`runtime/substrate`)
  or the descriptor of a harness it asks (`runtime/local` in process, `runtime/remote` over the
  network).
- `RT-4g`: A backend whose `Describe` asks whichever harness answers at an address, so the answer
  can differ from the harness a turn's own connection reaches, MUST say so with a
  `DescribesLiveHarness() bool` method that returns true (`placement.LiveDescriber`;
  `runtime/remote` does). That is the only trigger for the repeated check of `RT-3`. Such a
  backend MUST provision nothing in `Create` and `Restore`: a refusal at the repeated check closes
  the dial and returns, and the host never calls `Stop` for it (`RT-7`), so anything provisioned
  would leak.
- `RT-5`: `Snapshot(EXTERNAL)` is the suspend step. It MUST return a `SnapshotRef` that a later
  `Restore` can use, and its `local` MUST equal the session uid. A failed `Snapshot` (including
  the refusal `RT-4b` allows) returns no ref; `Suspend` then appends no `SUSPEND` and
  `compute_state` does not change. Resume ignores a `SUSPEND` ref whose `local` names another
  session (it treats it as inherited from a fork parent, `OPS-19`) and falls back to an earlier
  `SUSPEND` of its own, or `{local: uid}`, so a runtime that puts its own handle in `local` loses
  the captured state. `memory = true` only if process memory was captured; either tier may report
  it (§13.1). The reference host calls only `Snapshot(EXTERNAL)`,
  and every in-repo backend refuses `LOCAL`. The host stores the ref on the `LIFECYCLE_SUSPEND`
  record (`snapshot_local`, `snapshot_external_uri`, `snapshot_memory`, `snapshot_sealed`); there
  is no side table. For a `REQUIRES_MEMORY_SNAPSHOT` backend that can retain captures,
  `external_uri` or another field in the ref MUST be a stable identity for that exact immutable
  capture generation, so `RT-4i` can distinguish a later unrecorded capture.
- Cold is the session's `compute_state`, which the host derives from the journal (`OPS-17`), not
  a runtime `Status`. A backend with per-session compute suspends it in `Snapshot`; a backend with
  none releases nothing, and its `Status` can still report `LIVE` (§13.4).
- `RT-6`: `Fork` MUST attempt best-effort rollback of resources it proves it created when the
  backend can release them safely. It MUST NOT release a dependency while a borrower may remain,
  including after an unknown create outcome. A backend that checks the
  parent before cloning MUST return an error wrapping `api.ErrSnapshotSuperseded` when it finds the
  parent present but no longer holding the referenced snapshot (resumed, or suspended again with a
  different one). The host maps that error to `ABORTED`, and a retry at the parent's new head is
  meaningful. The rule does not cover a parent that cannot be read: `runtime/substrate` reports a
  parent actor deleted outside the host as `api.ErrMemoryStateLost` (`FAILED_PRECONDITION`), and
  returns any other `GetActor` error, which the reference session service reports as `INTERNAL`. A
  backend that does not check the parent (`runtime/local`, `runtime/remote`, and
  `runtime/substrate`'s replay fork) never returns the error. A backend that sets `ComputeInstance`
  (`RT-4h`) returns the child's from `Fork`, and the host records it on the child's
  `LIFECYCLE_FORK`. Teardown covers only compute the fork created: when `runtime/substrate` finds
  the clone replaced under the child's name before its resume, it leaves the replacement in place
  and fails `ABORTED` (`api.ErrComputeBusy`). The host attempts to tombstone the unpublished batch
  (`OPS-27`).
- `RT-7`: `Stop` is legacy explicit teardown, not part of suspension. The reference host does
  not call it for failed forks (`OPS-27`) or `DeleteSession` (`OPS-35`). It does not call `Stop`
  when a later step of `Exec` or `Resume` fails after `Create` or `Restore`
  succeeded (the allocation confirm, the dial, the `RT-3` check, the fence, the run, an approval
  park's handoff before its `LIFECYCLE_SUSPEND` commits, or the `LIFECYCLE_RESUME` append).
  An eligible failed `Resume` under `OPS-19` first tries bounded reconciliation. Stateless
  Substrate, which reports no `ComputeInstance` and implements `api.ResourceCleanupRuntime` rather
  than `api.CleanupRuntime`, and all override recovery paths proceed directly to the compute guard.
  A reconciliation attempt disarms the handling below only after the compensating
  `LIFECYCLE_SUSPEND` commits or `OPS-19` needs none, or after `Snapshot` returned success and
  therefore made the compute cold but publication failed. For a memory-tier harness the latter is an
  unrecorded checkpoint quarantined by `RT-4b`; a stateless backend may later attach and reconstruct
  from the journal.
  The host logs fixed operational metadata and returns the original `Resume` error. If
  reconciliation is skipped or fails before capture, the host reads the journal and verifies its
  hash chain (`CHAIN-12`) to decide who owns the compute:
  - The journal owns it: the journal as the host reads it after the failure leaves the compute
    `LIVE`, what left it `LIVE` ran on the harness the call runs on, and the runtime returned no
    replacement. `LIVE` here is the host's own fold of the records: it follows `SES-8`, except that
    a `CloseApproval` receipt (`NOT_EXECUTED` or `OUTCOME_UNKNOWN`) changes nothing, since the host
    writes it without compute, so the records before it decide. The stored `compute_state` still
    reads `LIVE` after the receipt (`SES-8`). `LIVE` when the call began does not count once a
    record committed during the call leaves the journal otherwise: after another host's
    `LIFECYCLE_SUSPEND`, `Create` or `Restore` may have woken the compute that host suspended
    (`runtime/substrate` resumes a suspended actor), and the next case applies. A turn ran on the
    harness its `EXECUTION_START` names (this harness or an alias of it), or on the session's own
    harness when it names none; a fork child's turn re-driven across its `FORK` marker is still that
    turn. A `LIFECYCLE_RESUME` ran on the session's own harness or on the harness of a turn with a
    record after the latest `FORK` marker before it (any turn when there is none): a resume
    re-drives a pending turn on that turn's harness, and two resumes that both found the turn
    pending can each run on it, the second appending its `LIFECYCLE_RESUME` after the first's. When
    all of those are the call's harness, the resume ran there. A host with one harness counts every
    turn and resume, unless the journal does not attribute its turns (the third case). After a turn
    or resume on another harness (an `ExecRequest.harness` override, either way), `LIVE` is that
    harness's compute, not what this call's backend returned. A
    replacement is a nonempty `Incarnation.compute_instance` other than the latest one this
    harness's turns, or the session's `FORK` marker, recorded: the run refuses it
    (`api.ErrMemoryStateLost`), and `LIVE` is the replaced instance. The host returns the error
    unchanged.
  - Another owner may hold it: a record committed during the call, or the call failed on a
    checkpoint in progress, a newer fence, or a deleted session. The host releases nothing.
  - The owner is unknown: the host cannot read the journal or verify its chain, the journal ends
    before the head it had when the call began (a lost tail can leave a prefix that verifies and
    reads `LIVE`), the journal reads `LIVE` but does not attribute every turn to one harness, or
    `LIVE` comes from a `LIFECYCLE_RESUME` that may have run on the call's harness or on another
    one, and the journal does not record which. A journal does not attribute its turns when its
    chain verifies but it holds a record replay rejects for who wrote it: an `EXECUTION_START` with
    no `execution_id` or no payload, after other records of its `execution_id`, or naming a harness
    other than that `execution_id`'s first `EXECUTION_START` (one naming the same harness is not a
    conflict), a record with no `execution_id` that no legacy writer would have written there, or,
    right after an unfinished legacy turn (its last record, lifecycle markers aside, is not `END` or
    `ERROR`), a record with an `execution_id` other than an `EXECUTION_START`. The host then
    releases nothing unless the runtime returned a replacement, on a host with one harness too. For
    a `LIFECYCLE_RESUME`, it releases nothing when the call runs on one of those harnesses and the
    runtime returned no replacement; when it runs on none of them or the runtime returned a
    replacement, nobody owns the compute.
  - Nobody owns it: the host calls `api.CleanupRuntime.ReleaseSession` for the session, bounded at
    30s and detached from the caller's cancellation. After a successful release it returns the error
    unchanged. A peer that has only fenced shows in no record, so where the journal implements the
    conditional fence methods (`STORE-7`), a `Resume` reads the session's fence before restore,
    failing with the read's error and restoring nothing if it cannot, and rereads it before it
    releases. If the current fence is neither that one nor one the call minted since, another owner
    may hold the compute. The owner is unknown if the fence cannot be read, or if it is still one
    the call only read and is newer than the last record's (`LOG-3`): its holder has written
    nothing, so it may be a peer using the compute or a call that ended. It is unknown as well if
    that record's fence changed between the two reads. In each of these cases the host releases
    nothing. The reread does not make the release exclusive: a peer that has restored the compute
    but not fenced yet, or that fences between the reread and `ReleaseSession`, can still lose it.

  In the second and third cases, or when the backend has no `api.CleanupRuntime` or the release
  fails, the error is a `placement.ComputeLeftRunningError` (`placement.ErrComputeLeftRunning`).
  It names the incarnation, wraps the original error, and says in fixed text why nothing was
  released; the journal, verification or release error behind that is only in the `Cleanup` field,
  and the host log carries the same fixed text. The public code is the original error's. Under
  `session.WithAuthorization`, which replaces an `INTERNAL` message with `internal error`, such an
  `INTERNAL` failure keeps fixed text naming the incarnation ID and, when the runtime returned
  one, the compute instance, with nothing from the cause or the request:
  `internal error; compute instance "<id>" (uid "<instance>") may still be running`. The host
  keeps no handle to that incarnation; a later `Exec` reaches it through `Create` (`RT-4e`) and a
  `Suspend` through `Snapshot`.
- `RT-8`: `Capabilities` reports `memory_snapshot`, `cow_fork`, `attest`, and `gpu_state`. Only
  `memory_snapshot` affects placement (`RT-2`, `OPS-7`).
- The reference host does not call `Status`.

### 13.4 Reference backends (informative)

The SQLite placement path durably records allocation intent before Create/Restore and confirms
only the returned session-scoped handle, not an immutable compute-instance identity. A replaced
compute instance can reuse the same handle. Confirmation gets a bounded context independent of
client cancellation once the runtime returns. A successful confirmation atomically replaces prior
confirmed, unreleased attempts for the same (session, backend key, handle), retaining the attempt
being confirmed, not the one with the greatest random ID. Unresolved attempts and released history
are preserved, so repeated unknown outcomes can still grow the ledger. Confirming or releasing a
compacted attempt returns `sqlitelog.ErrAllocationNotFound`; cleanup must reread the live inventory
if a late confirmation retires a paged attempt. Addresses and call credentials are not inventory.
Optional `api.CleanupRuntime` keys identify exact non-destructive release configurations, not
harness aliases or a generic Stop fallback. Version 7 adds the allocation ledger and inventory
completeness/evidence columns. It enables no reclamation. Every newly created inventory remains
incomplete, as does every migrated row; tracking a later restore does not certify a previous
untracked fork. A host embedding `sqlitelog` can establish coverage by calling
`Store.CertifyInventory` only after explicit reconciliation. Stop all old writers before migration
and never downgrade the migrated journal to v0.3.0 or older.

Version 10 adds one `allocation_resources` row per planned resource and `allocation_borrowers`
edges (`RT-4j`). With v12, Fork reserves hidden `sessions` rows before child effects (`OPS-27`). Each
child's plan still uses `BeginUnpublishedAllocation` immediately before its runtime Fork. The
cleanup worker and cleanup-complete state come later. The `canonical_resource_id` column ships
empty for that later work. Rollout is in §18.

- `runtime/local`: serves the harness in the host process over a unix socket shared by all
  sessions. `Describe` asks that in-process harness. All capabilities false.
  `Snapshot(EXTERNAL)` returns `{local: id, memory: false}`; `Create`, `Restore`, and `Fork`
  return an incarnation at the shared socket. It has no per-session compute, so `Snapshot`
  releases nothing and its `Status` still reports `LIVE` after a suspend.
- `runtime/remote`: points every incarnation at an operator-configured harness address. `Describe`
  dials it, and the backend is a `LiveDescriber` (`RT-4g`). Same capabilities and snapshot refs as
  local. `Create`, `Restore`, and `Fork` provision nothing, and `Stop` leaves the harness running.
- `runtime/substrate`: `memory_snapshot = true` by default, driven through its own `ControlClient`
  interface. `WithVolumesOnly()` sets that capability false, so memory-required admission refuses.
  `Describe` returns the descriptor it was built with. `Create` attaches to a running actor, resumes
  a suspended one, and creates one only when none exists (`RT-4e`). `Snapshot` suspends the actor's
  per-session compute and returns the newest snapshot's URI only if its durable copy is completed,
  with `memory = true`
  only for observed MEMORY fidelity. VOLUMES and ROOTFS report false; unspecified or unrecognized
  fidelity also reports false for default stateless replay, not proof of files-only capture.
  `WithVolumesOnly()` requires observed VOLUMES and a nonempty URI; a memory-required descriptor or
  recorded compute instance instead requires MEMORY and a nonempty URI. Missing or mismatched
  evidence refuses without a ref, so no `SUSPEND` is journaled. Combining VOLUMES-only with a memory
  requirement refuses direct `Snapshot` calls too. The option validates results; template settings
  remain operator-owned. Invalid checkpoints wrap `api.ErrInvalidCheckpoint` and are
  `FAILED_PRECONDITION` from Suspend/Fork; the actor may already be suspended when capture refuses,
  but no ref or SUSPEND is recorded. Create and Restore check a suspended actor's durable URI and
  configured fidelity before resuming it. Restore decides whether MEMORY is required from the
  backend descriptor, not from a legacy `SnapshotRef.Memory` bit, because journals written before
  this change recorded `Memory: true` on every Substrate suspend, including stateless actors.
  A RESUMING or SUSPENDING actor is `api.ErrComputeBusy` (`ABORTED`) before other checks. A
  RUNNING actor keeps the no-op resume, so a repeated Resume, a Resume retried after a failed dial
  and stateless interrupted-turn recovery after an earlier Suspend succeed. Ordinary interrupted
  memory-tier turns are refused before Restore (`EXE-46`); for memory tier, a nonempty
  observed UID that differs from the nonempty recorded one is `api.ErrMemoryStateLost` before the
  resume. For a stateless or VOLUMES-only backend, held URI refs are checked only against a
  SUSPENDED actor, which must hold exactly that durable checkpoint: a stale ref wraps
  `substrate.ErrSnapshotNotRestorable` and `api.ErrInvalidCheckpoint` (`FAILED_PRECONDITION`), so
  inspect and explicitly Suspend again rather than retry it. Control-read refusals are `INTERNAL`.
  Default stateless empty-URI recovery ignores the legacy Memory bit; memory-descriptor no-held
  attachment (`Memory:false`) remains available for an actor that holds no capture of its own,
  but cannot authorize unsafe turn re-entry (`EXE-46`). VOLUMES-only requires a held URI. Suspended fidelity
  admission still applies to every recovery path. Create/Exec check fidelity/readiness; for a
  memory tier they also compare the journal's recorded checkpoint (`RT-4i`, below).
  Memory-required non-MEMORY evidence also wraps `api.ErrMemoryStateLost`. GetActor must report
  that evidence too. An identified SUSPENDED actor with authoritative generation-zero/empty-list
  evidence can report `ActorInfo.NoSnapshotHistory` for first placement between CreateActor and its
  first ResumeActor. False means present or unknown
  history, not an exemption; borrowed fork snapshots and refused captures do not qualify. At the
  pinned Substrate, an unsourced `CreateActor` records the template's current golden tag as
  generation 1, so this exemption exists only when golden snapshots are disabled or unavailable.
  Capture never uses this exemption. The adapter selects the highest generation before durable
  completion (later ties win). A newest pending/local-only entry exposes no URI/fidelity and sets
  `ActorInfo.SnapshotNotReady`, plus `ActorInfo.SnapshotPending` only for an explicit `PENDING`
  upload; Snapshot returns zero ref for it. For a `REQUIRES_MEMORY_SNAPSHOT` harness, whose journal
  never records a checkpoint that is not ready, such an entry is a capture the journal did not
  record: Restore, Create's attach and `Snapshot` (before suspending) refuse a suspended actor that
  holds one with `api.ErrMemoryStateLost` (below), and as not ready only while its upload is
  pending; once that upload completes it is refused the same way, so neither waiting nor an explicit
  Suspend recovers the session. For a stateless or VOLUMES-only actor, Restore of a suspended actor
  and suspended attachment refuse with `substrate.ErrSnapshotNotReady` (wrapping
  ErrSnapshotNotRestorable), not permanent memory loss unless the actor is proven replaced. There, a
  pending upload also wraps `api.ErrCheckpointPending` (`UNAVAILABLE`): compute may already be
  released without a SUSPEND record, so once it completes, Suspend again to record the new ref
  before Resume; the older ref is stale. Local-only state wraps `api.ErrInvalidCheckpoint`
  (`FAILED_PRECONDITION`): it may never upload, so inspect and explicitly establish a durable
  checkpoint instead of waiting. The adapter requests a synchronous suspend (an unset mode is
  asynchronous at v1), so `SuspendActor` capturing a `RUNNING` actor returns only once its
  upload completed. An actor already `SUSPENDED`, for example by a worker-requested asynchronous
  suspend, is returned as it is in any mode, its upload still `PENDING` until the background upload
  completes: Suspend refuses it as pending, and suspending again does not upload it. This
  conservatively refuses default attachment to an out-of-band pending or local-only capture.
  Readiness is not effective restore-source evidence. These client checks can race lifecycle
  operations or router ingress; only Substrate can atomically bind expected snapshot/state to
  resume. Known limit: the effective resume source can differ from the durable checkpoint the
  adapter validated. Actors suspended outside sessions may hold an actor-local checkpoint that
  Substrate prefers on resume, while the adapter reports only durable checkpoint evidence.
  Validation can falsely refuse recoverable local state or accept a fidelity that does not meet the
  backend's requirement. A newest local-only checkpoint is conservatively refused; local preference
  can still make durable VOLUMES pass validation while resume restores local MEMORY. Likewise, when
  a durable snapshot's recorded `ActorTemplate` UID differs from the actor's current template UID
  (for example because the template was deleted and recreated under the same name), pinned Substrate
  restores at VOLUMES scope: a memory-tier session can pass durable MEMORY validation yet still
  cold-boot and lose RAM. Both cases remain open in
  [issue #192](https://github.com/agent-primitives/sessions/issues/192); held-URI/readiness checks
  do not solve effective-source validation. A resume that Substrate (since v0.5.0) binds to a worker
  whose sandbox runtime cannot restore the recorded runtime of the MEMORY snapshot it restores from
  does not restore that memory: v0.5.0 restores the snapshot's volumes only and v0.6.0 and v1 its
  root filesystem, and in both cases the actor loses RAM. The adapter reports it as
  `ActorInfo.MemoryNotRestored`, and for a `REQUIRES_MEMORY_SNAPSHOT` harness the backend refuses
  that actor with `api.ErrMemoryStateLost` wherever it would hand it out (Create, Restore, a
  stateful Fork's clone) and before `Snapshot` suspends it, recorded compute instance or not.
  `Snapshot` refuses a RESUMING or SUSPENDING actor with `api.ErrComputeBusy` (`ABORTED`) before its
  other checks, as Restore does, since the operation moving it may still record its capture.
  `SuspendActor` takes no precondition, so `Snapshot` also refuses, with `api.ErrMemoryStateLost`, a
  suspend whose `ActorInfo.UID` or `ActorInfo.CaptureLineage` differs from the actor it checked (a
  replacement, a capture followed by a resume, or a resume onto another runtime, in between); the
  refused capture stays on the suspended actor. The refusal sticks through the journal (`RT-4i`):
  for a `REQUIRES_MEMORY_SNAPSHOT` harness, Create's attach, Restore and `Snapshot` (Suspend, and a
  stateful fork's capture of the parent) refuse with `api.ErrMemoryStateLost`, before `ResumeActor`
  or `SuspendActor`, an actor, SUSPENDED or RUNNING, whose newest snapshot is not the one the latest
  recorded `SUSPEND` names or, with none recorded, that holds a capture of its own
  (`ActorInfo.NoCapture` false). Restore and Create, on an attach or on the actor it just created,
  check the actor a successful `ResumeActor` reports the same way (Create reads the recorded
  checkpoint again), since a capture can land between the check, or the create, and the resume; a
  refused actor is left running and not handed out. A stateful `Fork` checks the clone its
  `ResumeActor` reports against the child's empty checkpoint, so a clone another caller resumed and
  captured before that resume is refused with `substrate.ErrActorBusy` (`ABORTED`) and logged at
  `WARN`. The runtime attempts exact-UID release and logs a `WARN` identifying any resource it
  tries and fails to release. It retains the tag if actor release is unresolved. The host attempts
  to tombstone the unpublished batch (`OPS-27`), and a retry clones a new child.
  This sees only what the response reports; it is no precondition on the resume. It fails closed: a capture whose `SUSPEND` append
  failed, another host's capture before its append, or a suspend outside sessions is refused too,
  and nothing in sessions recovers the session after it. One window remains: a crash, revert and
  resume onto a worker of the same runtime between the check and the suspend keeps the lineage and
  the newest snapshot, so the capture lacks the turns since the last checkpoint. Only a precondition
  on `SuspendActor` that substrate enforces (the worker assignment, generation or UID checked)
  closes it; v1 has none on `SuspendActor` (which takes only a durability mode) or
  `ResumeActor`. A router resume alone keeps the recorded checkpoint, but a suspend by any other
  caller, such as a gateway's idle suspend, leaves a capture no `SUSPEND` names, so the host must be
  the only caller that suspends a `REQUIRES_MEMORY_SNAPSHOT` harness's actor. One outside suspend
  inside the window with no resume after it is the capture `Snapshot` would have taken, and is
  recorded. `Snapshot` and `Restore` do not create missing actors. When no actor exists (for example
  a fresh session before any `Create` reached `CreateActor`, and not a fork child, or an actor
  deleted outside the host) both fail with the control API's `NOT_FOUND` (substrate module pinned in
  `integrations/substrate/go.mod`, `cmd/ateapi/internal/controlapi/actor.go`). A `Restore` of a ref
  that holds a checkpoint (a durable URI, any VOLUMES-only ref, or a RAM checkpoint) whose actor is
  gone, deleted or lost to a substrate reinstall, is refused before any resume or create with
  `api.ErrInvalidCheckpoint` (`FAILED_PRECONDITION`), plus `api.ErrMemoryStateLost` for a
  `REQUIRES_MEMORY_SNAPSHOT` harness; nothing is created or journaled. The message names the actor,
  never the snapshot URI. A ref that records a checkpoint (a durable URI, or a RAM checkpoint) also
  names the session's latest `SUSPEND`; a VOLUMES-only default ref of a session that never suspended
  has no `SUSPEND`, so its message says only that the session's compute cannot be resumed. Any other
  ref keeps the `NOT_FOUND`, reported as `api.ErrMemoryStateLost` for a `REQUIRES_MEMORY_SNAPSHOT`
  harness. For such a harness it sets `ComputeInstance` to the actor's UID (`RT-4h`), refuses to
  create an actor for a session with started turns (`RT-4e`), refuses before resuming an actor whose
  nonempty UID differs from the nonempty recorded one, and after a failed restore reports lost state
  only when `GetActor` finds no actor or one whose UID is not the recorded one; with no UID
  recorded, only an actor that does not hold the session's snapshot after a `NOT_FOUND` resume. An
  actor that another operation holds is `api.ErrComputeBusy` (`ABORTED`).
  [`docs/substrate-conformance.md`](docs/substrate-conformance.md) has the details. A failed
  `Create` can still leave an actor: `CreateActor` succeeded and the `ResumeActor` after it failed.
  In the pinned module a `SuspendActor` on a suspended actor and a `ResumeActor` on a running one
  succeed without doing anything, so a repeated `Suspend` and a `Resume` of a running actor, with or
  without a held ref, both succeed. `Fork` clones the parent's snapshot for a
  `REQUIRES_MEMORY_SNAPSHOT` descriptor and creates a fresh actor otherwise. The adapter that talks
  to agent-substrate is the separate Go module [`integrations/substrate`](integrations/substrate/),
  an example of the runtime contract. The core module does not import it; CI asserts `go list -deps
  ./...` contains no `agent-substrate` import.

## 14. Harness registry

The `HarnessRegistry` service ([`api/harness_registry.proto`](api/harness_registry.proto)) is an
operator API. The reference host serves it only on a separate listener bound to a literal loopback
address, never on the Sessions listener.

- `REG-1`: A `RegisterHarness` name MUST be an RFC 1123 DNS label (`INVALID_ARGUMENT`). A
  reserved or statically configured name is `ALREADY_EXISTS`. Statically configured names are
  not validated this way.
- `REG-2`: A spec MUST have exactly one placement, a resumability other than unspecified, no unknown
  fields or enum values, and canonical bytes (`CHAIN-1`) of at most 4096 bytes; else
  `INVALID_ARGUMENT`.
- `REG-2a`: Which placements a host can instantiate is host-defined. A valid spec whose placement
  this host cannot build is `FAILED_PRECONDITION`, with nothing stored. The reference
  `agentsessionsd` builds `remote` placements and refuses `substrate` this way, in its substrate
  build too, which serves substrate harnesses only from `-substrate-harness`.
- `REG-3`: `RegisterHarness` is idempotent on `spec_digest` (§7.5): the same spec returns unchanged
  (or reactivated if retired, keeping the uid); a different spec under a taken name is
  `ALREADY_EXISTS`.
- `REG-3a`: `CreateHarness` is create-only registration. It MUST check that the name has no
  registration row and is not reserved, and insert the new row, in one transaction of the store
  every host sharing the journal uses, so of concurrent `CreateHarness` calls for one name, on any
  hosts, at most one succeeds. It validates as `RegisterHarness` does (`REG-1`, `REG-2`) before it
  reads registration rows, so an invalid spec is `INVALID_ARGUMENT` even under a registered name.
  For a request that passes `REG-1` and `REG-2`, a name with a row (`ACTIVE` or `RETIRED`, any spec,
  loaded on this host or not), a static name, or a reserved one is `ALREADY_EXISTS`, and the refusal
  stores, reactivates and loads nothing; a free name can still fail `REG-2a`. A call that ends in
  `DEADLINE_EXCEEDED`, `CANCELLED` or a transport error may have committed, and a retry then returns
  `ALREADY_EXISTS`; a client SHOULD inspect the name with `GetHarness` rather than retry.
  `spec_digest` says whether the stored spec is the one requested, not which caller stored it. A
  server built before `CreateHarness` returns `UNIMPLEMENTED` and changes nothing.
- `REG-4`: `RetireHarness` is idempotent, rejects a reason over 1024 bytes, and is
  `FAILED_PRECONDITION` for a static harness and `NOT_FOUND` for an unknown one. A retired harness
  refuses new sessions only; existing sessions keep running on it.
- `REG-5`: A stored registration that cannot be loaded stays reserved and is unservable
  (`FAILED_PRECONDITION` at routing). Registry entries are never replaced in place.
- `REG-6`: Sessions on a registered harness are pinned (`OPS-6`).

## 15. API surface

- `API-1`: The API is the gRPC services `agentsessions.v1.Sessions`, `agentsessions.v1.Harness`, and
  `agentsessions.v1.HarnessRegistry` defined in [`api/`](api/). There is no HTTP/JSON mapping.
- Message- and field-level semantics are in [docs/api-reference.md](docs/api-reference.md),
  generated from the proto comments. Where that reference and this document disagree, the
  disagreement is a defect to report; neither silently wins.
- The Go SPI (`api.Harness`, `api.EventSink`, `api.Runtime`) mirrors the wire types and is the
  in-process form of the same contracts.

## 16. Conformance

### 16.1 Reference suite

[`conformance/`](conformance/) is a Go test suite run against the reference stack (SQLite store,
controller, echo or test harness, in-process or over `Harness.Connect`). No runtime backend is
involved, and `TestApprovalRawProtocol` uses neither controller nor journal.

| Test | Asserts | Requirements |
|---|---|---|
| `TestReplayReconstructsNondeterministicOutput` | Reconstruction reproduces recorded output with 0 model calls | `I0`, `I1` |
| `TestMultiTurnResumeContinue` | Three turns on three incarnations of one journal; chain verifies | `EXE-1`, `CHAIN-9` |
| `TestCrashMidTurnRedriveAtMostOnce` | Truncated `END` recovers with 0 model calls and one output | `EXE-21`, `EXE-23` |
| `TestCrashAfterUsageDoesNotDuplicateAccounting` | Recovery after `USAGE` leaves exactly one `USAGE` | `EXE-21` |
| `TestReplayServesRecordedProviderUsage` | Recorded usage served with the completion | `I0` |
| `TestResumeCutBeforeUsageJournalsZeroOrNoUsage` | Cut between `OUTPUT` and `USAGE` serves zero usage | `EXE-21` |
| `TestForkEquivalence` | Child prefix hashes equal the parent's; both chains verify | `CHAIN-8` |
| `TestSingleWriter` | A second controller with a stale cursor (0) is rejected | `LOG-7`, `EXE-2` |
| `TestTamperedJournalRefusedBeforeUse` | A stored `OUTPUT` changed without its hash refuses reconstruction, recovery and `Exec` with 0 model calls and no append | `CHAIN-12` |
| `TestIntegrityGoldenVectorCrossImpl` | Python verifier reproduces the Go `content_hash` (skipped without python3) | `CHAIN-11` |
| `TestCrashMidToolCallAtMostOnce` | Declared trailing intent re-driven under the same key; one effect, one receipt | `TOOL-10`, `TOOL-11` |
| `TestCrashMidToolCallUndeclaredRefused` | Undeclared trailing intent refused; no executor call, journal unchanged | `TOOL-10` |
| `TestControllerMediatedToolRequiresKey` | Keyless call rejected; no `TOOL_CALL` recorded | `TOOL-4` |
| `TestUnmediatedToolCallRejected` | Unspecified mediation rejected | `TOOL-1` |
| `TestReplayNeverReachesTheProvider` | A real HTTP provider client sees 1 request live, 0 on replay | `I1` |
| `TestStreamingDoesNotChangeTheJournal` | Streamed turn journals one finalized `OUTPUT` | `EXE-12` |
| `TestReplayEmitsNoDeltas` | Reconstruction emits no deltas and makes 0 model calls | `EXE-12`, `I1` |
| `TestWireDescribeRoundTrip` | Descriptor survives the gRPC round trip | `WIRE-1` |
| `TestWireReplayRefusesUnmediatedHarnessBeforeConnect` | An unmediated descriptor is refused before opening `Connect` or invoking `Run` | `EXE-41`, `WIRE-3a` |
| `TestWireReplayBindsClassToConnectPeer` | A mediated `Describe` cannot authorize an unmediated peer selected for `Connect`, including through a harness decorator | `EXE-41`, `WIRE-3a` |
| `TestWireReplayPropagatesClassCheckThroughDelegatingServer` | A server delegating to another wire harness preserves reconstruction intent, so the inner stream also checks its class before `Start` | `EXE-41`, `WIRE-3a` |
| `TestWirePropagatesExecutionID` | Remote `Start` execution id equals the journal's | `WIRE-4` |
| `TestWireFailedHarnessSurfacesError` | Remote failure journaled as `ERROR`, not `END` | `EXE-5`, `WIRE-12` |
| `TestWireSinkErrorEndsInvocation` | A harness that handles a provider error completes in process but fails over the wire | `EXE-33` |
| `TestWireNondeterministicReplay` | Remote reconstruction is byte-identical with 0 model calls | `I1` |
| `TestWireControllerMediatedTool` | Host executes once; replay does not re-execute | `TOOL-5`, `TOOL-9` |
| `TestWireToolRequestChangesFailReplayAndRecovery` | Changed id, name, args, mediation, or key diverges with 0 executor calls | `TOOL-8` |
| `TestWireExecutionStartReopenResumeReplayAndFork` | Resume, replay, and fork deliver the original `Start` | `EXE-19`, `OPS-15` |
| `TestApprovalRawProtocol` | Protobuf-only peer: approval before receipt, park ack and close | `APR-10` to `APR-12` |
| `TestWireMemoryTierApproval/park` | A memory-tier gated call journals `TOOL_CALL` and `APPROVAL_REQUEST` and parks; 0 executor calls | `APR-1`, `APR-2` |
| `TestWireMemoryTierApproval/approve` | After a decision and reopen, the gated call first (no prefix) runs the executor once; receipt, then `END` | `APR-14`, `APR-16` |
| `TestWireMemoryTierApproval/deny` | A denial returns the `APPROVAL_DENIED` receipt with 0 executor calls | `APR-12`, `APR-16` |
| `TestWireMemoryTierApproval/wrong_first_call` | A first call other than the gated call diverges with one `ERROR` and no receipt; a later compliant recovery completes | `APR-16`, `EXE-14` |
| `TestWireMemoryTierApproval/stateless_unchanged` | `STATELESS_REPLAY` recovery still serves the prefix first | `EXE-21` |
| `TestApprovalCloseWire` | After `CloseApproval`, recovery serves each closed state to a protobuf-only peer as approval then `NOT_EXECUTED` or `OUTCOME_UNKNOWN` receipt, with no executor call | `APR-11`, `APR-12`, `APR-18`, `APR-19` |

CI also runs `python3 hack/verify_chain.py --golden` and `hack/verify_chain.sh` (`CHAIN-9` to
`CHAIN-11`).

### 16.2 Coverage limits

- The suite is wired to the Go reference implementation. It is not packaged as a black-box suite
  that another host, store, harness, or runtime can run against itself.
- TODO(spike): Package `conformance/` (or a subset) as a black-box suite with requirement ids, so
  independent implementations can claim a class from §4.
- Requirements without a conformance test are pinned by unit tests in the implementing package;
  some are untested and are listed in §19.

## 17. Security considerations

The reference implementation protects the integrity of the record, not access to the system. See
[docs/security.md](docs/security.md) for deployment guidance.

- The reference daemon authenticates and authorizes no RPC, and no hop it assembles uses TLS.
  Any caller that reaches its Sessions port can call every RPC, including `Approve`.
- Go hosts can opt into `authn.NewInterceptors` for all unary and stream RPCs on a server, with
  no method exemptions. `off` skips verification and installs no identity. `required` needs a
  `CallerVerifier`; unknown modes or a nil required verifier fail construction. The verifier owns
  credential parsing and trust validation, including rejection of missing, malformed, duplicate
  and expired credentials. It returns an exact `api.CallerIdentity` and a future `ValidUntil`.
  Invalid identities/expiry or verifier errors return generic `UNAUTHENTICATED`, never an
  anonymous fallback. Only the interceptors install the private context read by `authn.Caller`.
- Unary calls authenticate once at admission. Credential expiry does not add a handler deadline,
  end the call, or remove its verified caller; caller cancellation/deadlines still apply, but the
  interceptor preserves the handler's returned result and status.
  Only authenticated stream contexts end at the earlier caller deadline or credential expiry. Expiry
  returns `UNAUTHENTICATED`; caller cancellation/deadlines retain their status codes. Cancellation
  is cooperative: no in-stream refresh, interruption of transport I/O already in progress, or undo
  of in-flight effects is promised. If expiry interrupts a running `Exec` harness and it returns an
  error, the controller journals a best-effort `ERROR`, unless stopped after an approval intent.
  Retrying `Exec` with inputs and a fresh credential starts a new turn, rather than automatically
  continuing the interrupted one; pending approvals still follow `OPS-14`. An `ERROR` does not
  prevent later `Resume` recovery (`EXE-6`). Expiry before the harness runs need not journal an
  `ERROR`. Verification runs once per RPC, so revocation before `ValidUntil` is not noticed by an
  admitted unary call or an open stream. Authentication alone is not isolation: these interceptors
  provide neither per-RPC authorization nor TLS, and the daemon has no required-mode switch.
- Custom Go hosts can opt into `session.WithAuthorization(api.Authorizer)` on `NewService` and
  `session.WithRegistryAuthorization(api.Authorizer)` on `NewHarnessRegistry`. Missing verified
  caller MUST be `UNAUTHENTICATED`, including direct handler calls, before validation. Nil policy
  MUST fail closed. The default service remains unenforced. Checks MUST precede runtime IO, fence
  minting, first stream frame and approval repair. The action mapping is Get/Replay → read, Exec →
  exec, Suspend → suspend, Resume → resume+exec, Delete → delete, Cancel → cancel then
  `UNIMPLEMENTED`, Approve → read+approve, CloseApproval → read+approval.close. Inputless Exec
  entering approval-recovery Resume also MUST check resume; ordinary Exec, including restoration of
  suspended compute, requires only exec. The Resume RPC MUST check resume+exec even for a no-op.
  Create MUST check global create before inserting the verified caller as immutable owner;
  auto-create Exec also checks exec on the prospective UID before insertion. Fork checks parent fork
  and global create but MUST refuse `FAILED_PRECONDITION` before discovery/effects until
  owner-before-log child publication is available.
- ListSessions MUST check global list and filter exact verified owner in SQL before keyset paging.
  Registry uses distinct global registry.read/list/register/retire actions, including read before
  observed Describe. Global actions carry empty UID/owner; requests cannot supply ownership.
  Every Go `api.AuthorizationRequest.Method` MUST carry the full originating RPC path, including
  direct handler calls and compound, recovery and global checks. For example, an inputless Exec
  checking resume retains `/agentsessions.v1.Sessions/Exec`, not the Resume path. This is a Go SPI
  field, not a protobuf message or wire field.
  The first `OwnerAllowlistAuthorizer` policy composes ordinary owner checks with exact-caller
  allowlists for create/list/approve/registry actions. Ownership alone MUST NOT authorize approve;
  with this policy an approver must also own the session. `approval.close` is an owner action:
  it can deny or revoke an approval but never grant one, so `OwnerAuthorizer` allows it for the
  owner and the allowlist policy delegates it unchanged. Unknown actions and mint remain denied.
- Mutation owner lookups for Exec, Suspend, Resume, Fork, Approve, CloseApproval and DeleteSession
  MUST probe deletion admission (`OPS-30`) after authentication. The probe MUST acquire and release
  shared admission before owner SQL or policy evaluation; it MUST NOT lease SQL. An exclusive Delete
  present at the probe MUST return `ABORTED` without waiting for SQL, even for a verified non-owner
  who knows the UID. This can disclose deletion in progress, but grants no access. The probe can
  race a later Delete; subsequent mutation guards remain authoritative. Owner queries, including
  later-denied queries, MUST NOT hold admission while waiting for SQL. Get/Replay remain unguarded
  audit reads; Cancel is unchanged.
- Once the deletion probe permits owner lookup, unknown sessions and policy refusals MUST return
  the same generic `PERMISSION_DENIED`. Existing unbound rows MUST reach the policy with a zero
  `Owner`; `OwnerAuthorizer` denies them, but custom policies MAY allow them. Only
  `api.ErrPermissionDenied` (possibly wrapped) is policy denial; unexpected policy/store failures
  MUST be sanitized `INTERNAL`; an `INTERNAL` Exec or Resume failure that left compute running
  keeps only its fixed `RT-7` report after `internal error`. Caller cancellation/deadlines retain
  their codes. Policies own their failure logs and metrics; services MUST NOT log raw policy causes.
  In enforced mode only, `INTERNAL` diagnostics MUST include `request_id`, `method`, `error_kind`
  and stable `error_category`. Known trusted host/store errors MUST log the full cause with category
  `host`. Model/provider/harness and other unknown-origin errors MUST NOT log message text: category
  MUST be `execution` for Exec/Resume, `runtime` for Suspend/Fork, or `external` for other methods.
  Unknown mixed execution/runtime phases MUST fail closed; store faults inside runtime MUST NOT
  qualify as trusted unless known at the service storage boundary. No heuristic redaction is used.
  Registry diagnostics and startup warnings use the logger supplied by `session.WithRegistryLogger`,
  independently of the Sessions service's `session.WithLogger`. Absent or nil, the registry logger
  defaults to `slog.Default()` captured at construction.
  Request metadata, credentials and session payloads remain excluded; trusted/off behavior is
  unchanged. This diagnostic-only exception does not permit sensitive data in errors; see
  [log data policy](docs/observability.md#data-policy).
  Enforced Approve ignores request actor and stores an empty actor. It normalizes before retry
  comparison; historical nonempty actors are not identical retries. Approve records the verified
  caller as `ApprovalResult.verified_approver` and binds exact retries to it (`APR-7`, `APR-8`).
- Embedded enforcement still opens off-marked journals: unenforced hosts and CLI writers can bypass
  it. It is not cross-host isolation or supported required-mode deployment. Activation still needs
  owned fork reservation, journal policy/startup validation, daemon required-mode wiring and TLS
  assembly. There is no same-pod or self-dial exemption.
- `IdentityRef` (session identity, `Event.actor`, `ApproveRequest.identity`) is caller-supplied
  provenance. It MUST NOT be read as authenticated identity.
- `project` is a listing filter, not a tenancy boundary.
- On the default service, any caller can delete any session it can name, irreversibly. Deletion is
  neither erasure nor access revocation: the journal, `config`, and metadata stay readable through
  `GetSession` and `Replay` (`OPS-33`), and compute and snapshots are retained until an operator
  reclaims them (`OPS-35`).
- The harness is trusted code. Host mediation is a determinism mechanism, not containment; isolation
  comes from the runtime backend, and `runtime/local` has none. An unmediated harness (§8.8) also
  sends the model calls it makes itself from its own compute, and only the runtime's egress, not the
  host, can see or limit those calls.
- Provider credential invariant: where the runtime isolates the harness from the host, the value
  of a provider credential MUST NOT enter the harness's compute, in either class (§8.8): not its
  environment, filesystem, memory, or a snapshot of any of them. `runtime/local` isolates nothing,
  so its harness shares the host's credentials. A mediated harness needs no credential, because
  the host makes its model calls with one the host holds; the reference daemon reads it from its
  environment, never its arguments. An unmediated harness holds only a placeholder, which the
  runtime's egress replaces with the credential on the way to the provider (`EXE-40`). That
  egress is a runtime capability this specification does not define, and the host cannot check
  that it is in place. A runtime that cannot inject the credential cannot host an unmediated
  harness under this invariant.
- The runtime's egress policy, which hosts and ports the compute may reach and which credential
  the egress injects, is runtime configuration, not session state: it is not journaled and plays
  no part in replay. A runtime that applies one installs it before the compute first runs, so no
  turn runs without it. The reference substrate backend does this with `WithEgressPolicy`, and
  replaces a stored policy that differs from the configured one before each later resume
  ([docs/security.md](docs/security.md#runtime-egress-policy)).
- The invariant keeps the value out of the harness, not its use. An unmediated harness can send
  any request the egress allows with the injected credential, and the host neither bounds nor
  records that spend (`EXE-41`). Its prompts and outputs pass through the egress, which must see
  the request to inject the credential, so the egress is trusted with session content as well as
  the credential.
- On Substrate v1.0.0 the reach of an installed policy follows from its source. The policy is stored
  per actor name and deleted only with the actor, so a suspend and resume keeps it unless the
  backend replaces it. The egress gateway reads it per request by actor name through a cache of at
  most 10 seconds (`cmd/atenet/internal/router/egress/policycache.go`) and denies an actor without
  one. A cached "no policy" can therefore only deny, and only within 10 seconds of a lookup of the
  same actor name made before the install; an actor deleted and recreated under its name can see the
  old actor's policy for as long.
- TODO(spike): Verify end to end, against a live gateway, that an installed policy is enforced
  (an allowed host reachable, others denied), that the egress can inject a provider credential
  over a placeholder for an unmediated harness (request header, retries, TLS trust in the actor),
  and that no snapshot of the actor contains the value.
- The harness does not authenticate the host, and a harness registered by address is whatever
  answers there. A forged harness or a forged host can inject content that the chain then records
  faithfully. A verified chain proves the log was not altered after writing, not that its content
  was honest.
- `Describe` admission is not bound to the `Connect` stream. `RT-3` repeats it on the turn's own
  connection, which narrows the window but does not close it: a reconnect or a proxy between the
  two calls can route `Connect` to a different harness than the one that answered `Describe`.
- The chain does not detect tail truncation or whole-log replacement (§7.3). It is unkeyed, so a
  journal writer can also rewrite an event and recompute every later hash; `CHAIN-12` refuses only
  journals whose stored hashes no longer match their content.
- `ExecRequest.config` and every journaled payload are durable and readable through `Replay`.
  Credentials MUST NOT be placed in them.
- At-most-once tool execution depends on executor deduplication (`TOOL-11`). An executor that
  declares durable dedup but does not deduplicate can apply an effect twice after a crash. An
  approved `REQUIRES_APPROVAL` call runs on recovery without the declaration (`APR-14`): the
  journal cannot tell its first attempt from a re-drive after a crash or host cancellation during
  execution, so an executor that does not deduplicate can apply that effect twice.
- The harness registry chooses what the host dials and whose model credential pays for the calls
  made through the model call operation. It MUST NOT be served on the Sessions listener.

## 18. Versioning and compatibility

- This document's version tracks the Go module. The module is pre-1.0; v0.2.0 is the first release
  under `github.com/agent-primitives/sessions`, and v0.1.x stays at
  `github.com/aramase/agentsessions`. Until 1.0, a minor release MAY break the wire contract, the
  Go SPI, or this specification. Breaking changes are recorded in [CHANGELOG.md](CHANGELOG.md).
- `agentsessions.v1` is a proto package name, not a stability promise.
- CI runs `buf lint` on every change to the protos and `buf breaking` (`FILE` rules) against the
  most recent `v*` release tag. The gate armed at the first tag (v0.1.0) and is active now.
- Generated Go stubs and `docs/api-reference.md` MUST match the protos; CI fails on drift.
- Optional embedded RPC authorization identifies the full originating RPC path in Go
  `api.AuthorizationRequest.Method`; built-in owner policies still decide by action. This Go SPI
  contract changes no protobuf fields, canonical events, journal schema or default daemon enforcement.
- A server built before `ResumeRequest.expected_last_seq` (`OPS-29`) ignores the field, and the
  API has no capability query. A client cannot learn from the API that the check ran; it needs to
  know which server version is deployed.
- A harness built before `Capabilities.turn_mcp` (`WIRE-16`), `integrations/claudecode` among
  them, ignores a `Start.config` `mcp` member and runs the turn with no MCP servers and no error.
  A producer sends `mcp` only to a harness whose `Describe` reports `turn_mcp`; since `Describe` is
  not bound to `Connect` (§17), upgrade every node that serves a harness name before sending `mcp`
  to it. The API has no per-session capability query. `GetHarness` with `observe` reports what the
  backend's `Describe` returns (`RT-4f`), which for a backend that returns a declaration fixed when
  it was built is the configured descriptor, not what the harness serving a given session reports.
  A backend that restores a session's compute from a snapshot (§13.1) can bring back a harness
  built before `turn_mcp` that the snapshot captured, even after every node was upgraded. So a
  producer leaves `mcp` unset unless its operator guarantees that every instance serving the
  harness name, restored ones included, runs a harness that applies it.
- The memory-checkpoint admission and quarantine rules in `OPS-3`, `OPS-17`, and `RT-4i` have no
  journal feature bit that can stop an already-running older host. Before upgrading either
  component, drain memory checkpoint traffic, then stop every older Sessions host sharing its
  journal and compute. Upgrade separately deployed Runtimes before starting enforcing hosts; where
  the Runtime is linked into the host, replace the stopped binary atomically. A mixed host rollout
  can let an older host publish an unsafe checkpoint at an incomplete execution. For rollback, drain
  memory checkpoint traffic and stop the enforcing hosts before starting older ones; do not restore
  a non-enforcing Runtime while an unrecorded capture may remain.
- Journal compatibility:
  - `CHAIN-2` and the canonical options in `CHAIN-1` are compatibility surface. Changing them
    invalidates every existing chain and requires a migration and new golden vectors.
  - A new field in a hashed event changes `content_hash` only when populated. Older binaries that
    drop the field on read fail verification for records that carry it, so every host sharing a
    journal needs the new binary before any of them writes the field.
  - v0.1.x journals (no `execution_id`, no `EXECUTION_START`) remain readable under §8.7 and verify
    unchanged. Recovery differs from v0.1.x: an `ERROR` after the last `INPUT` completes the legacy
    execution (`EXE-29`), so `Resume` no longer re-runs that turn. A legacy harness invocation
    (reconstruction, or recovery of an unfinished legacy execution) needs a session uid; `Resume`
    of a complete legacy execution is a no-op without one.
  - The reference SQLite store versions its schema with `PRAGMA user_version` (see
    `sqlitelog.SchemaVersion`),
    migrates forward in one transaction without rewriting events or hashes, and refuses a newer or
    negative version. Open also creates a telemetry-only `session_traces` table, holding each
    session's latest trace context, without changing the version: it is outside the hash chain,
    never read by replay, and ignored by builds that do not know it. A read-only Open of a journal
    without the table skips it and reads no links. Version 4 adds the deletion state; migrated sessions are
    `DELETION_ACTIVE`. Version 5 adds exact caller ownership and an off-mode authorization marker.
    Legacy and RPC-created sessions remain unbound; these host-side contracts add no RPC enforcement.
    This host refuses required, unknown or missing authorization markers, even at version 5.
    Stop every older writer sharing a journal and back it up before its first version 5 open;
    an already-open older writer does not check the marker. The marker is checked only at Open,
    including by this build: changing the mode requires stopping every writer (including embedded
    CLI processes), then restarting all hosts with binaries that support the new mode.
    Version 6 adds explicit model-policy eligibility. Version 7 adds the allocation ledger and
    inventory completeness/evidence columns, without fork-publication or reaper state. Journal bytes
    are unchanged. Stop all older writers before that migration; no downgrade to v0.3.0 or older is
    supported. All inventories remain incomplete until explicit operator reconciliation (§13.4).
  - Version 8, new in `0.4.0-draft`, changes no table and rewrites no event. Its stamp marks a
    journal whose `APPROVAL_RESULT` records may carry `verified_approver` (`APR-8`), so a version 7
    build refuses the whole journal at Open. Decisions written earlier carry no approver and read as
    before. An older writer that already had the journal open is not stopped by the stamp: it drops
    the field on read, so its `Exec`, `Resume`, `VerifyJournal` and `controller.Replay` fail chain
    verification (`DATA_LOSS`) on a session holding one, while its `Approve` RPC, and the `Replay`
    RPC of v0.3.0, read without verifying and omit the approver. Stop every older writer, including
    embedded `agentctl`, and back up the database and WAL before the first version 8 open: Open
    stamps the journal even when the process only reads metadata, and there is no downgrade to
    version 7.
  - Version 10 adds the `allocation_resources` and `allocation_borrowers` tables (§13.4). It adds
    no proto fields and changes no event bytes, and existing allocation rows are kept as they are.
    The migration is one-way. Stop every older host and embedded client sharing the journal, then
    back up the database and WAL before the first version 10 open. An older binary refuses a
    version 10 journal at Open, but one that already has it open is not stopped by the stamp. There
    is no downgrade; restore the backup to roll back.
  - Version 12 adds hidden fork batches and their recovery owner slots without rewriting existing
    rows' journals. Stop all older writers and back up the database and WAL before migration.
    Binaries whose schema version is below 12 refuse v12 on open; the stamp cannot fence
    already-open writers. Fork-owner slots debut with this unreleased v12. If a pre-fix v12 Windows
    build was deployed from source, drain its forks, disable its restart, and confirm every such
    writer has exited before starting a fixed writer, even when the journal is already stamped v12.
    Do not restart or roll back to that build while a fixed writer can access the journal: both
    accept v12, so the schema stamp cannot fence their different lock namespaces. There is no
    downgrade migration. Each reserving Store holds a SQLite
    `BEGIN IMMEDIATE` write transaction
    on a separate `JOURNAL.fork-lock.N` slot file until Close or process exit. When that name leaves
    no room for SQLite's rollback journal, an ASCII journal name uses a bounded
    `.fork-lock.<sha256>` name derived from the journal's directory entry and owner number. A
    non-ASCII journal name is refused at that boundary because a filesystem-normalized alias may
    still reach the legacy slot. An already initialized legacy slot remains in use so old and new
    writers cannot acquire different namespaces for one owner. Both patterns are reserved.
    `Store.Close` refuses to close while any reservation is live; drain forks and retry. The daemon
    and embedded `agentctl` call `sqlitelog.Store.RecoverForks` before serving. Recovery only
    touches slots it can write-lock; it skips slots still held by an open Store, even for ended
    forks whose tombstone write failed. A read-only slot connection is an error during recovery or
    reservation, not evidence that the slot is abandoned. Every Windows writer needs read access to
    the journal directory; aliases whose resolved spelling differs at all are refused for fork
    ownership. This includes case-only paths and can include lowercase drive-letter spellings and
    8.3 short names.
    Multiple daemons can share the journal under SQLite's filesystem locking requirements. Treat
    slot files like SQLite's `-wal` and `-shm` files: never remove, rename, or replace them while any
    host has the journal open. Do not open a WAL journal through hard-link aliases; SQLite may use
    different WAL files for the same database and corrupt it. Merely opening a Store does not
    recover or expose batches; a new reserver recovers the slot it claims before using it.
  - Version 11 changes no table and rewrites no event. Its stamp marks a journal whose new
    `MODEL_CALL` records may carry `result_correlation = BY_ID` and whose provider-result `OUTPUT`
    records may carry `model_call_id`. Existing calls and outputs retain positional behavior and
    unchanged hashes. Stop every older host and embedded client sharing the journal before the first
    version 11 open, and back up the database and WAL. An older binary refuses v11 on open; one that
    already has the journal open drops the new hash-bound fields and fails verification on a session
    that carries them. The stamp does not protect remote API readers: upgrade remote verification
    and export clients before they audit or export new-format records. An older `agentctl --server`
    drops the fields with its old protos, so `verify` falsely reports a `content_hash` mismatch and
    `replay --json` silently omits them. Offline audits must use this release's
    `hack/verify_chain.py`; rebuild any cached `--descriptor` from this release's protos before
    auditing v11 records, or intact records can be reported as `TAMPERED`. There is no downgrade;
    restore the backup to roll back.
  - Version 9 extends `approval_executions` with an execution outcome and rebuilds the shared
    execution/approval projection from the journal. Events, canonical bytes, hashes and fences
    do not change. An undecodable session reports RUNNING without an approval reference; SQL
    faults roll back the migration. A read-only open requiring migration fails, leaving the
    database at its original version; migrate with a writable open before using read-only clients.
    This reporting contract and schema change target v0.4.0. Stop all older hosts and embedded
    clients sharing a journal, and back up the database and any WAL before upgrading. Older
    binaries refuse v9 on open, but an already-open older writer can bypass the projection.
    There is no downgrade migration; rollback requires restoring the backup.
  - An older binary refuses a version 4 journal when it opens it, but one that already had the
    journal open does not enforce deletion (`OPS-36`): it can still append, mint fences, and
    update metadata after a `LIFECYCLE_DELETE`. Every older host and embedded `agentctl` sharing
    a journal has to be stopped before the first version 4 open.
  - A verifier whose schema lacks `LIFECYCLE_DELETE` cannot reproduce that record's hash:
    `CHAIN-1` hashes enum names, and proto3-JSON writes an unknown enum value as a number.
  - `ToolResult.Code.POLICY_DENIED` (`TOOL-16`, version `0.4.0-draft`) is a new value in a hashed
    `TOOL_RESULT`. It needs no SQLite schema version of its own: the new value is its only on-disk
    difference, and the version 8 stamp that ships with it in `0.4.0-draft` is for
    `verified_approver`. Only a host with a policy hook that refuses a call definitively writes it;
    journals without one are unchanged. A build older than version 8 refuses the journal at Open. A
    writer built before `POLICY_DENIED` (v0.3.0 and older) that already had the journal open still
    serves every session that holds no `POLICY_DENIED` receipt. For a session that holds one, that
    writer canonicalizes the stored value as a number, so hash verification fails at that record
    (`CHAIN-12`, `DATA_LOSS`): `Exec`, `Resume`, `VerifyJournal` and reconstruction replay
    (`controller.Replay`) refuse the session instead of serving the receipt. The `Replay` RPC (§6.6)
    does not verify, so it does not refuse: it streams the stored record, with the code as the
    unknown enum number 3. An unreleased version 7 build that already includes `TOOL-16` verifies
    and serves these receipts; it fails only on an approver-bearing record, as the version 8 note
    above describes. A verifier schema built before the value fails the same record. An older
    harness rejects the receipt on the wire (`WIRE-15`). Upgrade every host sharing a journal, every
    harness, and every audit schema before installing a hook that can refuse definitively; after one
    is recorded, rolling a host back leaves that session unusable to it, except as raw records from
    `Replay`.
  - `ToolResult.Code.NOT_EXECUTED` and `OUTCOME_UNKNOWN` (`APR-18`, version `0.4.0-draft`) are new
    values in a hashed `TOOL_RESULT`, written only by `CloseApproval`. They need no SQLite schema
    version: journals without a close are unchanged, and a build older than version 9 refuses the
    journal at Open. An unreleased version 9 build without the codes still serves every session
    that holds no close receipt. For a session that holds one, it canonicalizes the stored value as
    a number, so hash verification fails at that record (`CHAIN-12`): `VerifyJournal` and the
    controller's `Exec`, `Resume` and `controller.Replay` refuse the session (`DATA_LOSS`). Its
    `Exec` and `Resume` RPCs inspect the approval before verifying the chain, so they fail
    `INTERNAL` with a replay divergence instead. The `Replay` RPC (§6.6) does not verify: it streams
    the stored record with the code as the unknown number 4 or 5. An older harness rejects the
    receipt on the wire (`WIRE-15`) and receives the number in `Start.history`. Upgrade every host
    sharing a journal and every harness before calling `CloseApproval`; after a close, rolling a
    host back leaves that session unusable to it except as raw records from `Replay`.

## 19. Open questions

Each item is also marked inline where it applies.

- TODO(spike): Should a store reject a `fence` greater than the last minted value (§6.4)?
- TODO(spike): External head anchor for tail truncation (§7.3).
- TODO(spike): Python verifier parity for inexact or exponent-form float `Struct` numbers,
  negative zero, and fractional timestamps (§7.4).
- TODO(spike): Language-neutral `input_hash` (§8.3).
- TODO(spike): Authoritative invariant numbering, `I4` and `I5` (§8.6).
- TODO(spike): Recovery of an execution an unmediated harness's memory has no record of (§8.8).
- TODO(spike): Time for a substrate `Exec` to fail after mid-turn actor loss (§8.8).
- TODO(spike): Compare re-reported `IN_HARNESS_REPORTED` results on reconstruction (§9.3).
- TODO(spike): Whether a close ends the closed execution with `EVENT_END` or `EVENT_ERROR` (§10.5).
- TODO(spike): Approval repair during a checkpoint (§11.1).
- TODO(spike): Repeated `Suspend` and `Resume` without `Suspend` (§11.5).
- TODO(spike): Fork journal atomicity and `at_seq > head` (§11.7).
- TODO(spike): Unknown `Resumability` numbers read as `STATELESS_REPLAY` (§12.1).
- TODO(spike): Session check and stickiness for model reply correlation failures (§12.2).
- TODO(spike): Black-box conformance packaging (§16.2).
- TODO(spike): End-to-end egress credential injection and policy enforcement for an unmediated
  harness (§17).

## 20. References

### 20.1 Normative

- [BCP 14: RFC 2119](https://www.rfc-editor.org/rfc/rfc2119) and
  [RFC 8174](https://www.rfc-editor.org/rfc/rfc8174)
- [RFC 8785: JSON Canonicalization Scheme (JCS)](https://www.rfc-editor.org/rfc/rfc8785)
- [Protocol Buffers proto3 JSON mapping](https://protobuf.dev/programming-guides/json/)
- [FIPS 180-4: Secure Hash Standard (SHA-256)](https://csrc.nist.gov/pubs/fips/180-4/upd1/final)
- [RFC 1123: Requirements for Internet Hosts](https://www.rfc-editor.org/rfc/rfc1123) (label syntax)
- The protobuf definitions in [`api/`](api/)

### 20.2 Informative

- [docs/api-reference.md](docs/api-reference.md)
- [docs/concepts.md](docs/concepts.md), [docs/architecture.md](docs/architecture.md),
  [docs/harness-authoring.md](docs/harness-authoring.md),
  [docs/interaction-model.md](docs/interaction-model.md), [docs/security.md](docs/security.md)
- [AgentSuite Artifact Specification](https://github.com/agent-primitives/suite/blob/main/spec.md)
- [gRPC status codes](https://grpc.github.io/grpc/core/md_doc_statuscodes.html)

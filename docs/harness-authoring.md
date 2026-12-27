# Writing a harness

A **harness** is your agent behind the `agentsessions` Bring-Your-Own-Harness SPI. It is the one piece
you write. A Microsoft Agent Framework agent, a GitHub Copilot agent, a LangChain agent, or a custom
loop all plug in the same way: implement two methods, emit typed events through a sink, and declare what
you need from the runtime. In return you get durability, byte-identical replay, fork, suspend and resume,
and a tamper-evident provenance chain, none of which your harness has to implement.

This guide is the `api.Harness` (`api/harness.go`) contract, the rules that keep replay exact, and
three reference harnesses. Read [`concepts.md`](concepts.md) first for the nouns.

Most of it assumes a **mediated** harness, one whose model calls go through the host. A harness that
calls its model from its own compute, such as an agent CLI, is **unmediated**: it can still run here
but gives up replay. See [Unmediated harnesses](#unmediated-harnesses).

## The contract

<!-- doccheck: skip excerpt of api.Harness; the real definition is in api/harness.go -->
```go
type Harness interface {
    // Describe returns the static contract, used to match the harness to a Runtime.
    Describe(ctx context.Context) (Descriptor, error)

    // Run drives exactly one execution (turn). It reads the Start, emits events via
    // sink, and returns nil on COMPLETED or an error on FAILED.
    Run(ctx context.Context, s *Start, sink EventSink) error
}
```

Two methods. `Describe` is side-effect-free static metadata. `Run` drives one turn. The host calls
`Run` once per turn, gives you the inputs and (on the stateless path) the history, and records
everything you emit. A wrapper must pass the supplied `Run` context, or one derived from it, to the
underlying harness; reconstruction safety metadata and cancellation both travel with that context.

## Describe: declare your contract

<!-- doccheck: skip excerpt of api.Descriptor; the real definition is in api/harness.go -->
```go
type Descriptor struct {
	ID           string
	Version      string     // optional, opaque replay-compatibility version
	Models       []string   // supported/required model ids (model-agnostic)
	Tools        []ToolSpec
	Capabilities Capabilities
	HarnessClass HarnessClass // MEDIATED or UNMEDIATED
}
```

`Version` is an optional, stable token owned by the harness author. Change it when deterministic
execution or config interpretation changes, not for an unrelated host release. Hosts record the
advertised value, including empty, in `EXECUTION_START`. Known recorded versions must match exactly
on controller replay/interrupted recovery; served empty is a mismatch for a known version.
Unversioned harnesses remain supported, and older markers without a version have no version guard.
The reference echo, chat and counter harnesses advertise `"1"`. This is not a configuration digest
or authentication: it is what the harness advertises. Ordinary remote placement still does not bind
`Describe` to `Connect`, so the existing operator-controlled endpoint/replica limitation applies to
identity, version and capabilities. Reconstruction performs an additional class handshake on each
exact `Connect` stream before it sends `Start`.

The recorded executing name is the host's resolved registry name, not necessarily `Descriptor.ID`.
A per-turn override is resumed through that same registry entry (backend/model/executor); removing
it or serving a different known version yields `FAILED_PRECONDITION`. Missing legacy names fall
back to session metadata. Completed Resume and ordinary lifecycle routing are unchanged; Suspend
of an owned unreceipted approval uses its recorded route too. An inherited approval instead
suspends through the child's stored-default harness; unresolved inherited tool intents still
cannot be resumed. Raw `Sessions.Replay` remains readable even when the recorded implementation
is not served.

`Capabilities` is the important part, because the host uses it to place your harness on a compatible
runtime (see [Capability matching](#capability-matching)):

<!-- doccheck: skip excerpt of api.Capabilities; the real definition is in api/harness.go -->
```go
type Capabilities struct {
    Resumability    Resumability // STATELESS_REPLAY (default) or REQUIRES_MEMORY_SNAPSHOT
    ForkSafe        bool         // no un-replayable side effects mid-turn
    RequiresGPU     bool
    Streaming       bool
    ReasoningReplay bool         // persists opaque provider reasoning verbatim
    TurnMCP         bool         // applies a Start.Config "mcp" member or fails the Start
}
```

## Host-owned model policy

Go embedders opt a route into model defaults and validation explicitly. No default is inferred
from `Descriptor.Models`; every declared model must be allowed. An empty declaration is valid and
never widens the host allowlist. Aliases of the same Placer share its policy.

<!-- doccheck: file -->
```go
package example

import (
    "github.com/agent-primitives/sessions/api"
    "github.com/agent-primitives/sessions/controller"
    "github.com/agent-primitives/sessions/placement"
)

func registry(backend placement.Backend, model controller.ModelFunc) (*placement.Registry, error) {
    placer := placement.New(backend, model, placement.WithModelPolicy(api.ModelPolicy{
        Default: "primary",
        Allowed: []string{"primary", "alternate"},
    }))
    return placement.NewRegistry("agent", map[string]*placement.Placer{"agent": placer})
}
```

Policy-enabled registration bounds `Describe` to 10 seconds and fails closed before registry/store
mutation. A remote static route can refuse startup if unreachable; a failed stored route stays
unavailable until restart. Build a fresh Placer to retry a failed admission. The factory itself
still must not dial or provision; `HarnessRegistry` checks the policy after construction and before
persisting a new registration. No-policy registration remains probe-free. A registration cancelled
while waiting for another registration's admission returns without building or persisting its route.

The Sessions service marks all new sessions as eligible, including creation on an unconfigured
route. It validates `Session.model` when creation has policy, keeps empty metadata empty, and
resolves each new execution's effective default against current selected-route policy. A restricted
override or later policy activation cannot inherit an unconfigured-route bypass. Genuine pre-policy
sessions keep legacy behavior; the separate creation-time opt-in flag is not the eligibility test.
Direct Placer callers use `placement.WithSessionModel(model)` on `Exec` to opt in; omitting it keeps
legacy behavior.
Standalone controllers can use `controller.WithModelPolicy` and `controller.WithModelDefault`.
The reference daemon does not yet expose binding policy configuration.

Use a nonempty `Start.Model` as your default; empty retains your existing choice. An empty
`ModelRequest.Model` also resolves to the recorded default for policy-aware turns. Explicit per-call
models may differ within the host's allowed set. An invalid live request is execution-fatal even
if caught: no provider call or new `MODEL_CALL`, later effects refused, best-effort `ERROR`,
no `END`. An existing trailing model intent remains recorded when its re-drive is refused.
Replay and recorded recovery effects use their original default/hash independently of today's
policy; only new live effects and unanswered model-intent re-drives check the current allowlist.
The stock Chat Completions and Responses adapters send the exact validated model ID for these
invocations, including `echo`; their configured fallback is not a deployment mapping. Hosts must
serve the selected ID. A provider refusal leaves an unanswered model intent for recovery, not a
silently substituted call. Direct adapter calls and pre-policy invocations keep their existing
empty/`echo` fallback. Old sessions/journals stay unchanged; see
[model defaults](concepts.md#model-defaults).

## Run: drive one turn

The host hands you a `Start` and an `EventSink`.

An out-of-process adapter can implement the optional Go interface `api.HarnessRunPreparer` to open
the actual transport for one `Run` before the host records a new execution. Preparation must not
invoke the harness or send `Start`; its only positive guarantee is that a preparation error happened
before delegation. The host closes an unused preparation and calls a successful prepared run at most
once, after `EXECUTION_START` and every `INPUT` are durable. `harnesswire.ClientHarness` implements
this for `Harness.Connect`. A wrapper around it must forward the optional interface to keep that
pre-journal boundary, and must pass the supplied context to `PrepareRun`: during reconstruction the
context makes `ClientHarness.PrepareRun` perform the stream-bound class probe before returning the
prepared run. A failed `Send(Start)` or later receive is not proof of non-delivery and stays a
durable failed execution (`EXE-45`). In particular, successfully opening a client stream does not
prove that a router or harness will accept `Start`; a refusal surfaced by Send or Recv remains
uncertain and is not filtered from later history.

<!-- doccheck: skip excerpt of api.Start; the real definition is in api/harness.go -->
```go
type Start struct {
    Model         string    // host-resolved default; empty retains the harness's existing choice
    Config        []byte    // opaque per-execution config
    History       []Event   // every prior event, also after a memory restore
    Inputs        []Message // invocation inputs, restored from the journal on controller recovery
    Identity      IdentityContext
    ResumeFromSeq int64
}
```

Two fields carry rules worth internalizing now:

- `History` is your replay context on the `STATELESS_REPLAY` path. The host sends the full prior log
  on every turn, **including after a memory restore**. A memory-snapshot harness already holds its
  state in RAM, so it must never rebuild in-RAM state from `History` (invariant I4,
  [below](#rule-3-choose-resumability-honestly)).
- `Inputs` contains the invocation's messages. Controller replay and interrupted recovery restore
  the original `Start.Inputs` from the journal. For a marked invocation, an empty slice is valid only
  when its recorded input count is explicitly zero.

`Config` is opaque per-execution data, not session metadata: the host always journals it before
calling the harness and restores them verbatim for controller replay, interrupted-turn resume, and
inherited fork executions. `ResumeFromSeq` is journaled at the same boundary; it is a harness cursor,
not the append CAS cursor. Reconstructed values come from the journal, not a replacement caller's
config. The current execution's host-owned `EXECUTION_START` is excluded from `History`; prior
executions' start markers remain in the exact history prefix. Harnesses should not treat those
markers as conversation messages or emit start markers themselves.

Each new start marker also records the expected input count, including an explicit zero for an
inputless invocation. The controller checks completeness before replaying a completed invocation or
resuming an interrupted one. A crash or fork cut before all inputs commit returns
`ErrInvalidExecutionLog` without calling `Run`, the model, or tools, and without appending execution
records; it does not silently turn missing inputs into an inputless turn. Once all inputs commit,
resume is valid even if the crash preceded `Run`. Completed replay skips incomplete trailing turns.
Experimental markers lacking the count fail closed when reconstructed; markerless logs retain their
legacy behavior. Placement/runtime restoration can still precede controller validation.

Executions without a start marker use empty config and a zero cursor. This includes legacy logs:
older discarded non-empty config/cursors are irrecoverable, so those executions may fail deterministic
reconstruction if their original behavior depended on the missing values. Released v0.1.2
journals also omit execution IDs. Their controller Replay retains the old single invocation with
all legacy inputs and the entire legacy journal as `History`; it does not infer per-turn boundaries,
so multi-turn legacy replay retains its historical limitations. Legacy Resume selects only the
last `INPUT` and continues the invocation without adding an execution ID to journal records.
`Start.ExecutionID` instead carries a stable `legacy-<sha256>` compatibility token, derived from
session UID, original record position and canonical content; the wire uses it for correlation.
Retries of the same legacy turn reuse it, but different sessions do not. It is never journaled as
an event ID. Direct legacy replay/recovery callers must supply a nonempty `WithSessionUID`;
otherwise the selected invocation returns `ErrMissingSessionUID` before running the harness.
A legacy END or ERROR finishes the turn, making Resume a no-op. A new Exec may also supersede an
unfinished legacy tail without rewriting it: EXECUTION_START establishes the modern boundary.
Mixed Replay skips that abandoned tail while retaining whole-log replay of the complete legacy
prefix; modern History still contains the full original legacy events. Modern turns still require
execution IDs, and ID-bearing events without a start marker need a finished legacy boundary. See
[durable execution invocation](concepts.md#durable-execution-invocation) for detection rules and
the journal layout.
Do not put credentials in config: it is durable journal content, not a secret channel.

## The event sink

Everything your harness does that the world should see, it does through the sink (`api.EventSink`). The
SDK hides the gRPC stream, sequence numbers, and the emit-then-wait-for-host round trip.

<!-- doccheck: skip excerpt of api.EventSink; the real definition is in api/harness.go -->
```go
type EventSink interface {
    Model(ctx context.Context, req ModelRequest) (ModelResponse, error) // mediated model call
    Output(ctx context.Context, delta string) error                     // stream assistant output
    ToolCall(ctx context.Context, tc ToolCall) (ToolResult, error)      // host-executed tool, blocks
    Report(ctx context.Context, tr ToolResult) error                    // record a tool YOU executed
    Usage(ctx context.Context, u Usage) error                           // token/cost accounting
}
```

Every sink method takes a `context.Context`. Pass the one `Run` gave you, or a context derived from
it: that is what carries the turn's cancellation and deadline through to the provider call, so a
cancelled turn stops an in-flight completion instead of orphaning it.

```mermaid
sequenceDiagram
  accTitle: Model calls on a live turn and on replay
  accDescr {
    On a live turn the harness calls sink.Model, and the host invokes the provider, records
    MODEL_CALL and OUTPUT, and returns the completion. On replay the same call is answered from
    the record and the model provider is not called.
  }
  participant H as Your harness (Run)
  participant Host as Host / controller
  participant M as Model provider

  Note over H,Host: live turn
  H->>Host: sink.Model(request)
  Host->>M: invoke provider
  M-->>Host: completion
  Host->>Host: record MODEL_CALL + OUTPUT
  Host-->>H: completion

  Note over H,Host: replay of the same turn
  H->>Host: sink.Model(request)
  Host-->>H: recorded completion (model NOT called)
```

`sink.Model` is the load-bearing call. Live, the host invokes the provider and records the result.
On replay, the host serves the recorded result and does not call the provider. Because the completion
always flows back through this one mediated call, **your harness never imports a provider SDK on the
replay path**, and replay is exact for free.

## The rules that keep replay exact

Six rules. Follow them and every determinism guarantee holds across process death, resume, and fork.
An unmediated harness breaks Rule 1 by design, and its executions cannot be reconstructed by
replay. Rules 2, 5 and 6 still apply to every call it makes through `sink.Model`, and Rules 3 and 4
apply to it as written; [Unmediated harnesses](#unmediated-harnesses) says what changes.

### Rule 1: all model calls go through `sink.Model`

Never call an LLM provider SDK directly. Route every completion through `sink.Model`. If you call a
provider directly, that call is invisible to the log, so replay cannot reproduce it and will either
diverge or re-spend the call. This single rule is why replay never invokes the model (I1). A harness
that calls its provider anyway is unmediated, whether or not it means to be, and loses that
guarantee.

The host records `MODEL_CALL` (with the request's input hash, call ID and ID-correlation mode)
before it invokes the provider, and records the completion as `OUTPUT` naming that call. Output your
harness emits directly carries no model-call ID, so a handled provider error followed by fallback
output is not replayed as provider success. A process death or provider error between intent and
completion leaves a turn whose last effect is a `MODEL_CALL` with no correlated completion. On
`Resume`, when your harness re-issues that request, the host serves everything recorded before it,
checks the re-issued request's input hash against the recorded one, then invokes the provider live
and records the completion after that same `MODEL_CALL`. It never records a second `MODEL_CALL` or
a second `OUTPUT` for it. This applies to journals with execution IDs; a v0.1.2 journal without them
is not re-driven, and `Resume` fails with "recorded completion missing" without calling the
provider. A different input hash fails as divergence (I0) without calling the provider. The cost:
whether the original provider call ran is unknown, so a cut during a model call costs at most one
extra provider call. That bound holds within one host, where the placement layer's per-session guard
serializes `Exec`, `Suspend` and `Resume`; it does not hold across hosts that share a journal, where
overlapping `Resume`s are not serialized by that guard. A fork whose fork point is a `MODEL_CALL`
copies the call without any completion the parent recorded later, so `Resume` on the child re-calls
the provider once: each such fork costs one provider call.

If the recovering call fails and your harness returns the error, that `MODEL_CALL` is still the
turn's last effect and the next `Resume` re-drives it again. Do not retry a failed `sink.Model` call
inside the run. Over the harness wire a `sink.Model` error ends the bridge, so a remote harness
never sees it and cannot retry. After upgrading a markerless pre-v11 call, direct fallback output is
refused when legacy recovery rejects the call or a modern recovery's re-drive fails, because the
output would be positionally ambiguous; issue a fresh model call or return the error. An in-process
harness that retries only some errors can leave `MODEL_CALL`, `ERROR`, `MODEL_CALL`, `OUTPUT`,
`END`, which `Replay` rejects when the harness does not reproduce the same retry. A harness that
retries every error replays that journal, but returning the error and letting `Resume` re-drive the
call is the supported path.

In journals with execution IDs, `ERROR` events written by failed turns and failed `Resume` attempts
stay in the journal as an audit trail; they are not effects, so they are skipped on replay and do not
block a later `Resume`. Replay itself never calls the provider: it skips turns without `END`, and a
recovered turn replays from its recorded `OUTPUT`.

### Rule 2: do not double-record the model completion as output

The completion returned by `sink.Model` is recorded as the turn's output by the host. Do not also send
the same content through `sink.Output`, or it lands in the log twice. Use `sink.Output` for content the
model did not produce through the mediated call (for example progress text you generate yourself).

### Rule 3: choose resumability honestly

- If your harness is mediated and keeps **no durable in-process state** beyond the log, declare
  `STATELESS_REPLAY`. On resume and fork the host replays `Start.History` into you. You reconstruct
  from `History`. This runs on any runtime, including a plain pod.
- If your harness keeps **in-process state the log cannot rebuild** (a REPL, a browser, a warm
  process), or is [unmediated](#unmediated-harnesses), declare `REQUIRES_MEMORY_SNAPSHOT`. The host
  schedules you only on memory-capable compute and restores your RAM on resume and on fork — a
  forked child is a clone of the parent's snapshot, not a replay. In this mode `Start.History` still
  carries the full prior log after a restore, and you must **never** reconstruct state from it (I4).
  Doing so would reset or double-apply the very state the snapshot preserved.

Do not declare `REQUIRES_MEMORY_SNAPSHOT` to be safe. It restricts where you can run. Declare it only if
your state genuinely cannot be replayed.

### Rule 4: pick a tool mediation tier, and set idempotency keys

Each tool declares how it executes (`api.Mediation`):

| Tier | Who runs the tool | Use for |
|---|---|---|
| `IN_HARNESS_REPORTED` (default) | Your harness, in-sandbox. You call `sink.Report(result)`. | Fast, read-mostly tools. Reported for audit. |
| `CONTROLLER_MEDIATED` | The host / gateway. You call `sink.ToolCall(...)` and block for the result. | Tools needing central authz, policy, or audit. |
| `REQUIRES_APPROVAL` | The host, after a human or policy approval gate. | Sensitive or destructive actions. |

For any side-effecting tool, the harness chooses `ToolCall.IdempotencyKey`, unique only within its
session. If a crash forces an at-most-once re-drive (I3), the tool side dedups on **session UID plus
idempotency key** to avoid repeating the effect during recovery of that same session. The host
re-drives only tools whose executor declares that dedup, and refuses the others. Different
sessions may reuse the same key; a forked child has a different dedup namespace. Resume refuses an
unfinished inherited execution if an inherited tool intent still lacks a matching result at the
journal head, rather than re-driving the parent's effect under the child UID.

#### Host composition for controller-mediated tools

A custom Sessions host supplies its executor on the Placer registered for that harness, with
`placement.WithDurableDedup` naming the tools it durably deduplicates. The same executor is used
for live `Exec` and interrupted-turn `Resume`; no Sessions RPC field is needed.
`controller.ToolFunc` has signature
`func(ctx context.Context, scope controller.ToolCallContext, call api.ToolCall) (api.ToolResult, error)`.
`scope.SessionUID` is the nonempty host-bound session identity, not a harness-supplied value.
The Placer binds the session UID for both paths. Given a backend serving your harness, a model,
and your host executor (these APIs are not in v0.1.x; the `github.com/agent-primitives/sessions`
import path applies from v0.2.0):

<!-- doccheck: file -->
```go
import (
    "github.com/agent-primitives/sessions/controller"
    "github.com/agent-primitives/sessions/placement"
    "github.com/agent-primitives/sessions/session"
    "github.com/agent-primitives/sessions/sqlitelog"
)

func newToolService(store *sqlitelog.Store, backend placement.Backend,
    model controller.ModelFunc, executeTool controller.ToolFunc) (*session.Service, error) {
    // executeTool keeps a durable receipt per (session UID, idempotency key) for "charge" only.
    dedups := func(tool string) bool { return tool == "charge" }
    placer := placement.New(backend, model, placement.WithToolExecutor(executeTool),
        placement.WithDurableDedup(dedups))
    registry, err := placement.NewRegistry("my-agent", map[string]*placement.Placer{
        "my-agent": placer,
    })
    if err != nil {
        return nil, err
    }
    return session.NewService(store, registry), nil
}
```

Without an executor, controller-mediated calls fail closed after recording intent and perform no
host effect. Every such call requires a nonempty idempotency key, rejected before intent if absent.
The controller records intent before invoking the executor and stamps the result ID with the call
ID. Completed intent/result pairs are served during recovery without invoking an executor. Intent
without a result that is the turn's last effect is re-driven using the **original recorded key**
only within the same session, and only for a tool the executor declares with
`placement.WithDurableDedup` (or `controller.WithDurableDedup`). For any other tool `Resume` returns
`controller.ErrUnansweredToolCall` ("tool call has no recorded result; repeating it could repeat
the action") before running the harness or appending any event, and `Sessions.Resume` reports
`FAILED_PRECONDITION`: declare the tool once its executor deduplicates, or Exec a new turn. The
declaration is per tool name and is consulted only for that re-drive: first attempts, served
results and approved `REQUIRES_APPROVAL` calls do not need it. An approved call runs on `Resume`
either way, so a crash during it repeats the call; only deduplication prevents a repeated effect.
Without an executor, `Resume` does not refuse; the re-issued call fails as it does live.
Fork still copies the requested prefix, but Resume returns `controller.ErrInheritedToolIntent`
before running the harness or appending any event if the unfinished execution has inherited tool
intents still unresolved at the journal head. This includes legacy turns without `EXECUTION_START`.
`Sessions.Resume` reports `FAILED_PRECONDITION`: fork at or after the matching `TOOL_RESULT`, or
Exec a new turn. A new modern start marker can supersede an unfinished legacy prefix without
re-driving its inherited intent. Completed inherited pairs are served from the journal without invoking the executor,
including legacy results recorded after the fork marker. An intent first written by the child after
the fork is not inherited and can be re-driven under the child's UID.

The executor owns tool/resource authorization scoped to the supplied `scope.SessionUID` and durable
deduplication keyed by `(scope.SessionUID, call.IdempotencyKey)`, never by the harness-chosen key alone.
If an effect succeeds but its journal result append fails, recovery must retrieve that session's
original receipt rather than repeat the effect. Keep that receipt/dedup state durable across host
restarts; an in-memory cache is insufficient. Direct controller users must configure
`controller.WithSessionUID(uid)` with a nonempty UID; `controller.New` returns
`controller.ErrMissingSessionUID` for an unscoped non-nil executor without advancing the log's fence.
Journaling alone does not provide exactly-once external delivery. `REQUIRES_APPROVAL` uses the same
executor after a durable decision, for `STATELESS_REPLAY` and `REQUIRES_MEMORY_SNAPSHOT` harnesses.
The stock daemon can optionally configure [Unix-socket tool executors](tool-executors.md) for CLI
`-harness` entries; without that configuration approval does not supply an executor or complete
general tool/provider integration.

For the same recorded call, re-emit the same `ToolCall.ID`, tool name, arguments, mediation and key.
Replay and recorded-prefix recovery compare that identity before serving a result or re-driving an
intent. Keep arguments JSON-shaped: booleans, strings, null, numbers, string-keyed objects and lists.
Use finite numbers; integers should stay within −9,007,199,254,740,991 to +9,007,199,254,740,991, and
fractional values must tolerate float64 rounding. These are author obligations for the existing
protobuf representation, not a guarantee of strict argument validation. Non-nil arguments that
cannot be represented by the journal conversion are rejected as replay divergence.

On a direct controller sink, a handled `ToolCall` error replays as an error. Unsupported mediation
is rejected before recording intent. If the next recorded `TOOL_CALL` has a different ID, replay and
recorded-prefix recovery reproduce that rejection without consuming the next call, so a handled
rejection can fall back to a distinct-ID `CONTROLLER_MEDIATED` call. Same-ID mismatches and
malformed recorded evidence remain fatal; identity checks on the actual fallback are unchanged. For
ordinary `CONTROLLER_MEDIATED` calls, an executor Go error still leaves no failure receipt, so an
immediately following reported result remains ambiguous under the existing correlation rules. Over
`Harness.Connect`, an ordinary sink tool-call error ends the turn; this direct-sink fallback does
not add a general handle-and-continue wire protocol. Approved gated calls instead record an
`EXECUTOR_ERROR` receipt, which the harness must render into `ToolResult.Content` before the next
model call. A host with a [pre-dispatch tool policy hook](security.md#pre-dispatch-tool-policy) can
answer an ordinary or approved call with a `POLICY_DENIED` receipt (`IsError=true`, executor not
called); render it the same way. A transient refusal from that hook arrives as a `ToolCall` error,
like an executor error.

#### Approval-gated calls

Set `MediationRequiresApproval` and a nonempty call ID/idempotency key before `sink.ToolCall`. Never run
the gated effect inside the harness. The host owns `TOOL_CALL`, `APPROVAL_REQUEST`, the later
`APPROVAL_RESULT`, and the receipt for `STATELESS_REPLAY` and `REQUIRES_MEMORY_SNAPSHOT` harnesses.
An in-process harness with an empty or unknown `Resumability` is refused before the effect
(`ErrApprovalUnavailable`). Over the wire an omitted or unknown tier is read as `STATELESS_REPLAY`,
the proto default, so such a wire harness gets the stateless gate; a Go harness served through
`harnesswire.NewServer` with an empty or unknown tier is advertised as `STATELESS_REPLAY` too. An
unresolved call returns a typed `*api.ApprovalParkedError`: stop Run and propagate it, with no END or
later model/tool/sink operation. The Go bridge validates the host's session/execution/call/request
control tuple, sends exactly one correlated `EVENT_PARKED` acknowledgement, and closes without END;
raw peers must implement that exchange. Raw peers that support reconstruction must also recognize
`ControllerFrame.reconstruction_probe` with empty `session` and `execution_id`, answer before Start
with one transport-only `EVENT_RECONSTRUCTION_INFO` carrying their class, then wait for Start. If
they cannot determine the class, they return a non-OK status without running the harness. The host
requires actual ACK/EOF and connection closure
before an external snapshot and durable `SUSPEND` make the live pause successful. Transport/snapshot/
append failures leave the request recoverable and retain the actual error, not a fake successful park.

On decided Resume, a stateless harness rebuilds the same call from the original inputs/config and
keeps its identity/key. A memory-snapshot harness restored at the gate continues from memory: its
first sink call must be that gated call, with the same identity, key, arguments and mediation. Do
not re-emit the turn's earlier output, reports or tool calls; any other first call fails with
`ErrReplayDiverged` and leaves the decision recoverable.
The bridge delivers the committed decision before the correlated receipt, even when that receipt is
already journaled. A denial supplies `APPROVAL_DENIED` with `IsError=true` and never invokes the
executor. An approved call can return success, a durable `EXECUTOR_ERROR` receipt, or a durable
`POLICY_DENIED` receipt when the host's pre-dispatch policy refused it, not an unrecorded executor
Go error. For an executor Go error the receipt's `Content` is the fixed text "Tool execution
failed." and the error text stays in `Error`. Render the receipt into `ToolResult.Content` before
the next model call; do not forge approval request/decision or host receipt fields with
`sink.Report`. A missing executor, or a transient refusal from the host's policy hook, is a
recoverable host precondition, not an executor-failure receipt. If the host cancels Resume while the
executor runs and the executor returns that cancellation, or Resume's deadline has passed and the
executor returns a deadline error, the call returns the host's context error with no receipt and the
sink stays closed: propagate it. The decision stays recoverable, and the next Resume runs the
executor again under the same key. Resume's state when the executor returns decides this, not which
context ended the call: an error returned while Resume's context is live and before its deadline,
including one from cancelling a context you derived for this `ToolCall` or from that context's
deadline, is a durable `EXECUTOR_ERROR` receipt, which no later Resume retries. A cancellation error
after Resume was cancelled, or a deadline error after Resume's deadline passed, leaves the call
pending with no receipt even if your per-call deadline expired first. Any other error is still an
`EXECUTOR_ERROR` receipt.

If the owner closed the gate with `CloseApproval`, recovery instead delivers a denial followed by a
`NOT_EXECUTED` receipt, or an approval followed by an `OUTCOME_UNKNOWN` receipt (whether the tool
ran is unknown), each with `IsError=true` and fixed text in `Content`. Render them like any other
receipt. Only the host writes these codes: never report them with `sink.Report`. A memory-snapshot
harness restored at a closed gate is not served there: unless the gate is the turn's first effect,
the re-issued call fails with `ErrApprovalUnavailable` (spec `APR-19`), and the session continues
with a new turn.

The gate serializes sink operations across decision/effect/receipt handling. Observer/model/executor
callbacks must not re-enter the same sink: re-entry can deadlock the serialized operation. Recorded
prefix identity, argument, mediation, key and receipt-correlation mismatches remain sticky divergence;
catching such an error cannot permit a later live effect or mark the reconstructed execution complete.
Ordinary tool/model argument normalization and default mediation remain unchanged; gating does not
add a general sink-concurrency or tool-validation contract.

Clients discover the pending tuple from Session metadata, commit a decision using RPC/SDK
Approve, then Resume explicitly. Both CLI `approve` and `deny` do those steps. Identity is
provenance only, not policy/authentication. Custom Go hosts can install
[optional RPC authorization](security.md#optional-go-rpc-authorization), including independent
approve permission; the default daemon remains unenforced. There is no approval timeout or expiry.
Snapshots and unresolved requests are retained indefinitely; Cancel remains unavailable.
DeleteSession commits permanent intent without resource cleanup and refuses further decisions,
including exact retries. See
[client examples](interaction-model.md#approval-decisions-and-recovery).

### Rule 5: pass reasoning parts back verbatim

If your provider returns opaque reasoning parts, return them inside `ModelResponse.Message` unchanged and
set `Capabilities.ReasoningReplay`. The host records them verbatim and replays them, so reasoning
continuity survives resume and fork (I2) without a memory snapshot. `agentsessions` never interprets the
opaque bytes; provider specifics stay inside them.

### Rule 6: carry the tool loop in the model request

Offer tools on `ModelRequest.Tools`, and constrain them with `ModelRequest.ToolChoice` if you need to.
A completion that asks for tools returns them as `ToolCall` parts in `ModelResponse.Message`. Feed each
result back to the model as a `ToolResult` part, in a message with role `tool`, whose `ID` is the call's
`ID`. Arguments are a structured object of JSON values, not a JSON string.

Running the call is still Rule 4: copy the part's `ToolCall` (`tc := *p.ToolCall`), set `Mediation` and
`IdempotencyKey` on the copy, and pass the copy to `sink.ToolCall`; or run it yourself and `sink.Report`
the result. Never change the `ToolCall` (or its `Args`) in the returned message in place: the message
can share memory with the completion the host already recorded, so an in-place change alters a recorded
event after it was hashed: the in-memory log then fails `Verify`, and the next `Exec`, `Replay` or
`Resume` on it fails with `controller.ErrJournalTampered`. A tool your harness runs itself runs again
when the turn is replayed; use `CONTROLLER_MEDIATED` for a tool that must not.

The input hash (I0) covers the tools, the tool choice, and every tool part, so on replay build the next
request from the recorded completion exactly as you did live. A changed definition, choice, or argument
fails the I0 check.

The bundled Chat Completions adapter (`model/openai`) maps tool definitions to function tools,
AUTO/NONE/REQUIRED choices (including a named REQUIRED choice), assistant text followed by tool calls,
and one `ToolResult` per `tool` message. Schemas are sent unchanged: nil omits `parameters`, while an
explicit empty schema sends `{}`. Function arguments are JSON objects normalized to the API's
JSON-native map/float64 domain; malformed, null, scalar or array arguments and integers outside
±2^53 are refused rather than silently rounded. Argument decoder errors report only a syntax or
type/range category, not raw argument values.
Calls normally require a `tool_calls` finish reason. A named REQUIRED choice also accepts `stop`
for exactly one complete function call matching that name; AUTO and unnamed REQUIRED do not.
Completed calls must still name an offered tool, NONE still forbids any tool call, and REQUIRED
still requires at least one. Truncated, filtered or missing-finish tool completions are still
refused.

Set `ToolResult.Content` explicitly to text parts: this is the model-facing result, concatenated into
the tool message's content. Receipt fields such as `Output`, URI/digest, error and approval status
are not extra model text. If any durable receipt data exists without Content, the adapter refuses
rather than inventing or silently emptying a result; render that data into Content in your harness.
File/data parts, non-text result Content, execution metadata on assistant calls, duplicate tool names,
invalid choices (including named choices for unoffered tools), nonempty completion refusals and
nonempty `ModelRequest.Params` are also refused. Top-level opaque reasoning remains journal-only and
is not resent, as before. No tool schema rewriting or implicit tool execution is added.

Streaming assembles argument fragments by tool-call index, preserves stable call IDs/names and
returns the same finalized parts and usage as nonstreaming. The public callback still carries only
text, never tool JSON. A finish-bearing frame's own delta is processed before the completion is
validated and frozen. Later semantic deltas or a contradictory finish reason refuse the completion;
trailing usage, role-only/empty deltas and repeated identical finish reasons remain allowed.
EOF without `[DONE]` remains supported, as do text-only responses without a finish reason.
The journal retains the original neutral request hash and finalized responses,
not HTTP payloads or deltas. Pure replay and recovery of completed recorded effects use those parts
and usage without provider calls; an unanswered model intent retains its existing recovery policy.
A custom harness and host executor still supply the application loop and durable deduplication.

The explicit Responses adapter (`model/openai.NewResponses`) also maps function tools and preserves
opaque reasoning across tool turns; see [its supported mapping and limits](responses-adapter.md).

## Reference harness 1: stateless replay (`harness/echoagent`)

The whole harness. It sends the last input to the model through the sink and lets the recorded
completion be the output. Nothing else.

<!-- doccheck: decls -->
```go
type Harness struct{}

func (Harness) Describe(ctx context.Context) (api.Descriptor, error) {
    return api.Descriptor{
        ID:      "echo",
        Version: "1",
        Models:  []string{"echo"},
        Capabilities: api.Capabilities{
            Resumability: api.ResumabilityStatelessReplay,
            ForkSafe:     true,
        },
    }, nil
}

func (Harness) Run(ctx context.Context, s *api.Start, sink api.EventSink) error {
    text := ""
    if n := len(s.Inputs); n > 0 {
        text = s.Inputs[n-1].Text()
    }
    model := s.Model
    if model == "" {
        model = "echo"
    }
    _, err := sink.Model(ctx, api.ModelRequest{
        Model:    model,
        Messages: []api.Message{*api.TextMessage("user", text)},
    })
    return err
}
```

Notes:

- It declares `STATELESS_REPLAY` and `ForkSafe`, so it runs on any runtime and forks by replay.
- The only nondeterministic operation is `sink.Model`. That is what makes replay trivially exact: the
  host records the completion live and serves it from the journal on replay.
- It does not call `sink.Output`. The mediated completion is already recorded as the output (Rule 2).

## Reference harness 2: conversational chat (`harness/chatagent`)

`chatagent.Harness{Model: "your-model-id"}` is a small, text-only `api.Harness` with descriptor ID
`chat`. It declares `STATELESS_REPLAY` and `ForkSafe`, retaining no durable in-memory state.
Each turn it optionally prepends a system message from `Start.Config`, retains the messages from
prior `EVENT_INPUT` and `EVENT_OUTPUT` events in `Start.History`, in journal order, then appends
every current `Start.Inputs` message exactly once.
Audit and lifecycle events (`MODEL_CALL`, `END`, `ERROR`, `LIFECYCLE`, and other non-conversation
events) do not enter model context.

Inputs from failed turns are intentionally retained. If a model call fails before producing an
output, the next turn includes that prior user message without an assistant reply; the harness
neither discards the input nor invents a response. Controller replay preserves this same context
when re-executing later completed turns.

The harness calls only `EventSink.Model` with nonempty `Start.Model` (otherwise its configured
model ID) and this conversation.
The host supplies the model implementation and records the completion; the harness does not
import a provider SDK or re-emit the completion through `sink.Output`. It has no tools, provider
adapter, model routing, or streaming logic.

**The full recorded conversation is sent on every turn.** This is a simple reference context
policy, not a scalable context-window strategy: there is no truncation or summarization, and long
conversations can exceed a model's context window.

### Per-execution system prompt

Chat reads an optional JSON object from `Start.Config` (the bytes in `ExecRequest.config`):

```json
{"system_prompt":"Answer concisely and explain unfamiliar terms."}
```

A non-empty `system_prompt` adds exactly one `system` text message **before** the prior conversation
and current inputs. Its string is used as decoded from JSON, including whitespace and newlines. No config,
zero-length config, `{}`, an omitted field, or `"system_prompt":""` leaves the model request
unchanged. Unknown fields are ignored for forward compatibility; the field name is case-sensitive.
Malformed JSON, trailing JSON or other tokens, non-object values (including top-level `null`), and
non-string `system_prompt` values (including `null`) fail the execution before a model call. Errors
use fixed diagnostics, never the supplied config or prompt.

A rejected config leaves the turn incomplete. Every Resume retries that turn with the same
journaled config and fails again; recovery requires a new Exec with valid config. The rejected
turn's input remains in conversation history for that new Exec and later turns, without an
assistant reply. A new Exec supersedes the incomplete turn for subsequent Resume calls; it does
not remove the rejected input from history.

This is **per execution**, not a session default. Supply it on each new turn that needs the
instruction; omitting it does not reuse a previous turn's config. A fork's new turn likewise uses
only that new execution's config. Replay/re-drive of an existing execution uses that execution's
journaled config to reproduce its original request. The config-derived message is not a separate
conversation INPUT/OUTPUT event and is not accumulated from earlier turns. Caller-supplied `system`
messages in prior inputs or current inputs remain in place: this option does not replace or remove
them, or establish a trusted instruction boundary.

The Go SDK accepts these bytes through `client.ExecOptions.Config` (`client` is
`github.com/agent-primitives/sessions/client`; this field is not in v0.1.x, and the
`github.com/agent-primitives/sessions` import path applies from v0.2.0). `agentctl` has no config
flag yet.

<!-- doccheck: body() -->
```go
opts := client.ExecOptions{
    Session: "<session-uid>", // omit to create a session for this turn
    Harness: "chat",
    Config:  []byte(`{"system_prompt":"Answer concisely."}`),
    Inputs:  []string{"What is a prime number?"},
}
```

Pass `opts` to `client.Client.Exec`, which drains the stream to completion. The generated
`ExecRequest.Config` field is also available for direct stub callers; no additional environment
variable or session setting is needed.

**Config is journaled in plaintext for deterministic replay.** Treat prompts as recorded
instructions, not credentials; keep provider keys on the host. A system prompt grants no
authentication or authorization. The reference transport is also plaintext and unauthenticated
(see [security.md](security.md)).

### Run chat through the reference server

Build both binaries from the repository root:

```bash
go build -o ./bin/agentsessionsd ./cmd/agentsessionsd
go build -o ./bin/agentctl ./cmd/agentctl
```

Ollama is one compatible host-side endpoint, not a dependency of `chatagent`. With Ollama already
running locally and `gemma3:1b` available (`ollama pull gemma3:1b`), start the server in one terminal:

```bash
./bin/agentsessionsd \
  --model gemma3:1b \
  --model-base-url http://127.0.0.1:11434/v1
```

In another terminal, create a chat session and run two turns:

```bash
SID=$(./bin/agentctl create --server 127.0.0.1:8080 --harness chat)
./bin/agentctl exec --server 127.0.0.1:8080 --session "$SID" --input "What is a prime number?"
./bin/agentctl exec --server 127.0.0.1:8080 --session "$SID" --input "Give me three examples."
```

Or create and run the first turn in one call:

```bash
./bin/agentctl exec --server 127.0.0.1:8080 --harness chat --input "What is a prime number?"
```

That prints `session <uid>`; use that UID with `--session` for subsequent turns. The Go client
already supports the same selection with `client.ExecOptions{Harness: "chat", Inputs: ...}`.
On an existing session, `exec --harness` overrides the harness for that turn only; omitting it
uses the stored session harness. A registered harness cannot take part in an override: a session
on one is pinned to it, and one cannot be borrowed for a single turn, so either is
`FAILED_PRECONDITION`. Nor can a `REQUIRES_MEMORY_SNAPSHOT` harness, on either side: Suspend and
Fork follow the session's harness and would not checkpoint or clone the state an override leaves in
RAM, and parking only an override of a memory-tier session cannot checkpoint the session harness's
live memory, so either override is `FAILED_PRECONDITION` before anything is provisioned.

With `--model` set, `agentsessionsd` registers `chat` alongside `echo`, each on its own
`runtime/local.Backend`, using the configured host-side `model/openai` client. Echo remains the
registry default. Without `--model`, only echo is registered and the built-in echo model still
provides the zero-configuration quickstart. The embedded `agentctl` server remains echo-only,
so chat requires `--server`. The reference server is plaintext and unauthenticated; keep it on
a trusted interface (see [security.md](security.md)).

One current limitation matters:

- `Session.model` is stored metadata, not effective model selection
  ([agent-primitives/sessions#31](https://github.com/agent-primitives/sessions/issues/31)).
  The example deliberately omits `agentctl create --model`; `agentsessionsd --model` configures
  the model ID requested by chat for all its sessions.

### Package chat for a remote runtime

The existing `cmd/harnessnode` binary can serve the same harness over `harnesswire`:

```bash
go build -o ./bin/harnessnode ./cmd/harnessnode
HARNESS_KIND=chat HARNESS_MODEL=gemma3:1b \
  HARNESS_ADDR=127.0.0.1:8082 HARNESS_READYZ=127.0.0.1:8083 ./bin/harnessnode
```

This starts only the harness endpoint and readiness probe, not a Sessions server. A remote-runtime
host must place and connect to it and supply the model implementation. `HARNESS_MODEL` is required
for chat and tool and is validated before listeners open. Echo remains the default; counter remains
the memory-snapshot example. `HARNESS_KIND=tool` serves `harness/toolagent`, which offers the model
an approval-gated `publish` tool; see the [approval-gated tool example](approval-gated-tool.md).

`HARNESS_MAX_RECV_MSG_SIZE` sets the largest message, in bytes, that harnessnode accepts from the
host. Unset, gRPC's default of 4 MiB applies. The limit bounds every host-to-harness frame on the
`Connect` stream, and `Start` carries the session's whole prior journal, so harnessnode refuses the
`Start` of a session whose history outgrew the limit with gRPC `RESOURCE_EXHAUSTED`, before the
harness runs. Raise it for long transcripts, for example `HARNESS_MAX_RECV_MSG_SIZE=67108864`
(64 MiB). A value that is not a positive decimal integer stops harnessnode before its listeners
open. The TCP listener is unauthenticated, so the limit is also how large a message any peer that
reaches it can make harnessnode buffer, per stream. It is harnessnode's own limit: a proxy between
the host and harnessnode may apply its own.

The host's side has the same 4 MiB default for harness-to-host frames, such as a large `Output`
delta or `Report` result. A host built on `placement` raises it without rewriting the dial by
passing `placement.DefaultDialWith(grpc.WithDefaultCallOptions(grpc.MaxCallRecvMsgSize(n)))` to
`placement.WithDialer`. `DefaultDialWith` applies the host's options after the defaults, but a
`unix://` address still dials its socket, and the incarnation's call metadata replaces any value an
interceptor among those options sets in the outgoing context. Nothing gRPC runs after the
interceptors may set routing keys such as `ate-target-actor`, because the incarnation's value is not
re-applied there: per-RPC credentials (`grpc.WithPerRPCCredentials` or the `grpc.PerRPCCredentials`
call option) and a load balancer's pick metadata reach the harness alongside it, and a stats handler
(`grpc.WithStatsHandler`), whose `TagRPC` can rewrite the outgoing context, can replace it.

Only the model ID belongs in the harness environment. Keep provider URLs and credentials on the
host. Repository-owned hosts can reuse `internal/modelconfig.New` with an explicit `Config`
(`Model`, `BaseURL`, `Path`, `AuthHeader`, `APIKey`), then pass the returned client's `Model` and
`StreamModel` methods to placement. `Authorization` uses a bearer credential; other header names
carry the raw key. An empty header or key sends no credential.

The constructor does not read environment variables or choose a fallback model. `agentsessionsd`
still owns its flags, `MODEL_API_KEY` / `OPENAI_API_KEY` precedence, logging, and built-in echo
fallback. This shared construction helper adds no provider routing or dynamic registration.

## Reference harness 3: memory snapshot (`harness/counteragent`)

The counterpart. Its state is an in-RAM integer that the log cannot reconstruct, so it needs a memory
snapshot and demonstrates Rule 3 and I4.

<!-- doccheck: decls -->
```go
type Harness struct {
    mu    sync.Mutex
    count int
}

func (h *Harness) Describe(ctx context.Context) (api.Descriptor, error) {
    return api.Descriptor{
        ID:      "counter",
        Version: "1",
        Capabilities: api.Capabilities{
            Resumability: api.ResumabilityRequiresMemorySnapshot,
            ForkSafe:     false,
        },
    }, nil
}

func (h *Harness) Run(ctx context.Context, s *api.Start, sink api.EventSink) error {
    h.mu.Lock()
    h.count++
    n := h.count
    h.mu.Unlock()
    return sink.Output(ctx, strconv.Itoa(n))
}
```

The critical detail is what `Run` does **not** do: it never reads `s.History`. The count is pure process
RAM. It is `0` on a fresh boot and the snapshot-restored value after a memory restore. If the harness
reset to zero on an empty `History`, or replayed `History` to rebuild the count, it would destroy the
continuity the snapshot preserved. That a fresh boot starts at `0` (state lost, not replayed) is exactly
why this harness needs a memory snapshot at all, and why a filesystem-only runtime must refuse it.

## Running out of process

Your harness usually runs in a separate process or sandbox, not in the host. The controller drives the
same `api.Harness` contract over the `Harness.Connect` bidi gRPC stream, and `harnesswire/` bridges the
two. The `EventSink` you code against is identical whether you are in-process or across the wire, so
model mediation and record-before-effect hold across the process boundary unchanged. You never see the
gRPC stream or sequence numbers; the SDK handles them.

Serve it the way `cmd/harnessnode` does, registering your harness on a listener of your own. Bind
loopback unless the host is on another machine: whatever answers at this address is trusted by the
host, over cleartext (see [security](security.md)).

<!-- doccheck: body() with type myHarness = echoagent.Harness -->
```go
lis, err := net.Listen("tcp", "127.0.0.1:8090")
if err != nil {
    return err
}
srv := grpc.NewServer()
v1.RegisterHarnessServer(srv, harnesswire.NewServer(myHarness{}))
return srv.Serve(lis)
```

Then point a host at it. `agentsessionsd` takes a repeatable `--harness name=address`, so registering
your harness does not mean rebuilding the server. The address is one of:

- `host:port`, or `dns:///host:port` (`dns://resolver/host:port` names the DNS server to ask, as
  an IP address or host name with an optional port);
- a unix socket path after `unix:` or `unix://`, absolute (`unix:///run/h.sock`) or relative to
  the server's working directory (`unix:h.sock`, `unix://h.sock`).

Any other form, such as `http://host:port`, a host with no port, a unix address with no socket path
(`unix://`, `unix:///`), a `dns:` address gRPC cannot parse (`dns://%/127.0.0.1:9000`), or a host
named like a gRPC resolver scheme (`passthrough:8080`; write `dns:///passthrough:8080`), stops the server at startup rather than failing every call on that
harness later.

The host mediates your harness's model calls, so `--harness` requires `--model`. Without it the
host would answer those calls with its built-in echo stub and journal the result as if a model had
produced it, so it refuses to start instead:

```bash
agentsessionsd --addr 127.0.0.1:8080 --model "$MODEL" --harness mine=127.0.0.1:8090
```

```
agentsessionsd listening harnesses="[chat echo mine]" default_harness=echo
```

Sessions choose it by name, and everything else behaves as it does for a built-in harness:

```bash
SID=$(agentctl create --server 127.0.0.1:8080 --harness mine)
agentctl exec --server 127.0.0.1:8080 --session "$SID" --input "hello"
agentctl replay --server 127.0.0.1:8080 --session "$SID"
```

Consequences of the host not owning your process:

- It cannot capture your memory, so a harness registered this way must be `STATELESS_REPLAY`. The
  host asks the harness to describe itself on every exec, resume, and fork, and refuses a
  `REQUIRES_MEMORY_SNAPSHOT` harness with `FAILED_PRECONDITION` before anything is journaled. That
  includes a resume after a different harness started answering at the address. A
  `REQUIRES_MEMORY_SNAPSHOT` harness belongs on a backend that owns the sandbox, such as
  `runtime/substrate`. The host asks again on the connection that runs the turn, so behind a load
  balancer that picks a replica per connection (a Kubernetes Service, for instance), a turn is
  refused if the replica that answers on that connection declares `REQUIRES_MEMORY_SNAPSHOT`, even
  if the one that answered first did not. That check is not bound to the turn's `Connect` stream: if a
  different harness takes over the address between `Describe` and `Connect` (a restart, a
  reconnect to another replica, or a proxy that balances each gRPC request separately), the turn
  runs on it and the host does not detect it. Every harness that can answer at the address must
  therefore declare the same identity, version and capabilities. Reconstruction replay additionally
  checks the class on the exact `Connect` stream before sending `Start`; see
  [security](security.md).
- Stopping a session does not stop your harness, because other sessions are using it: its lifetime
  is yours to manage. If nothing answers at the address when an exec, resume, or fork is admitted
  (the connection is refused, or the harness has not answered `Describe` within 10 seconds),
  the call fails with `UNAVAILABLE` and nothing is journaled, so it is safe to retry; the host
  notices your harness is back within about a second. An exec with no session still creates one and
  returns its UID in the first `ExecUpdate.Session` before it fails, so retry with that UID (the Go
  `client.Exec` returns it in `TurnResult.Session` alongside the error), or create the session
  first; resending the session-less request creates another empty session. If the call's own
  deadline runs out, or the caller cancels, before the harness answers, the call fails with
  `DEADLINE_EXCEEDED` or `CANCELLED` instead: nothing is journaled, but resending the same call
  cannot succeed. If your harness goes away after admission, in the middle of a turn, the call fails
  with `INTERNAL` and the session is left with an interrupted turn: call `Resume` once the harness
  is back to re-drive it from the journal.
- Registration is read at startup. Sessions record a name, not an address, so new Exec and
  completed-lifecycle routing use wherever that name currently points; an unknown requested or
  stored-default name returns `INVALID_ARGUMENT`. Interrupted Resume requires its recorded entry
  and, when known, the exact recorded version: removing that entry or repointing it to a different
  advertised version returns `FAILED_PRECONDITION`. Empty recorded versions remain unguarded.

The `ctx` passed to `Run` carries the host's trace context. Spans you start from it with the
OpenTelemetry API join the turn's trace, under the SDK's own `harness.run` span. Keep prompts and tool
arguments out of span attributes. See [Observability](observability.md#harness-spans).

## Unmediated harnesses

Some agents cannot route their model calls through `sink.Model`. An agent CLI such as Claude Code
calls its provider itself and keeps its conversation in its compute, in process memory or in files
such as a transcript it reloads on the next turn. Such a harness is
**unmediated** ([spec §8.8](../spec.md#88-harness-classes)). It can run on `agentsessions`, but it
gives up, for the calls it makes itself, what depends on the host making the call, so choose it
deliberately. Declare `HarnessClassUnmediated` in `Describe` and document it. The host trusts that
declaration because it cannot see a model call that does not reach it. An omitted class keeps the
legacy mediated behavior for compatibility; new harnesses should declare their class explicitly.
[`integrations/claudecode`](../integrations/claudecode) is an unmediated harness that runs Claude
Code, in its own module so the root module names no model provider. Fork works on a runtime that
snapshots memory: the child runs on a clone of its parent's compute, and its first turn adopts the
parent's Claude Code session with `--resume <parent id> --fork-session --session-id <child id>`.
Claude Code copies the parent's transcript under the child's own id and leaves the parent's
untouched. The transcript directory (`CLAUDE_CONFIG_DIR`, default `$HOME/.claude`) must be on the
filesystem the runtime clones. The child adopts only when its History ends with the fork marker, the
harness started the last turn before the marker (a turn journaled without an execution start
counts), and exactly one Claude Code session on the clone last ran that turn. Until Claude Code
confirms the child's own session, every child attempt, a retry after a cancelled or failed one
included, checks again that the parent has not started a turn since the fork. While that attempt
runs, a turn of the parent, and of any fork not yet confirmed between the child and the session it
copies, fails with `claudecode: a fork of this session is running a turn that may still read this
session's conversation; retry when it ends`, so the parent's transcript cannot move on before Claude
Code copies it. On an instance that serves both sessions, continuing the parent right after a fork
therefore fails until the child's turn ends. If any adoption check fails, every turn on the child
fails with `claudecode: session has earlier turns but this harness holds no state for it`. That
covers a clone of a different instance, a parent that ran on after the fork on a shared instance, a
child whose first turn was journaled but never reached the harness, and a fork of that child. It
also covers a fork whose last turn the harness refused before starting it (the turn's context was
already done, another turn was running, or a fork of it was in flight): the harness cannot tell that
turn from one that ran elsewhere. A later parent turn that the harness runs lets a new fork adopt
again.

What is different:

- **The provider key never enters your compute.** The model calls you make yourself leave through
  the runtime's egress. Your environment, files and memory hold only a placeholder key, which the
  egress replaces with the real credential on the way out, so no snapshot of your harness contains
  it either. The runtime must provide that egress; the host can neither provide it nor check it.
  Never put the real key in config, an environment variable or the image. See
  [security](security.md#provider-credentials-and-harness-classes).
- **Declare `REQUIRES_MEMORY_SNAPSHOT`.** The journal holds no `MODEL_CALL` for the calls you make
  yourself, so it cannot rebuild your conversation; your compute is the state, even when your
  process exits between turns. Rule 3 applies: never rebuild state from `Start.History`. The host
  rejects an explicit `HarnessClassUnmediated` paired with another tier, and otherwise places you
  only on compute that snapshots memory. The tier promises that memory comes back, not every file:
  keep a conversation you hold on disk where your runtime's snapshot captures it.
- **Report what the model produced on the calls you make yourself.** Send assistant text through
  `sink.Output`, token accounting through `sink.Usage`, and tools your agent ran itself through
  `sink.Report` (`MEDIATION_IN_HARNESS_REPORTED`, Rule 4). Do not call `sink.Model` for a call you
  already made. The host journals each report as given, with no `MODEL_CALL` before the `OUTPUT`,
  as it does for `counteragent`'s output. Rule 2 does not apply to those calls, because your
  `OUTPUT` is the only record of their completions. It does apply to a call you make through
  `sink.Model`: the host already records that completion, so do not also send it through
  `sink.Output`.
- **For the calls you make yourself, you give up replay, model-call audit and host-bounded
  spend.** Reconstructing your turns would call the provider again, so reconstruction replay is not
  supported, though the journal stays readable and verifiable. `controller.Replay` refuses an
  explicitly unmediated harness before `Run`; raw `Sessions.Replay` and chain verification are
  unaffected. The journal records your reports, not what the provider received or returned. The
  host's model allowlist does not apply to those calls, and the host does not check what they call
  against `Start.Model`; the egress and the provider account are what bound their spend. A call you
  make through `sink.Model` is still checked and journaled as a `MODEL_CALL`, and Rules 2, 5 and 6
  apply to it as they do for a mediated harness.
- **Never continue an ordinary interrupted memory-tier turn.** The host refuses `Resume` before
  `Run` with `controller.ErrUnsafeMemoryResume` (`FAILED_PRECONDITION`, `MEMORY_RESUME_UNSAFE`).
  Retained RAM may already contain mutations that re-entry would repeat. A receipt without
  execution `END` is refused too; completed sessions still restore without Run. For older hosts
  or direct harness callers, remember the
  execution IDs you have started; when `Run` gets one of them, return an error without calling the
  model. The turn stays failed and the user re-prompts with a new `Exec`, which starts a new
  execution. This works only while that record survives a memory restore, or while the runtime
  refuses to restore memory older than the record: a record held only in memory, restored from a
  snapshot taken before the execution started, no longer names it, and the re-run looks new.
  [`integrations/claudecode`](../integrations/claudecode) implements this check with an in-memory
  record of the execution IDs it started, so that limit applies to it. Whether a session can reach
  that state, and how a harness would recognize it, is an open question in
  [spec §8.8](../spec.md#88-harness-classes). The exception is a turn you left parked at an approval
  gate: recovery at an owned, decided, unreceipted gate continues it, and your first sink call must
  be the gated call (spec `APR-16`). That first-call check does not roll back private RAM mutations
  made before a failed continuation. The refusal applies to mediated memory-tier harnesses too.
  Unfinished identity-less legacy recovery now calls `Describe` to establish the tier; empty or
  completed recovery still does not. A new Exec is a new turn, not a rollback of the old one.
- **Mid-turn memory loss fails the turn.** If your compute dies during a turn, the `Exec` fails and
  the host does not continue it. Once that compute is gone, or replaced on a backend that records
  `ComputeInstance` (spec `RT-4h`, for example `runtime/substrate`), the session refuses every
  later `Exec` and `Resume` with `FAILED_PRECONDITION` (`api.ErrMemoryStateLost`), so the user
  re-prompts in a new session; the old journal stays readable. If the compute and its memory
  survived because only the host or the stream failed, the user re-prompts on the same session.
- **The reference daemon still requires `-model`.** `agentsessionsd` refuses to start a harness
  from a harness backend, such as `-substrate-harness`, without `-model`, whichever class the
  harness is in. The host uses that model only for calls a harness makes through `sink.Model`.

## Capability matching

When you declare `Capabilities`, the host matches them against the runtime's `RuntimeCapabilities`
before provisioning compute, via `CanPlace` (`controller/`). A `REQUIRES_MEMORY_SNAPSHOT` harness on a
filesystem-only backend is refused up front with a `FailedPrecondition`, not resumed incorrectly later.
So declaring capabilities accurately is not paperwork: it is what routes your harness to compute that can
actually honor it, and what makes the system degrade honestly instead of silently doing the wrong thing.

## Checklist

- [ ] `Describe` returns a stable `ID` and accurate `Capabilities`.
- [ ] If `Version` is advertised, keep it stable for replay-compatible behavior and change it when
      deterministic execution/config interpretation changes; an empty version is supported.
- [ ] `Describe` declares `HarnessClassMediated` or `HarnessClassUnmediated`; omission is only for
      compatibility with harnesses built before the field existed.
- [ ] Mediated: every model call goes through `sink.Model`, never a provider SDK directly.
- [ ] In either class, you do not re-emit a `sink.Model` completion through `sink.Output`.
- [ ] Unmediated: documented as such, `REQUIRES_MEMORY_SNAPSHOT`, a placeholder key only, and `Run`
      fails instead of re-running an execution it already started.
- [ ] Resumability matches reality: replayable state is `STATELESS_REPLAY`; genuine in-RAM state and
      any unmediated harness are `REQUIRES_MEMORY_SNAPSHOT` and never rebuilt from `History`.
- [ ] Side-effecting tools set an `IdempotencyKey` and use the right mediation tier.
- [ ] Opaque reasoning parts are returned verbatim, with `ReasoningReplay` set.
- [ ] Tools ride `ModelRequest.Tools`, and tool calls and results ride as parts rebuilt from the
      recorded completion.
- [ ] A returned `ToolCall` part is copied before `Mediation` and `IdempotencyKey` are set on it.

# How you interact with agentsessions

You implement **one interface with two methods**: your agent, behind `api.Harness`. Everything else
you call. The Sessions API is implemented by this project and its client is generated from the
protos, so there are no RPCs for you to write.

This page is the whole picture: what you write, what you call, and what is deliberately absent.
[`concepts.md`](concepts.md) has the nouns; [`architecture.md`](architecture.md) has the internals.

## What you implement

Your agent. Two methods.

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

Here is a complete one. This is `harness/echoagent`, not a sketch:

<!-- doccheck: decls -->
```go
type Harness struct{}

func (Harness) Describe(ctx context.Context) (api.Descriptor, error) {
    return api.Descriptor{
        ID:     "echo",
        Models: []string{"echo"},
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
    _, err := sink.Model(ctx, api.ModelRequest{
        Model:    "echo",
        Messages: []api.Message{*api.TextMessage("user", text)},
    })
    return err
}
```

That is the entire contract. In return you get durability, byte-identical replay, fork, suspend and
resume, live output streaming, and a tamper-evident provenance chain, none of which your harness
implements. The rules that keep replay exact are in
[`harness-authoring.md`](harness-authoring.md); the load-bearing one is that every model call goes
through `sink.Model` rather than a provider SDK.

That single rule is why your agent streams without doing anything. Because the **host** makes the
model call, it relays partial output to the client while your `Run` sits blocked on one
`sink.Model`, never learning that anything streamed.

The only other interface you might implement is `api.Runtime`, and only if you are bringing your own
sandbox. Most people never touch it.

## What you call

The `Sessions` service. You implement none of it.

| RPC | Does | Status |
|---|---|---|
| `CreateSession` | register a session, with labels, annotations, origin, identity | available |
| `GetSession` | read metadata, state, and the log cursor | available |
| `ListSessions` | enumerate a project, newest first, paged | available |
| `Exec` | run one turn, streaming the session, deltas, and committed records | available |
| `Replay` | re-deliver the committed log, read only | available |
| `Fork` | branch a session into one or more children | available |
| `Suspend` / `Resume` | free and restore compute, or recover an approval-bearing turn | available |
| `Approve` | commit an explicit approval or denial; no implicit Resume | available, stateless replay and memory snapshot |
| `DeleteSession` | permanently tombstone a UID while retaining metadata and journal audit access | available; returns **PENDING**, durable intent only, without stopping resources |
| `Cancel` | — | declared, **not implemented** |

Treat `Cancel` as unavailable regardless of what a generated client offers. `DeleteSession`
hides the session from ordinary listings and refuses further mutation, but does not reclaim
actors or pins. The SQLite allocation-attempt ledger is incomplete, not authoritative cleanup
inventory. Authoritative cleanup inventory and retryable teardown remain future work (#88);
`PENDING` means the irreversible tombstone committed, not that resources were released.

### Run a turn

One call. It creates the session if you do not name one, and appends at the current head:

<!-- doccheck: body(ctx context.Context) -->
```go
c, err := client.Dial("127.0.0.1:8080", client.WithProject("acme"))
if err != nil {
    return err
}
defer c.Close()

turn, err := c.Exec(ctx, client.ExecOptions{
    Inputs:  []string{"name three primes"},
    OnDelta: func(d *v1.Delta) { fmt.Print(d.GetChunk()) },
})
if err != nil {
    return err
}
fmt.Println(turn.Session.GetMetadata().GetUid(), turn.Output)
```

Or with no code at all:

```bash
agentctl exec --server 127.0.0.1:8080 --input "name three primes"
```

### Single-writer, when you want it

The log has one writer, and `ExpectedLastSeq` is how that is enforced: the host commits the turn's
first event only if the head still matches, and a mismatch is `Aborted` rather than a silent
interleave.

It is optional, because the guarantee should be opt-in rather than the price of every call. Leave it
nil and the turn appends at the head. Set it and you get the strict check, with `turn.LastSeq`
carrying the cursor forward so it costs no extra round trip:

<!-- doccheck: body(ctx context.Context, c *client.Client, turn *client.TurnResult) -->
```go
next, err := c.Exec(ctx, client.ExecOptions{
    Session:         turn.Session.GetMetadata().GetUid(),
    Inputs:          []string{"and three more"},
    ExpectedLastSeq: &turn.LastSeq,
})
```

Setting it to `0` is a real assertion, not an absent value: it says the session has no events yet.

### Reading the stream

Every `Exec` stream opens with the session, then carries ephemeral deltas and committed records. The
session frame is sent before the turn runs, so **an error arrives after it**: read the stream to
completion rather than treating the first receive as the result. A successful approval pause or
approval-bearing no-input recovery also sends a **final current Session** before OK EOF. Its cursor,
execution/compute axes and pending correlation describe the durable outcome, not just the starting
point. The SDK's `TurnResult.Session` is the latest frame, `OnSession` sees both frames, and `LastSeq`
accounts for Session and record cursors even when recovery produced no records. An initial UID and
cursor remain available alongside an execution error.

Deltas are transport only. They are never logged, never hash-chained, and never produced on replay,
so the journal is identical whether or not anyone watched the turn.

### Approval decisions and recovery

A `STATELESS_REPLAY` or `REQUIRES_MEMORY_SNAPSHOT` harness can request `REQUIRES_APPROVAL` through
`sink.ToolCall`. An in-process harness with an empty or unknown tier is refused before the effect; a
wire harness that omits its tier or sends an unknown one is read as `STATELESS_REPLAY`, the proto
default, and gets the gate. The host journals `TOOL_CALL` then `APPROVAL_REQUEST`; after a
correlated park acknowledgement and actual stream closure, it snapshots externally and commits
`SUSPEND`. The Exec stream ends successfully with a final `EXEC_AWAITING` Session and
`pending_approval`. It does not invent `END`, `ERROR`, or a tool result. A handoff/snapshot/append
failure remains an RPC error with the durable request available for recovery; use `Suspend` to retry
the recorded route's cold transition when needed.

All Session replies use the same durable append-transaction projection, read atomically with
metadata and `last_seq`; no query decodes journal events. An owned unanswered request in the latest
first-seen execution reports `EXEC_AWAITING`; it exposes `pending_approval` only while the session
is ACTIVE. Requests/decisions match execution ID, call ID and request sequence. A child's FORK
excludes calls whose TOOL_CALL precedes that marker; a later call in an inherited execution can
own a request.

Malformed approval-bearing history withholds references even for a valid latest request, matching
strict command inspection; malformed nongated history does not. Undecodable v2 journals are isolated
during migration: that session stays readable but has no actionable reference, and healthy neighbors
continue normally. SQL faults abort migration, and database/metadata decode failures still return
`INTERNAL`. Journal queries are not integrity verification; strict commands and raw journal reads
still fail on undecodable evidence. Rendering tolerance never grants admission authority. See
[how exec_state is derived](concepts.md#how-exec_state-is-derived) for execution-state derivation.

Host `APPROVAL_REQUEST` and `APPROVAL_RESULT` writes alone do not imply live compute. They preserve
NONE/COLD; only actual execution or lifecycle evidence moves that independent durable projection.

`Approve` requires the
session UID, execution ID, tool call ID, positive request sequence, and explicit approved presence:
`false` is denial, not an omitted choice. It commits only `APPROVAL_RESULT` and returns that record plus
the current Session, without resolving a harness, describing compute, or running a tool. Identical
retries of tuple, decision, reason and identity return the original record even after a receipt or
later turn while the session remains ACTIVE; deleted sessions, changed choices/provenance and stale
or inherited requests fail `FAILED_PRECONDITION`.
Missing fields fail `INVALID_ARGUMENT`, unknown UIDs `NOT_FOUND`, and local overlap/CAS/fence conflict
`ABORTED`.

The Go SDK takes an `api.ApprovalDecision` value, so approved presence is always supplied:

<!-- doccheck: body(ctx context.Context, c *client.Client, uid string) -->
```go
sess, err := c.GetSession(ctx, uid)
if err != nil { return err }
ref := sess.GetPendingApproval()
if ref == nil { return fmt.Errorf("no pending approval; use Resume if already decided") }
response, err := c.Approve(ctx, uid, api.ApprovalDecision{
    ExecutionID: ref.GetExecutionId(), ToolCallID: ref.GetToolCallId(),
    RequestSeq: ref.GetRequestSeq(), Approved: true, Reason: "reviewed",
    Identity: api.IdentityRef{Principal: "reviewer", Issuer: "issuer", Subject: "subject"},
})
if err != nil { return err }
// response.Decision is durable; a recovery failure must not be treated as an uncommitted decision.
fmt.Println("decision committed", response.GetDecision().GetSeq())
_, err = c.Resume(ctx, uid, false)
```

Both CLI commands commit a decision **then Resume**; examples assume a pending session on a custom
stateless harness with a host executor, not the bundled echo/chat harnesses:

```bash
agentctl approve "$SID" --server 127.0.0.1:8080 --reason "reviewed" \
  --actor reviewer --identity-issuer issuer --identity-subject subject
agentctl deny --server 127.0.0.1:8080 --session "$SID" --reason "not allowed"
# Complete explicit correlation permits an exact retry after pending_approval has cleared:
agentctl approve --server 127.0.0.1:8080 --session "$SID" \
  --execution "$EXECUTION" --tool-call "$CALL" --request-seq "$REQUEST_SEQ" \
  --reason "reviewed" --actor reviewer --identity-issuer issuer --identity-subject subject --json
```

Omit all three tuple flags to discover through GetSession, or supply all three; partial tuples are
rejected instead of mixed with newly discovered fields. With no pending reference, discovery advises
Resume or an explicit exact retry. If Resume fails, either command exits unsuccessfully with
**"decision committed"** and the recovery cause; it never retracts or changes the decision. `--json`
prints the original committed decision and resumed current Session as protobuf JSON.

While undecided, `Resume` returns a paused Session without runtime IO. A crash cut after `TOOL_CALL`
but before its request repairs the request first; this alone does not prove compute cold. For an
existing current approval-bearing execution, empty-input Exec takes the same recorded recovery path,
with observer records and initial/final Session frames. It checks explicit `expected_last_seq` under
the Registry guard before repair/provisioning and honors `deadline_unix`. Request harness/config/cursor
overrides cannot replace the original invocation. Use Resume for other interrupted executions; other
inputless Exec calls retain ordinary new-turn behavior.

A decision clears `pending_approval`, but **only a committed receipt unlocks new input** for an owned
gate. Until then a new-input Exec is `FAILED_PRECONDITION`, even if its requested harness is unserved.
Decided recovery restores the recorded snapshot/name/version/config/inputs. It can park at another
gate without `RESUME`, or finish and record `RESUME`. An approved call without a host executor is
`FAILED_PRECONDITION` and leaves its decision recoverable. Denial records `APPROVAL_DENIED` without
executing the tool; an approved executor failure records `EXECUTOR_ERROR` for harness/model
continuation rather than turning that handled receipt into an RPC transport failure. A host's
optional [pre-dispatch tool policy hook](security.md#pre-dispatch-tool-policy) can refuse the
approved call: a transient refusal is `FAILED_PRECONDITION` and leaves the decision recoverable, and
a definitive refusal records `POLICY_DENIED` without executing the tool.

If the harness can no longer re-issue the call (its code changed, or the turn is abandoned), the
owner can close the gate with `CloseApproval`: an undecided gate gets a host denial and a
`NOT_EXECUTED` receipt, a denied gate gets `NOT_EXECUTED`, and an approved gate without a receipt
gets `OUTCOME_UNKNOWN`, because the journal cannot prove the tool never ran. The receipt unlocks new
input; `CloseApproval` resumes no compute. A later `Resume` serves the decision and receipt to a
harness that re-issues the call, and fails with a replay divergence for one that does not. A
memory-snapshot harness is the exception: that `Resume` refuses before running it with
`FAILED_PRECONDITION` / `MEMORY_RESUME_UNSAFE` (spec `APR-19`). A new `Exec` remains available but
does not undo earlier RAM mutations or effects. See
[spec §10.5](../spec.md#105-close).

Ordinary interrupted memory-tier turns also refuse Resume with `MEMORY_RESUME_UNSAFE`: retained
RAM may already contain mutations that re-entry would repeat. The refusal writes no turn or
lifecycle records. Completed turns still allow compute restoration without running the harness.

The gate covers `STATELESS_REPLAY` and `REQUIRES_MEMORY_SNAPSHOT` harnesses. A memory-snapshot
harness restored at a decided gate continues from memory: its first sink call must be the gated call,
or recovery fails with `ErrReplayDiverged` (spec `APR-16`). Identity is provenance, not authorization. Custom Go hosts can install
[optional RPC authorization](security.md#optional-go-rpc-authorization), including independent
approve permission; the default daemon remains unenforced. The pre-dispatch policy hook is a Go
host option, not a decision: there is no automatic decision, approval timeout or expiry. Snapshots
and unresolved requests are retained indefinitely. Cancel remains `UNIMPLEMENTED`; a decision is not
cancellation or teardown.
DeleteSession commits permanent intent without reclaiming resources and refuses all decisions,
including exact historical retries.
A fork's inherited unresolved request cannot authorize effects in the child; fork at/after a receipt,
or explicitly Exec a new turn in the child. See [security.md](security.md) and the
[executor requirements](harness-authoring.md#host-composition-for-controller-mediated-tools).

## Choosing a client

Same protocol underneath, so moving between these is never a rewrite.

- **Go client SDK** (`client/`) — connection setup, the session frame, the CAS bookkeeping above,
  pagination, and stream draining.
- **`agentctl` and `agentsessionsd`** — drive a session with no code.
- **Generated from the protos** — for any other language. `api/session.proto` and
  `api/harness.proto` are the normative wire form. Nothing about the protocol is Go-specific, and
  neither is the provenance chain: `content_hash` is RFC 8785 JCS over proto3-JSON, so a non-Go
  implementation reproduces the same hashes and can verify a journal it did not write.

That last option is the point of the project even if you never use it. The contract is what you
depend on; this repository is the reference implementation that proves the contract is real. When
the two disagree, the proto wins and the code is wrong.

## Connecting a model

The core ships no provider and never calls a model itself: the host mediates the call, which is what
makes replay free and exact. (A harness that calls its provider itself is
[unmediated](harness-authoring.md#unmediated-harnesses) and gives that up.) `model/openai` fills
that seam for anything speaking the chat-completions body, with no vendor SDK:

```bash
export MODEL_API_KEY=...
agentsessionsd --model gpt-4o-mini
```

With `--model` configured, the server also registers the text-only conversational `chat` harness.
Echo remains the default; select chat explicitly for a new session:

```bash
agentctl exec --server 127.0.0.1:8080 --harness chat --input "What is a prime number?"
```

Continue with `--session <uid>` using the UID printed by that command. Chat sends the full recorded
conversation on each turn through `EventSink.Model`; the host handles provider communication.
See the [chat harness example](harness-authoring.md#reference-harness-2-conversational-chat-harnesschatagent)
for an end-to-end Ollama example and the current context-window and
`Session.model` limitations.

Endpoints that differ only in envelope (a model scoped into the path, a pinned API version, a
credential header other than `Authorization`) are reached with `--model-path` and
`--model-auth-header` rather than by rebuilding. An endpoint with its own request body or signing
scheme is a different protocol: implement `controller.ModelFunc` for those, and every guarantee
still holds, because the host still owns the call.

For custom Go hosts, `model/openai.NewResponses` explicitly selects the Responses protocol, including
function tools and stateless reasoning continuity. See [Responses adapter](responses-adapter.md).
Daemon/CLI protocol selection remains Chat Completions; `--model-path` changes the path, not the codec.

## What this project does not provide

Being explicit here is part of the contract.

- **No hosted service.** There is no SaaS and no account. You run the host.
- **No enforced daemon authentication, authorization, or transport security.** Its gRPC paths are
  plaintext; custom Go hosts can compose [optional RPC
  authorization](security.md#optional-go-rpc-authorization) and caller authentication.
  `IdentityRef` is provenance, not verified identity; `project` is a filter, not a tenancy boundary.
  See [`security.md`](security.md) before exposing a host to anything.
- **No bundled model provider.** `model/openai` speaks a wire protocol; it ships no vendor SDK and
  no credentials.
- **No vendor-specific anything.** Compute, identity, storage, and model access are all seams, and
  concrete backends live in separate modules or repositories. A CI gate enforces that the core links
  no backend vendor.
- **No agent framework.** `agentsessions` does not tell you how to write an agent. It tells you what
  an agent must do to be durable, replayable, and auditable.

## Known limits

Real today, and worth knowing before you build on it:

- **A harness registered by address is stateless-replay only.** `runtime/remote` attaches to a
  harness it did not start, so it cannot capture that process's memory and `CanPlace` refuses a
  `REQUIRES_MEMORY_SNAPSHOT` harness on it. Run those on a backend that owns the sandbox.
- **`--harness` is read at startup.** Adding a harness with the flag takes a restart. To register
  one on a running host, use the operator-only `HarnessRegistry` API on `--registry-addr` (see
  [security.md](security.md#operator-access)).
- **History is pushed whole on every turn.** The controller hands the harness the full log each
  time, which is fine for demos and does not scale to long sessions.
- **Execution status is not admission authority.** An owned unresolved host approval is narrowly
  projected as `EXEC_AWAITING`; ordinary/legacy interrupted turns still use metadata's `COMPLETED`
  fallback. Legacy/malformed approval evidence also retains that fallback without an actionable
  reference. A decided call with no receipt has no pending reference and is not reported awaiting,
  but that fallback does not prove completion or unlock new input. Recovery/admission use the journal,
  not the status enum. Compute status is an independent durable projection, not a live probe.
- **`Capabilities.streaming` is declared but unused.** Streaming comes from the model provider, not
  from a harness declaring it.

## Stability

`agentsessions.v1` is a proto namespace, not a stability promise. The `v1` names the schema, the
way `k8s.io/api/core/v1` does; it does not mean the schema is finished. The Go module is pre-1.0 and
makes no backward-compatibility guarantee: both the wire contract and the Go SPI may change.

What CI does enforce:

- `buf lint` on every change to the protos.
- `buf breaking` against the most recent release tag, which fails the build when the schema breaks
  against that tag.
- The checked-in generated code and the API reference must match the protos, so the published
  contract cannot drift from the schema.

Breaking changes are called out in [`CHANGELOG.md`](../CHANGELOG.md). The contract is still pre-1.0,
so it can break between releases; what the gate buys you is that it cannot break silently.

## Where next

- [`quickstart.md`](quickstart.md): drive a session end to end.
- [`harness-authoring.md`](harness-authoring.md): the rules that keep replay exact.
- [`security.md`](security.md): what is protected and what is not.
- [`api-reference.md`](api-reference.md): every message, field, and RPC.

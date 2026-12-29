package api

import (
	"context"
	"errors"
)

// ErrComputeUnavailable reports a temporary failure to reach or start compute. A runtime
// should wrap this and its underlying cause; the host reports UNAVAILABLE. Wrapped diagnostics
// are visible to RPC callers even with authorization enabled, so they must be credential-safe.
var ErrComputeUnavailable = errors.New("runtime: compute is unavailable")

// ErrComputeResourceExhausted reports that no eligible compute capacity is available.
// This does not promise that freeing quota alone will make placement succeed. Wrapped diagnostics
// are visible to RPC callers even with authorization enabled, so they must be credential-safe.
var ErrComputeResourceExhausted = errors.New("runtime: compute capacity is exhausted")

// ErrComputeConfigInvalid reports a known invalid compute configuration, not an ambiguous
// lifecycle precondition. A runtime must have structured evidence for this classification.
// Wrapped diagnostics are visible to RPC callers even with authorization enabled and must be
// credential-safe; do not include raw provider response bodies or credential-bearing URLs.
var ErrComputeConfigInvalid = errors.New("runtime: compute configuration is invalid")

// ErrSnapshotSuperseded reports that a fork's source snapshot is no longer the one the parent holds,
// because the parent was resumed (and possibly checkpointed again) after the snapshot was taken. The
// fork cannot clone it without pairing the children's journal prefix with different RAM; the
// caller can retry the fork at the parent's new head.
var ErrSnapshotSuperseded = errors.New("runtime: fork source snapshot was superseded")

// ErrMemoryStateLost reports that a backend cannot give a session whose harness keeps its state
// only in RAM (REQUIRES_MEMORY_SNAPSHOT) the compute that held that state, because the compute is
// gone or came back without that state. Create returns it rather than create fresh compute when the
// journal already records a started turn on that harness (SessionSpec.StartedTurns). Restore
// returns it for any such session whose compute no longer exists, whatever the journal records,
// since the snapshot it would restore went with the compute; the recorded compute, still there
// after a failed restore, keeps the restore error whatever snapshot it holds (see
// InstanceRestorer). A backend also returns
// it from Create, Restore, Fork and Snapshot when the compute is there but did not get back the
// memory its snapshot held (substrate resuming it on a worker that restored only its files). The
// host returns it when the compute a turn or a Resume was placed on reports another
// Incarnation.ComputeInstance than the journal recorded: the compute was replaced under the same
// name. Snapshot returns it when the compute behind Incarnation.ID is not the instance the caller
// required (a stateful fork). For a REQUIRES_MEMORY_SNAPSHOT harness, a backend whose compute can
// hold a snapshot the journal never recorded returns it from Create, Restore and Snapshot when the
// compute holds one other than the checkpoint the journal last recorded
// (SessionSpec.RecordedCheckpoint, Incarnation.RecordedCheckpoint, Restore's ref), before it resumes
// the compute or, from Create and Restore, after, on what the resume reports. From a stateful Fork it
// returns it for a clone its client cannot show holds no capture of its own, since a retry is refused
// alike (a clone shown to hold one is ErrComputeBusy). The journal cannot rebuild the state (I4), so
// fresh compute would continue the journal with a harness that has forgotten it. Retrying normally
// does not fix it. Exceptions are when the missing record is still being written or was written
// after the caller read it: another host's Snapshot between its capture and its SUSPEND append is
// refused until that append lands, and Restore's check after the resume refuses a SUSPEND another
// host recorded after Restore's ref was read, which a retry reads. The session service reports it as
// FAILED_PRECONDITION.
var ErrMemoryStateLost = errors.New("runtime: session's in-memory harness state is lost")

// ErrInvalidCheckpoint reports that a runtime cannot produce or resume a checkpoint with the
// required durable handle and fidelity. Capture may already have suspended compute; no usable ref
// is returned, and callers must inspect/correct the runtime evidence before retrying. The session
// service reports it as FAILED_PRECONDITION, not an internal transport failure.
var ErrInvalidCheckpoint = errors.New("runtime: checkpoint does not meet the required contract")

// ErrCheckpointPending reports that a checkpoint's durable copy is still uploading. No usable
// checkpoint is returned and nothing is journaled; the upload may complete without operator
// intervention. The session service reports it as UNAVAILABLE, unlike an invalid checkpoint.
var ErrCheckpointPending = errors.New("runtime: checkpoint upload is pending")

// ErrComputeBusy reports that the session's compute is in the middle of another operation (another
// host resuming or suspending it, say), so the backend could not place onto it or act on it right
// now. The session service reports it as ABORTED. A Fork can return it after attempting child
// effects, leaving hidden DELETE records for cleanup and a committed parent SUSPEND if a
// checkpoint was taken. Only ForkBusyNoEffect certifies that the runtime call attempted no
// child resource mutation.
var ErrComputeBusy = errors.New("runtime: compute is busy with another operation")

// ForkBusyNoEffect is a Runtime.Fork refusal that wraps ErrComputeBusy and certifies that
// this call attempted no child resource mutation. Return it directly with a zero Incarnation,
// never after an ambiguous provider response or after best-effort teardown. Other busy errors
// do not carry this assurance. The host can use it to discard an otherwise untouched batch.
type ForkBusyNoEffect struct{ Err error }

func (e *ForkBusyNoEffect) Error() string { return e.Err.Error() }
func (e *ForkBusyNoEffect) Unwrap() error { return e.Err }

// Runtime is the compute/sandbox SPI. Pod, Kata Pod Sandboxing, Cloud Hypervisor,
// Dragonball, Hyperlight, and agent-substrate all implement it. There is no gVisor
// requirement — backends are interchangeable, and the host reads Capabilities to place
// harnesses and degrade honestly.
//
// This is the seam that lets "different folks on top" (via producer adapters + the
// Sessions API) run on "substrate underneath" (or pod, Kata, ...) with no API change.
type Runtime interface {
	// Create starts a cold incarnation (sandbox) for a session and returns a handle
	// with a nonempty ID and the address where the harness server listens.
	Create(ctx context.Context, s *SessionSpec) (Incarnation, error)

	// Snapshot captures the incarnation's state. SnapshotLocal (warm/pause) keeps it
	// node-resident. SnapshotExternal owns the cold transition: it captures required state,
	// releases dedicated per-incarnation compute where applicable, and preserves the state
	// and any backend handles Restore needs. A backend without memory snapshots may return
	// a filesystem/journal handle; without dedicated per-session compute, its shared harness
	// server may remain running.
	//
	// A non-empty in.ComputeInstance is the instance the caller requires behind in.ID (the
	// latest one the journal recorded). A backend that sets ComputeInstance refuses with
	// ErrMemoryStateLost when another instance is there, or none is, before it captures anything
	// if it can tell, and in any case before returning a ref: a snapshot of a replacement would
	// hand its callers compute that holds none of the session's state. in.RecordedCheckpoint is
	// the checkpoint the journal last recorded. For a REQUIRES_MEMORY_SNAPSHOT checkpoint, a backend
	// whose compute can retain captures must preserve a more specific ErrComputeBusy refusal or
	// permanent loss evidence (a replaced or missing instance, or memory not restored) as
	// ErrMemoryStateLost. Otherwise, an otherwise-placeable suspended incarnation whose newest
	// capture is still uploading is ErrCheckpointPending before recapturing. Once the upload settles,
	// it must refuse, with ErrMemoryStateLost and before recapturing, compute that holds another
	// checkpoint (see Incarnation.RecordedCheckpoint). Waiting does not make an unrecorded capture
	// valid. This quarantines a physical capture whose journal append lost a race after Snapshot
	// returned. The host can also call Snapshot after Restore succeeded but Resume later failed, to
	// return the exact restored compute to a recorded cold state; the same identity and checkpoint
	// rules apply.
	Snapshot(ctx context.Context, in Incarnation, kind SnapshotKind) (SnapshotRef, error)

	// Restore brings an incarnation back from a snapshot and returns a nonempty ID.
	// Sub-second on memory-capable backends; a filesystem-only backend restores the workspace
	// and relies on the host replaying the event log.
	Restore(ctx context.Context, ref SnapshotRef) (Incarnation, error)

	// Fork creates a child incarnation. A backend with MemorySnapshot clones ref's captured state so
	// the child continues from the parent's RAM; a filesystem-only backend returns a fresh incarnation
	// and relies on the host replaying the child's copied log prefix. On failure, implementations
	// must attempt best-effort rollback of resources they can prove they created and can safely
	// release. An uncertain create or release stays unresolved; do not release a dependency while
	// a borrower may remain.
	// A backend that finds ref no longer held by the parent returns an error wrapping
	// ErrSnapshotSuperseded. A busy refusal can use ForkBusyNoEffect only if the implementation
	// attempted no child resource mutation. The host records the returned ComputeInstance on the
	// child's FORK marker, and compares the child's compute with it until its first turn records one.
	Fork(ctx context.Context, ref SnapshotRef, opts ForkOpts) (Incarnation, error)

	// Stop is destructive teardown: it destroys the incarnation and frees its dedicated compute.
	// Callers must not assume a captured SnapshotRef remains restorable after Stop.
	Stop(ctx context.Context, in Incarnation) error

	// Status reports the incarnation's compute-lifecycle state.
	Status(ctx context.Context, in Incarnation) (ComputeState, error)

	// Capabilities reports what this backend supports.
	Capabilities() RuntimeCapabilities
}

// InstanceRestorer is an optional extension of Runtime for a backend that sets
// Incarnation.ComputeInstance. RestoreInstance is Restore with a way to read the compute instance the
// journal last recorded for the session's harness, so the backend can distinguish that instance from
// a replacement before reattaching, and classify permanent loss after a failed restore. recorded
// returns "" when no instance is recorded. The backend may call it during admission and again after
// a failed restore; each call must read current journal state, so another host's intervening turn is
// seen. A read failure can refuse admission before any resume. A backend reports ErrMemoryStateLost
// from RestoreInstance only when it can
// show the recorded instance gone or replaced or, with none recorded, finds an instance it cannot
// tell from a replacement, and otherwise returns the restore error: an instance that is still there
// may fail a restore for another reason. The host calls RestoreInstance in place of Restore when the
// backend implements it.
type InstanceRestorer interface {
	RestoreInstance(ctx context.Context, ref SnapshotRef, recorded func() (string, error)) (Incarnation, error)
}

// CleanupRuntime optionally opts a Runtime into durable session release. This contract is
// only safe for backends with NO dedicated per-session resources.
// Identity-bearing resource cleanup requires a separate, stronger ownership contract; it must
// never be retrofitted by calling a destructive name-only Stop.
//
// CleanupKey identifies the backend configuration across host restarts, not a harness alias.
// Equal keys must mean interchangeable release behavior, including across local harnesses.
// ReleaseSession is idempotent and safe even when an allocation response was never confirmed;
// it must not stop a shared harness server or close a shared connection.
type CleanupRuntime interface {
	CleanupKey() string
	ReleaseSession(ctx context.Context, sessionUID string) error
}

// CleanupOperation names a runtime effect whose owned resources placement records before I/O.
type CleanupOperation string

const (
	CleanupCreate  CleanupOperation = "create"
	CleanupRestore CleanupOperation = "restore"
	CleanupFork    CleanupOperation = "fork"
)

// ErrCleanupResource classifies invalid resource plans or ownership evidence. Messages intentionally
// omit references and provider payloads, since RPC errors can carry this text outside authorization.
var ErrCleanupResource = errors.New("cleanup resource: invalid")

// CleanupResource is provider-opaque ownership evidence. Reference names one planned resource;
// UID becomes required only after the backend proves it owns that exact resource. Borrower names at
// most one other resource in the complete plan that must be released before this resource.
type CleanupResource struct {
	Reference string
	UID       string
	Borrower  string
}

// ValidateCleanupPlan validates UID-empty targets and complete borrower closure before runtime I/O.
func ValidateCleanupPlan(resources []CleanupResource) error {
	refs := make(map[string]CleanupResource, len(resources))
	for _, resource := range resources {
		if resource.Reference == "" || resource.UID != "" {
			return ErrCleanupResource
		}
		if _, exists := refs[resource.Reference]; exists {
			return ErrCleanupResource
		}
		if resource.Borrower == resource.Reference {
			return ErrCleanupResource
		}
		refs[resource.Reference] = resource
	}
	for _, resource := range resources {
		if resource.Borrower != "" {
			if _, exists := refs[resource.Borrower]; !exists {
				return ErrCleanupResource
			}
		}
	}
	state := make(map[string]uint8, len(resources))
	var visit func(string) bool
	visit = func(ref string) bool {
		switch state[ref] {
		case 1:
			return true
		case 2:
			return false
		}
		state[ref] = 1
		if next := refs[ref].Borrower; next != "" && visit(next) {
			return true
		}
		state[ref] = 2
		return false
	}
	for ref := range refs {
		if visit(ref) {
			return ErrCleanupResource
		}
	}
	return nil
}

// CleanupEvidence is immutable ownership evidence returned alongside an incarnation or error. Its
// unexported storage means ordinary Incarnation copies cannot mutate the evidence in place.
type CleanupEvidence struct {
	resources []CleanupResource
}

// NewCleanupEvidence validates partial ownership evidence. A borrower may name a resource omitted
// from partial evidence because the complete plan is durable before the runtime call.
func NewCleanupEvidence(resources []CleanupResource) (CleanupEvidence, error) {
	seen := make(map[string]struct{}, len(resources))
	for _, resource := range resources {
		if resource.Reference == "" || resource.UID == "" || resource.Borrower == resource.Reference {
			return CleanupEvidence{}, ErrCleanupResource
		}
		if _, exists := seen[resource.Reference]; exists {
			return CleanupEvidence{}, ErrCleanupResource
		}
		seen[resource.Reference] = struct{}{}
	}
	return CleanupEvidence{resources: append([]CleanupResource(nil), resources...)}, nil
}

// Resources returns a defensive copy of the observed ownership evidence.
func (e CleanupEvidence) Resources() []CleanupResource {
	return append([]CleanupResource(nil), e.resources...)
}

// ResourceCleanupRuntime opts a backend with dedicated resources into identity-bearing cleanup
// records. CleanupKey identifies the control-plane configuration; CleanupResources returns the
// complete, UID-empty plan before I/O.
type ResourceCleanupRuntime interface {
	CleanupKey() string
	CleanupResources(CleanupOperation, string) []CleanupResource
}

// ResourceReleaseRuntime optionally releases one resource from a cleanup plan by exact provider
// UID. The caller establishes ownership and honors borrower ordering. Nil acknowledges deletion
// or authoritative absence on that exact request. Other results leave the resource unresolved;
// implementations must never fall back to a name-only mutation.
type ResourceReleaseRuntime interface {
	ResourceCleanupRuntime
	ReleaseResource(ctx context.Context, cleanupKey string, resource CleanupResource) error
}

// SnapshotKind selects local (warm/pause) vs external (cold/suspend) storage.
type SnapshotKind string

const (
	// SnapshotLocal keeps the captured state warm and node-resident.
	SnapshotLocal SnapshotKind = "LOCAL"
	// SnapshotExternal transitions to cold, releasing dedicated compute while retaining restore state.
	SnapshotExternal SnapshotKind = "EXTERNAL"
)

// SnapshotRef points at a captured incarnation state. This Go SPI type is the canonical, WIRED
// representation: Runtime backends produce/consume it, and the durable log carries it inline on the
// SUSPEND Lifecycle event (api.Lifecycle.Snapshot -> proto Lifecycle.snapshot_* fields). For a
// REQUIRES_MEMORY_SNAPSHOT backend that can retain captures, ExternalURI or another field must
// stably identify the exact immutable capture generation; distinct captures cannot reuse that
// identity, because RecordedCheckpoint quarantine compares these refs. The proto
// message agentsessions.v1.SnapshotRef (session.proto, used by ComputeRef) is a SEPARATE, not-yet-
// wired session-status shape — see its TODO. Unlike that oneof, this holds both Local and ExternalURI
// (a substrate ref sets both).
type SnapshotRef struct {
	Local       string // node/handle-local ref, or (filesystem-only) the session handle to replay
	ExternalURI string // external blob (cold/suspend)
	Memory      bool   // RAM/process captured? kata/clh: true, pod: false
	Sealed      bool   // encrypted + attested (confidential)
}

// Incarnation is a live compute instance of a session (a sandbox).
type Incarnation struct {
	ID         string
	Worker     string // pod/worker id
	Address    string // where the harness server listens, or the ingress that routes to it
	Runtime    string // "pod" | "kata" | "clh" | "substrate"
	FenceToken int64  // monotonic; the log rejects appends from a superseded incarnation
	// CallMetadata is request metadata the host must attach to every call it makes to the harness at
	// Address. A backend whose harness sits behind a shared ingress uses it to name the target
	// sandbox (substrate: ate-target-actor); a backend that hands out a direct address leaves it
	// empty. It is routing, not authentication: nothing here proves the caller's identity.
	CallMetadata map[string]string
	// ComputeInstance is an opaque identity of the compute instance behind ID that differs between two
	// instances reusing one ID (substrate: the actor's server-assigned UID, while ID is the actor
	// name). A backend sets it only when the harness keeps its state in that instance's memory
	// (REQUIRES_MEMORY_SNAPSHOT). The host records it in the turn's EXECUTION_START and refuses a turn
	// or a Resume placed on an instance other than the latest one the journal recorded for that
	// harness since the session's FORK marker, or the clone that marker recorded from Fork's
	// incarnation (ErrMemoryStateLost): a replacement holds none of the state. Suspend and a stateful
	// fork pass that recorded instance to Snapshot, which refuses another one.
	// Empty records nothing and skips the check.
	ComputeInstance string
	// Cleanup is provider-opaque ownership evidence. It is separate from routing fields and
	// ComputeInstance, which identifies memory continuity rather than all dedicated compute. A
	// backend may return it with an error after a control-plane effect succeeded.
	Cleanup CleanupEvidence
	// RecordedCheckpoint, on the Incarnation passed to Snapshot, is the checkpoint the session's
	// journal last recorded for the session (see SessionSpec.RecordedCheckpoint); the zero value
	// means none. Suspend and a stateful fork set it. For a REQUIRES_MEMORY_SNAPSHOT checkpoint, a
	// backend whose compute can hold a snapshot the journal never recorded (substrate: a capture a
	// memory-tier Snapshot refused) preserves a more specific ErrComputeBusy refusal and first refuses
	// permanent loss evidence with ErrMemoryStateLost. Otherwise, an otherwise-placeable suspended
	// incarnation whose newest capture is still uploading is ErrCheckpointPending before capturing.
	// Once the upload settles, compute that holds another checkpoint is ErrMemoryStateLost before
	// capturing: capturing it again would record state that is not the session's. Create, Restore and
	// Fork leave it empty.
	RecordedCheckpoint SnapshotRef
}

// SessionSpec is what a Runtime needs to create an incarnation.
type SessionSpec struct {
	SessionUID string
	Image      string
	Harness    string
	Identity   IdentityRef
	// StartedTurns counts the turns the session's journal records as started (an EXECUTION_START) on
	// the harness being placed, whether they completed, failed or were interrupted: any of them may
	// have changed that harness's in-memory state. For a forked child it counts the turns of the copied
	// prefix that ran on this harness. A turn another harness ran (an ExecRequest.harness override) is
	// not counted, since it left no state in this harness's compute; a turn the host cannot attribute
	// (no recorded harness name, or a name it does not serve) is.
	//
	// A backend uses it to refuse creating fresh compute for a REQUIRES_MEMORY_SNAPSHOT session that
	// already has state only its old compute held (ErrMemoryStateLost). It is a function rather than a
	// number so that the backend counts only after it has seen the compute is missing: a turn is
	// journaled before it runs, so every turn that ran on the lost compute is then visible, including
	// one another host sharing the journal recorded while this call was being placed. A backend that
	// does not need it does not call it. Nil declares a session with no started turns on this harness.
	StartedTurns func() (int, error)
	// RecordedCheckpoint reads the checkpoint the session's journal last recorded for this session:
	// the SnapshotRef of its latest SUSPEND whose Local names the session, or a zero SnapshotRef
	// (ExternalURI "") when there is none, as for a session never suspended or a fork child before
	// its first Suspend (a parent's SUSPEND in a child's copied prefix is not the child's).
	//
	// For a REQUIRES_MEMORY_SNAPSHOT session, a backend whose compute can hold a snapshot the journal
	// never recorded (substrate: a capture a memory-tier Snapshot refused stays on the actor) must
	// preserve a more specific ErrComputeBusy refusal and first refuse permanent loss evidence with
	// ErrMemoryStateLost. Otherwise, an otherwise-placeable suspended incarnation whose newest
	// capture is still uploading is ErrCheckpointPending before attaching to, resuming or snapshotting
	// it. Once the upload settles, it compares the recorded checkpoint with the one the existing
	// compute holds, and again with compute a resume reports before handing it out; another checkpoint
	// is ErrMemoryStateLost. Like StartedTurns it is a function, so the backend reads the journal only
	// after it has read the compute, and sees a SUSPEND another host recorded in between. A backend
	// that does not need it does not call it. Nil declares no recorded checkpoint.
	RecordedCheckpoint func() (SnapshotRef, error)
	// resource requests, env, mounts elided for v0
}

// ForkOpts parameterizes a fork.
type ForkOpts struct {
	ChildSessionUID string
	// No copy-on-write knob: every backend reports CoWFork=false today (substrate clones via a full
	// snapshot restore), and if that changes it is likely a property of how restores work rather than
	// a per-call request. Read RuntimeCapabilities.CoWFork for what a backend can actually do.
}

// RuntimeCapabilities is what a backend can do. The host matches these against a
// harness's Capabilities before scheduling.
type RuntimeCapabilities struct {
	MemorySnapshot bool // can capture/restore RAM+process (pod: false, kata/clh: true)
	CoWFork        bool // copy-on-write fork
	Attest         bool // attestation on restore (confidential)
	GPUState       bool // accelerator state capture
}

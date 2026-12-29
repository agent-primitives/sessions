// Package placement wires the Sessions layer to the Runtime compute SPI. The Placer owns the
// incarnation lifecycle for a session: it drives Runtime.Create, mints the fence from the log (the
// single fence authority), stamps it on the incarnation, and binds a controller to that fence. Keeping
// this seam out of session.Service keeps the gRPC layer thin and the SPI logic unit-testable, and lets
// cmd/agentnode reuse it.
package placement

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net"
	"reflect"
	"slices"
	"strings"
	"sync"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"

	"github.com/agent-primitives/sessions/api"
	v1 "github.com/agent-primitives/sessions/api/genpb"
	"github.com/agent-primitives/sessions/controller"
	"github.com/agent-primitives/sessions/eventlog"
	"github.com/agent-primitives/sessions/harnesswire"
	"github.com/agent-primitives/sessions/internal/computestate"
	"github.com/agent-primitives/sessions/observability"
)

// ErrUnplaceable is returned when a harness requires a capability the chosen backend cannot provide
// (e.g. REQUIRES_MEMORY_SNAPSHOT on a filesystem-only pod). The gate runs BEFORE Create, so an
// unplaceable harness never provisions compute or writes to the log; for a LiveDescriber backend it
// runs again on the turn's own connection, still before anything is written to the log.
// session.Service surfaces it as codes.FailedPrecondition.
var ErrUnplaceable = errors.New("placement: harness cannot be placed on this runtime")

// ErrSessionBusy is returned when Exec, Suspend, Resume, Fork, or a guarded callback overlaps
// another operation on the same session through this Placer or its Registry.
// No compute or journal transition is attempted;
// session.Service surfaces it as codes.Aborted, independently of any backend transport status.
var ErrSessionBusy = errors.New("placement: another operation is in progress for this session")

// ErrDescriptorMismatch is returned when the harness reports a descriptor id other than the one the
// Placer expects (WithDescriptorID): the address reaches a different harness than the one that was
// configured. Like ErrUnplaceable it is raised by the admission check, before any compute is
// provisioned or anything is written to the log, including a memory-capable Suspend, and again on
// the turn's own connection for a LiveDescriber backend. session.Service surfaces it as
// codes.FailedPrecondition.
var ErrDescriptorMismatch = errors.New("placement: harness is not the expected one")

// ErrHarnessUnavailable is returned when the harness could not be reached to describe itself during
// admission (including memory-capable Suspend), the controller's connected-harness identity check,
// or Connect preparation before a new execution. None runs the harness or appends execution records;
// the connected checks may follow compute allocation and fence minting.
// session.Service surfaces it as codes.Unavailable. If the caller's own deadline or cancellation
// ended the check, it is ErrAdmissionInterrupted instead: the same expired call cannot succeed.
var ErrHarnessUnavailable = errors.New("placement: harness unavailable")

// AdmissionKind is the host-owned classification of a harness descriptor admission failure.
type AdmissionKind uint8

const (
	AdmissionUnknown AdmissionKind = iota
	AdmissionInterrupted
	AdmissionUnavailable
	AdmissionDescriptorMismatch
	AdmissionInvalidHarnessClass
	AdmissionUnplaceable
)

// admissionError marks a failure returned by the harness descriptor admission boundary. It is
// private so an external Runtime cannot forge the host-owned category. The cause remains available
// through errors.Is/errors.As and AdmissionFailure.
type admissionError struct {
	kind  AdmissionKind
	cause error
}

func (e *admissionError) Error() string { return e.cause.Error() }
func (e *admissionError) Unwrap() error { return e.cause }

// AdmissionFailure returns the host-owned admission category and underlying cause when err contains
// a marker created by placement's descriptor gate. External packages cannot construct that marker.
func AdmissionFailure(err error) (AdmissionKind, error, bool) {
	switch e := err.(type) {
	case *admissionError:
		return e.kind, e.cause, true
	case interface{ Unwrap() error }:
		if admission, ok := e.Unwrap().(*admissionError); ok {
			return admission.kind, admission.cause, true
		}
	}
	return AdmissionUnknown, nil, false
}

// describeTimeout bounds how long admission waits for a harness to describe itself. Describe is a
// small unary call that every harness answers without doing any work, so a harness that has not
// answered in this long is treated as unavailable rather than left to hold the call.
var describeTimeout = 10 * time.Second

// ErrAdmissionInterrupted is returned when the caller's own deadline or cancellation ends an
// admission or registration check, compute allocation/start, or public Suspend/Fork runtime
// operation at the boundary that reports its failure. It also wraps the context's error, so
// errors.Is reports context.DeadlineExceeded or context.Canceled.
// session.Service surfaces it as codes.DeadlineExceeded or codes.Canceled. It is not inferred later
// from the caller context for a journal, confirmation or cleanup failure, and an interruption during
// Run does not wrap it.
var ErrAdmissionInterrupted = errors.New("placement: admission interrupted")

// ErrStatefulOverride is the memory-tier override rule: a turn on a harness other than the
// session's own (an ExecRequest.harness override, or a recovery of a turn recorded on one; see
// WithOverride) is refused when either harness is REQUIRES_MEMORY_SNAPSHOT. Suspend and Fork follow
// the session's own harness, so they would neither checkpoint nor clone the state a memory-tier
// override leaves in RAM; and a memory-tier session's RAM would miss the override's turn while an
// approval park of the override reported the whole session cold. The Placer checks the override's
// half on the descriptor it admits, before any compute is provisioned or anything is written to the
// log, and again on the turn's own connection for a LiveDescriber backend; session.Service checks
// the session harness's half before routing. Both surface as codes.FailedPrecondition.
var ErrStatefulOverride = errors.New("placement: a per-turn harness override cannot involve a REQUIRES_MEMORY_SNAPSHOT harness")

// Backend is the compute Runtime the Placer drives. It exposes the harness DESCRIPTOR so the Placer
// can gate CanPlace before Create (placement must not provision compute to learn a harness's needs);
// the harness itself is reached by dialing Incarnation.Address with Incarnation.CallMetadata on every
// call (Harness.Connect) — the one dial path both runtime/local and substrate use. runtime/local
// satisfies this.
type Backend interface {
	api.Runtime
	Describe(ctx context.Context) (api.Descriptor, error)
}

// LiveDescriber is implemented by a Backend whose Describe asks whichever harness is answering at an
// address, rather than returning a declaration fixed when the backend was built (runtime/remote).
//
// The Placer runs a turn over its own connection to Incarnation.Address, and that connection can
// reach a different process than the one Describe asked: another replica behind a load balancer or
// a Kubernetes Service, or a harness restarted in between. When DescribesLiveHarness reports true,
// the Placer therefore asks again on the connection that will run the turn and applies the same
// CanPlace gate before writing records. Exec and unchecked Resume do this before minting a fence;
// cursor-checked Resume has minted an early fence and retakes its writer fence after this gate.
// This narrows the window but does not close it; see recheck for the limit.
//
// A backend that reports true must provision nothing in Create and Restore: a refusal by the second
// check only closes the dial and never calls Stop, so anything provisioned would leak.
type LiveDescriber interface {
	DescribesLiveHarness() bool
}

// Placer owns the incarnation lifecycle: Create the compute, mint+bind the fence, drive the controller.
type Placer struct {
	backend      Backend
	model        controller.ModelFunc
	modelPolicy  *api.ModelPolicy
	policyCheck  sync.Once
	policyError  error
	stream       controller.StreamFunc
	tool         controller.ToolFunc
	toolPolicy   controller.ToolPolicyFunc
	durableDedup func(tool string) bool
	dial         Dialer
	logger       *slog.Logger
	descriptorID string

	// Private for a standalone Placer; NewRegistry and Registry.Add wire the Registry's shared
	// guard before use.
	guard *sessionGuard

	// sessions tracks checkpoints per session UID. New gives each Placer its own; NewRegistry
	// replaces it with one set shared by every Placer it routes to, so a stateful fork's checkpoint
	// taken through one harness's Placer also covers a turn another Placer runs on the same session
	// (ExecRequest.harness can differ from the session's default).
	sessions *sessionSet

	// registry is the Registry this Placer was given to, or nil for a standalone Placer. It is set
	// before the Placer is in use (NewRegistry, Registry.Add) and never changes, so Exec can resolve a
	// recorded harness name to the Placer that ran it.
	registry *Registry
}

// sessionSet is the per-session state a checkpoint coordinates on. It is keyed by session UID
// alone, so Placers that share one see each other's checkpoints.
type sessionSet struct {
	mu sync.Mutex
	// checkpoints holds session UIDs fenced by a stateful Fork, Suspend or approval decision.
	// While a session is in it, no harness connection can be opened for the session and no
	// other operation can acquire its checkpoint mark.
	checkpoints map[string]struct{}
	// shared is set when a Registry owns the set, so a Placer cannot join two registries' sets.
	shared bool
}

// busy reports whether any session has a checkpoint in progress.
func (s *sessionSet) busy() bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	return len(s.checkpoints) > 0
}

// Dialer opens a Harness.Connect client to the harness an incarnation names and returns a closer for
// the connection. runtime/local passes a unix-socket address (unix://…); substrate passes the
// atenet-router's host:port, dialed over h2c, plus CallMetadata naming the actor, which the client
// must attach to every call. The default dialer handles both forms; WithDialer overrides it (tests).
// The closer may be called while PrepareRun or Run is blocked; it must interrupt the transport and
// return promptly rather than wait for that call to finish. This is the one transport seam the
// harness rides unchanged.
type Dialer func(inc api.Incarnation) (api.Harness, func() error, error)

// Option configures a Placer.
type Option func(*Placer)

// WithDialer overrides how the Placer reaches a harness (default: unix-socket dial for runtime/local).
func WithDialer(d Dialer) Option { return func(p *Placer) { p.dial = d } }

// ExecOption configures a single execution.
type ExecOption func(*execConfig)

type execConfig struct {
	sessionModel  *string
	harness       string
	observer      controller.Observer
	config        []byte
	resumeFromSeq int64
	deadline      time.Time
	override      bool
}

// WithHarness records the resolved registry name for this execution. Without a name, the
// controller uses the connected harness's descriptor ID. Names are per-call so registry aliases
// can share a Placer without changing one another's identity.
func WithHarness(name string) ExecOption {
	return func(c *execConfig) { c.harness = name }
}

// WithOverride marks the execution as running on a harness other than the session's own (an
// ExecRequest.harness override). The Placer then refuses a REQUIRES_MEMORY_SNAPSHOT harness with
// ErrStatefulOverride before it provisions anything: Suspend and Fork route by the session's own
// harness and would leave the state this turn builds unsnapshotted and uncloned.
func WithOverride() ExecOption {
	return func(c *execConfig) { c.override = true }
}

// ResumeOption configures one recovery attempt.
type ResumeOption func(*resumeConfig)

type resumeConfig struct {
	journal         *controller.ResumeJournal
	harness         string
	observer        controller.Observer
	expectedLastSeq *int64
	// override is set when the pending turn was recorded on a harness other than the session's
	// own; see WithOverride.
	override bool
}

// WithResumeObserver reports newly committed recovery records and streaming chunks, including
// SUSPEND on a second approval park or after a failed restored Resume is reconciled. It does not
// re-emit previously recorded effects.
func WithResumeObserver(o controller.Observer) ResumeOption {
	return func(c *resumeConfig) { c.observer = o }
}

// WithResumeHarness identifies the registry entry selected for this recovery attempt. The
// controller checks it against the pending invocation before running the harness.
func WithResumeHarness(name string) ResumeOption {
	return func(c *resumeConfig) { c.harness = name }
}

// WithObserver relays a turn's records and streaming chunks as they happen, instead of leaving the
// caller to re-read the log once the turn is over.
func WithObserver(o controller.Observer) ExecOption {
	return func(c *execConfig) { c.observer = o }
}

// WithStart carries the caller's opaque per-execution config and resume cursor to the harness.
func WithStart(config []byte, resumeFromSeq int64) ExecOption {
	return func(c *execConfig) {
		c.config = config
		c.resumeFromSeq = resumeFromSeq
	}
}

// WithDeadline bounds the execution. It applies to the whole turn, including the model call, which
// is what makes it enforceable at all: the host owns that call, so cancelling the turn cancels the
// request in flight rather than leaving it to finish unobserved.
func WithDeadline(t time.Time) ExecOption {
	return func(c *execConfig) { c.deadline = t }
}

// controllerOpts is the shared controller configuration, so the exec and resume paths cannot drift
// apart on fencing, logging, or which model and tool executor they drive.
func (p *Placer) controllerOpts(fence int64, sessionUID string, observer controller.Observer) []controller.Option {
	opts := []controller.Option{
		controller.WithFence(fence),
		controller.WithLogger(p.logger),
		controller.WithSessionUID(sessionUID),
		controller.WithObserver(observer),
	}
	if p.stream != nil {
		opts = append(opts, controller.WithStreamingModel(p.stream))
	}
	if p.tool != nil {
		opts = append(opts, controller.WithToolExecutor(p.tool))
	}
	if p.durableDedup != nil {
		opts = append(opts, controller.WithDurableDedup(p.durableDedup))
	}
	if p.toolPolicy != nil {
		opts = append(opts, controller.WithToolPolicy(p.toolPolicy))
	}
	return opts
}

// computeInstance binds the controller to the compute instance inc was placed on, attributing a
// recorded turn to this Placer as startedTurns does (ranHere), so the controller refuses compute that
// replaced the instance this harness's earlier turns ran on, or the clone a fork child's FORK
// marker recorded.
func (p *Placer) computeInstance(inc api.Incarnation) controller.Option {
	return controller.WithComputeInstance(inc.ComputeInstance, p.ranHere)
}

// WithStreamingModel supplies a model that reports partial output, which the controller relays as
// ephemeral deltas. Without it a turn still runs; the caller just sees the finalized output only.
func WithStreamingModel(fn controller.StreamFunc) Option { return func(p *Placer) { p.stream = fn } }

// WithToolExecutor supplies the host executor for controller-mediated tools in Exec and Resume.
// It receives the session UID bound by the Placer. Without one, tool calls fail closed. The host
// owns session-scoped authorization and durable deduplication by session UID plus idempotency key.
// Resume re-drives an interrupted call only for tools declared with WithDurableDedup.
func WithToolExecutor(fn controller.ToolFunc) Option { return func(p *Placer) { p.tool = fn } }

// WithToolPolicy installs a pre-dispatch tool policy hook for Exec and Resume, as
// controller.WithToolPolicy. Without it, the executor is called as before.
func WithToolPolicy(fn controller.ToolPolicyFunc) Option {
	return func(p *Placer) { p.toolPolicy = fn }
}

// WithDurableDedup declares which tools the WithToolExecutor executor durably deduplicates, as
// controller.WithDurableDedup. Without it, Resume refuses a trailing call that is not
// approval-gated and has no recorded result with controller.ErrUnansweredToolCall rather than
// re-running it.
func WithDurableDedup(declared func(tool string) bool) Option {
	return func(p *Placer) { p.durableDedup = declared }
}

// WithLogger enables structured operational logs. Message contents and fence tokens are never logged.
func WithLogger(logger *slog.Logger) Option { return func(p *Placer) { p.logger = logger } }

// WithDescriptorID makes the Placer refuse a harness whose Describe reports a HarnessDescriptor.id
// other than id, with ErrDescriptorMismatch, wherever it applies the CanPlace gate: Exec, Resume,
// memory-capable Suspend and Fork, and the turn's own connection for a LiveDescriber backend. Empty,
// the default, means the id is not checked.
//
// The id is what the harness reports about itself, so the check catches an address that reaches the
// wrong harness, not a harness that lies about what it is. It is not authentication.
func WithDescriptorID(id string) Option { return func(p *Placer) { p.descriptorID = id } }

// DescriptorID returns the id set with WithDescriptorID, or "" when the Placer does not check it.
func (p *Placer) DescriptorID() string { return p.descriptorID }

// New builds a Placer over a compute backend and the live model.
func New(backend Backend, model controller.ModelFunc, opts ...Option) *Placer {
	p := &Placer{
		backend:  backend,
		model:    model,
		dial:     DefaultDial,
		logger:   slog.New(slog.DiscardHandler),
		guard:    new(sessionGuard),
		sessions: &sessionSet{},
	}
	for _, o := range opts {
		o(p)
	}
	if p.logger == nil {
		p.logger = slog.New(slog.DiscardHandler)
	}
	return p
}

// trySessionLock serializes mutations through their compute and journal transitions.
// Refuse overlap rather than queueing a request whose cursor may be stale by the time it runs.
func (p *Placer) trySessionLock(sessionUID string) (func(), error) {
	return p.guard.tryLock(sessionUID)
}

// RuntimeCapabilities reports the backend's compute capabilities without contacting the harness.
func (p *Placer) RuntimeCapabilities() api.RuntimeCapabilities {
	return p.backend.Capabilities()
}

// Describe asks the placed harness for its descriptor, the same call Exec gates placement on. It
// provisions nothing.
func (p *Placer) Describe(ctx context.Context) (api.Descriptor, error) {
	return p.backend.Describe(ctx)
}

// Exec rejects an owned unreceipted approval before runtime admission; otherwise it creates an
// incarnation and drives the harness under a log-minted fence stamped on the returned incarnation.
// A new approval gate closes the dial, snapshots and commits SUSPEND under that same fence before
// returning *api.ApprovalParkedError. Handoff failures return the actual operational cause. A
// failure after Create returned compute that is then left running, not released, wraps that cause
// in *ComputeLeftRunningError (RT-7).
func (p *Placer) Exec(ctx context.Context, log eventlog.Store, sessionUID string, inputs []api.Message, expectedLastSeq int64, opts ...ExecOption) (inc api.Incarnation, err error) {
	var cfg execConfig
	for _, o := range opts {
		o(&cfg)
	}
	if !cfg.deadline.IsZero() {
		var cancel context.CancelFunc
		ctx, cancel = context.WithDeadline(ctx, cfg.deadline)
		defer cancel()
	}
	ctx = observability.EnsureRequestID(ctx)
	ctx, finish := observability.BeginDebug(ctx, p.logger, "placement", "exec",
		"session_uid", sessionUID,
		"expected_last_seq", expectedLastSeq,
		"input_count", len(inputs),
	)
	defer func() {
		finish(err, "error_kind", placementErrorKind(err), "incarnation_id", inc.ID, "runtime", inc.Runtime)
	}()

	release, err := p.trySessionLock(sessionUID)
	if err != nil {
		return api.Incarnation{}, err
	}
	defer release()

	if err := eventlog.CheckWritable(log); err != nil {
		return api.Incarnation{}, err
	}
	state, err := controller.InspectApproval(log, 0)
	if err != nil {
		return api.Incarnation{}, err
	}
	if state != nil && !state.Inherited && state.Receipt == nil {
		return api.Incarnation{}, controller.ErrApprovalBlocked
	}
	desc, err := p.admit(ctx, sessionUID)
	if err != nil {
		return api.Incarnation{}, err
	}
	if err := refuseStatefulOverride(desc, cfg.override); err != nil {
		return api.Incarnation{}, err
	}
	if cfg.sessionModel != nil && p.modelPolicy != nil {
		if _, _, err := p.ResolveModel(*cfg.sessionModel); err != nil {
			return api.Incarnation{}, err
		}
		if err := p.modelPolicy.ValidateDescriptor(desc); err != nil {
			return api.Incarnation{}, err
		}
	}

	// Refuse before provisioning: on substrate, Create on an actor a stateful fork is checkpointing
	// would either fail or wake it. openHarness re-checks atomically; this only saves the round trip.
	if err = p.refuseDuringCheckpoint(sessionUID); err != nil {
		return api.Incarnation{}, err
	}
	// Refuse a known-stale cursor before waking compute, as Resume does. This is not the writer
	// check: the controller's EXECUTION_START append still compares the cursor against the head.
	headBefore, err := log.Head()
	if err != nil {
		return api.Incarnation{}, err
	}
	if err := checkCursor(headBefore, expectedLastSeq); err != nil {
		return api.Incarnation{}, err
	}
	// The backend needs the started-turn count to tell a new session from one whose compute is gone:
	// a memory-tier harness can be cold-started only for the former (api.ErrMemoryStateLost). Only
	// turns this Placer ran count: a turn ExecRequest.harness sent to another harness left no state in
	// this one's compute. The backend counts when it has seen the compute is missing, not here, so a
	// turn another host journals in between is not missed (see api.SessionSpec.StartedTurns).
	// It also reads the checkpoint the journal last recorded, after it has read the compute, so a
	// memory-tier backend can refuse compute holding a snapshot the journal never recorded.
	spec := &api.SessionSpec{SessionUID: sessionUID, StartedTurns: func() (int, error) {
		return p.startedTurns(log)
	}, RecordedCheckpoint: func() (api.SnapshotRef, error) {
		recs, err := log.Read(1)
		if err != nil {
			return api.SnapshotRef{}, fmt.Errorf("placement: read session journal: %w", err)
		}
		return recordedCheckpoint(recs, sessionUID), nil
	}}
	guard := &computeGuard{p: p, log: log, sessionUID: sessionUID, headBefore: headBefore, override: cfg.override}
	defer guard.settle(ctx, &err)
	callCtx, createFinished := observability.BeginDebug(ctx, p.logger, "placement", "create_compute",
		"session_uid", sessionUID)
	inc, err = p.allocate(callCtx, log, sessionUID, "create", func() (api.Incarnation, error) {
		in, err := p.backend.Create(callCtx, spec)
		if err == nil {
			guard.arm(in)
		}
		return in, err
	}, nil)
	if err != nil {
		createFinished(err, "error_kind", "runtime_create_failed")
		return inc, err
	}
	createFinished(nil, "incarnation_id", inc.ID, "runtime", inc.Runtime)

	_, dialFinished := observability.BeginDebug(ctx, p.logger, "placement", "dial_harness",
		"session_uid", sessionUID,
		"incarnation_id", inc.ID,
		"runtime", inc.Runtime,
		"transport", addressTransport(inc.Address),
	)
	operationCtx := ctx
	ctx, live, err := p.openHarness(ctx, sessionUID, inc)
	if err != nil {
		dialFinished(err, "error_kind", "harness_dial_failed")
		return inc, err
	}
	dialFinished(nil)
	defer func() {
		// Ordinary cleanup logs close failures without replacing the turn outcome.
		_ = p.releaseHarness(ctx, sessionUID, inc.ID, live)
	}()
	har := live.harness
	closeInvocation := func() error {
		if err := ctx.Err(); err != nil {
			return err
		}
		return p.releaseHarness(ctx, sessionUID, inc.ID, live)
	}
	if err := p.recheck(ctx, sessionUID, har, cfg.override); err != nil {
		return inc, err
	}

	_, fenceFinished := observability.BeginDebug(ctx, p.logger, "placement", "mint_fence", "session_uid", sessionUID)
	fence, err := log.NewFence()
	if err != nil {
		fenceFinished(err, "error_kind", "new_fence_failed")
		return inc, err
	}
	fenceFinished(nil)
	inc.FenceToken = fence // Placer-owned: the incarnation carries the token Suspend/Resume will need
	if err := ctx.Err(); err != nil {
		return inc, allocationStartError(operationCtx, err)
	}
	copts := append(p.controllerOpts(fence, sessionUID, cfg.observer),
		controller.WithStart(cfg.config, cfg.resumeFromSeq),
		controller.WithHarness(cfg.harness),
		p.computeInstance(inc))
	if cfg.sessionModel != nil && p.modelPolicy != nil {
		copts = append(copts, controller.WithModelPolicy(*p.modelPolicy), controller.WithModelDefault(*cfg.sessionModel))
	}
	c, err := controller.New(log, p.model, copts...)
	if err != nil {
		return inc, err
	}
	if err := c.Exec(ctx, har, inputs, expectedLastSeq); err != nil {
		var park *api.ApprovalParkedError
		if errors.As(err, &park) && api.IsParkUnwind(err, park.Ref) {
			// The park suspends or keeps the compute under the journal's approval gate.
			return inc, p.handoffPark(operationCtx, log, sessionUID, fence, park, closeInvocation, cfg.observer, guard)
		}
		return inc, controllerError(ctx, markControllerJournalVerificationFailure(c, err))
	}
	return inc, nil
}

// admit is the placement gate (honest degradation), shared by every path that drives a harness:
// Exec, Resume, memory-capable Suspend and Fork. It reads the harness descriptor and refuses a
// harness the backend cannot host BEFORE provisioning any compute or writing to the log, e.g. a
// REQUIRES_MEMORY_SNAPSHOT harness on a filesystem-only backend.
//
// It runs on every path, not once per session, because the descriptor is not guaranteed to be fixed:
// a backend that asks a live harness reports whatever harness is answering, and that can change
// between an interrupted turn and its Resume. Replaying into a harness the backend cannot host is the "resumed
// wrongly" case this gate exists to prevent.
func (p *Placer) admit(ctx context.Context, sessionUID string) (api.Descriptor, error) {
	desc, err := p.gate(ctx, sessionUID, "resolve_execution_path", p.backend.Describe)
	return desc, unwrapAdmissionError(err)
}

func (p *Placer) admitSuspend(ctx context.Context, sessionUID string) (api.Descriptor, error) {
	return p.gate(ctx, sessionUID, "resolve_execution_path", p.backend.Describe)
}

// recheck repeats the gate on the connection that will run the turn, for a backend whose descriptor
// comes from a live harness (see LiveDescriber). It runs after Create and the dial and before the
// Exec fence is minted, so a refusal still leaves nothing on the log. A cursor-checked Resume
// has already minted an early fence; it retakes/checks its writer fence after this gate.
// The backend's Create and Restore
// provision nothing for such a backend, so there is no compute to release either.
//
// The check has a known limit. Capabilities are checked with a Describe call before the turn's
// Connect stream is opened, and the answer is not bound to that stream: the harness protocol has no
// way to tie the two together. gRPC can close the connection and dial again between the two calls,
// and a proxy can route each call to a different backend, so if a different harness takes over the
// same address between Describe and Connect, the turn runs on it and this check does not detect
// it. Registering a harness by address therefore assumes the operator controls what serves that
// address; docs/security.md states the same limit.
//
// override repeats the ErrStatefulOverride check on the descriptor the connection reports.
func (p *Placer) recheck(ctx context.Context, sessionUID string, har api.Harness, override bool) error {
	if l, ok := p.backend.(LiveDescriber); !ok || !l.DescribesLiveHarness() {
		return nil
	}
	desc, err := p.gate(ctx, sessionUID, "verify_execution_harness", har.Describe)
	err = unwrapAdmissionError(err)
	if err == nil {
		err = refuseStatefulOverride(desc, override)
	}
	return err
}

func unwrapAdmissionError(err error) error {
	if admission, ok := err.(*admissionError); ok {
		return admission.cause
	}
	return err
}

// gate describes the harness with describe, refuses one that is not the expected harness
// (WithDescriptorID), and applies CanPlace, mapping a harness that cannot be described to
// ErrHarnessUnavailable or ErrAdmissionInterrupted.
func (p *Placer) gate(ctx context.Context, sessionUID, op string, describe func(context.Context) (api.Descriptor, error)) (desc api.Descriptor, err error) {
	ctx, resolveFinished := observability.BeginDebug(ctx, p.logger, "placement", op, "session_uid", sessionUID)
	// Bound the check on its own. A harness that accepts the connection and then never answers
	// Describe would otherwise hold a call with no deadline forever. WithTimeout keeps an earlier
	// caller deadline.
	dctx, cancel := context.WithTimeout(ctx, describeTimeout)
	defer cancel()
	desc, err = describe(dctx)
	if err != nil {
		kind := AdmissionUnknown
		switch c := status.Code(err); {
		case ctx.Err() != nil:
			kind = AdmissionInterrupted
		case dctx.Err() != nil || c == codes.Unavailable || c == codes.DeadlineExceeded:
			kind = AdmissionUnavailable
		}
		err = describeError(ctx, err, dctx.Err() != nil)
		resolveFinished(err, "error_kind", "describe_harness_failed")
		return api.Descriptor{}, &admissionError{kind: kind, cause: err}
	}
	// Identity before capabilities: a harness that is not the expected one is refused for that,
	// whatever it declares.
	if p.descriptorID != "" && desc.ID != p.descriptorID {
		err = fmt.Errorf("%w: expected descriptor id %q, the harness reports %q", ErrDescriptorMismatch, p.descriptorID, desc.ID)
		resolveFinished(err,
			"error_kind", "descriptor_mismatch",
			"decision", "refused",
			"harness_id", desc.ID,
			"expected_harness_id", p.descriptorID,
		)
		return api.Descriptor{}, &admissionError{kind: AdmissionDescriptorMismatch, cause: err}
	}
	if err = api.ValidateDescriptor(desc); err != nil {
		resolveFinished(err,
			"error_kind", "invalid_harness_class",
			"decision", "refused",
			"harness_id", desc.ID,
			"harness_class", desc.HarnessClass,
			"resumability", desc.Capabilities.Resumability,
		)
		return api.Descriptor{}, &admissionError{kind: AdmissionInvalidHarnessClass, cause: err}
	}
	if !controller.CanPlace(desc.Capabilities, p.backend.Capabilities()) {
		err = fmt.Errorf("%w: harness %q needs %s but the runtime provides MemorySnapshot=%v",
			ErrUnplaceable, desc.ID, desc.Capabilities.Resumability, p.backend.Capabilities().MemorySnapshot)
		resolveFinished(err,
			"error_kind", "unplaceable",
			"decision", "refused",
			"harness_id", desc.ID,
			"resumability", desc.Capabilities.Resumability,
			"runtime_memory_snapshot", p.backend.Capabilities().MemorySnapshot,
		)
		return api.Descriptor{}, &admissionError{kind: AdmissionUnplaceable, cause: err}
	}
	resolveFinished(nil,
		"decision", "accepted",
		"harness_id", desc.ID,
		"resumability", desc.Capabilities.Resumability,
		"runtime_memory_snapshot", p.backend.Capabilities().MemorySnapshot,
	)
	return desc, nil
}

// refuseStatefulOverride returns ErrStatefulOverride for a REQUIRES_MEMORY_SNAPSHOT harness that
// runs as an override of the session's own harness (see WithOverride).
func refuseStatefulOverride(desc api.Descriptor, override bool) error {
	if !override || desc.Capabilities.Resumability != api.ResumabilityRequiresMemorySnapshot {
		return nil
	}
	return fmt.Errorf("%w: harness %q is %s and the session's own harness is another one; Suspend and Fork follow the session's harness and would not checkpoint or clone this harness's state",
		ErrStatefulOverride, desc.ID, desc.Capabilities.Resumability)
}

// refuseOverrideRepair applies the override half of ErrStatefulOverride before an approval request
// is repaired onto a pending override turn, so a turn the rule refuses gets no new record. A
// runtime without memory snapshots cannot place a REQUIRES_MEMORY_SNAPSHOT harness, so its harness
// is not described and the repair proceeds without runtime IO, as before.
func (p *Placer) refuseOverrideRepair(ctx context.Context, sessionUID string, override bool) error {
	if !override || !p.backend.Capabilities().MemorySnapshot {
		return nil
	}
	desc, err := p.admit(ctx, sessionUID)
	if err != nil {
		return err
	}
	return refuseStatefulOverride(desc, override)
}

// controllerError maps only the controller's pre-execution Describe and Connect-preparation
// boundaries. Run, model and runtime errors with identical transport codes keep their existing
// classification because Start delivery may already be uncertain.
func controllerError(ctx context.Context, err error) error {
	switch {
	case errors.Is(err, controller.ErrHarnessDescribeFailed):
		return describeError(ctx, err, errors.Is(err, context.DeadlineExceeded))
	case errors.Is(err, controller.ErrHarnessPrepareFailed):
		return prepareHarnessError(ctx, err)
	default:
		return err
	}
}

// describeError is shared by admission and connected-harness identity checks.
func describeError(ctx context.Context, err error, timedOut bool) error {
	switch c := status.Code(err); {
	case ctx.Err() != nil:
		// The caller's cause wins over a peer timeout. Format the Describe error with %v so its
		// context error cannot change the service's cancellation/deadline classification.
		return fmt.Errorf("%w: describe harness: %w: %v", ErrAdmissionInterrupted, ctx.Err(), err)
	case timedOut || c == codes.Unavailable || c == codes.DeadlineExceeded:
		return fmt.Errorf("%w: %w", ErrHarnessUnavailable, err)
	default:
		return err
	}
}

func prepareHarnessError(ctx context.Context, err error) error {
	if ctx.Err() != nil {
		return &CallerContextError{CallerErr: ctx.Err(), Cause: err}
	}
	if c := status.Code(err); c == codes.Unavailable || c == codes.DeadlineExceeded || errors.Is(err, context.DeadlineExceeded) {
		// Connect setup can name a private endpoint or carry credential-provider diagnostics. Keep the
		// cause for direct Go callers but publish only the fixed host-owned outage text.
		return &harnessUnavailableError{cause: err}
	}
	return err
}

type harnessUnavailableError struct{ cause error }

func (*harnessUnavailableError) Error() string { return ErrHarnessUnavailable.Error() }
func (e *harnessUnavailableError) Unwrap() []error {
	return []error{ErrHarnessUnavailable, e.cause}
}

// DefaultDial reaches a harnesswire server by address form over plaintext: a unix-socket address
// (unix://…, runtime/local) or a TCP host:port. It attaches the incarnation's CallMetadata to every
// call. A backend whose harnesses need transport security (substrate's atenet-router serves only
// mTLS) replaces the credentials with DefaultDialWith and passes the result to WithDialer.
func DefaultDial(inc api.Incarnation) (api.Harness, func() error, error) {
	return dialHarness(inc, nil)
}

// DefaultDialWith returns a Dialer that dials as DefaultDial does, plus opts. A host uses it to
// change the connection without reimplementing the dial, for example to accept harness frames
// larger than gRPC's 4 MiB default with
// grpc.WithDefaultCallOptions(grpc.MaxCallRecvMsgSize(n)). opts apply after DefaultDial's own
// options, so they replace a conflicting one such as the insecure transport credentials, but a
// unix:// incarnation still dials its socket. The incarnation's CallMetadata is set in each call's
// outgoing context after the interceptors in opts run, replacing any value they set there for the
// same keys. gRPC does not re-apply it after that, so nothing it runs later may set routing keys
// such as ate-target-actor: per-RPC credentials (grpc.WithPerRPCCredentials or the
// grpc.PerRPCCredentials call option) and a load balancer's pick metadata are sent alongside the
// incarnation's value, and a stats handler (grpc.WithStatsHandler), whose TagRPC can rewrite the
// outgoing context, can replace it.
func DefaultDialWith(opts ...grpc.DialOption) Dialer {
	extra := slices.Clone(opts)
	return func(inc api.Incarnation) (api.Harness, func() error, error) {
		return dialHarness(inc, extra)
	}
}

// dialHarness is DefaultDial with extra options applied after the defaults and before the
// incarnation's call metadata and unix-socket dialer.
func dialHarness(inc api.Incarnation, extra []grpc.DialOption) (api.Harness, func() error, error) {
	opts := []grpc.DialOption{
		grpc.WithTransportCredentials(insecure.NewCredentials()),
		grpc.WithChainUnaryInterceptor(observability.UnaryClientInterceptor),
		grpc.WithChainStreamInterceptor(observability.StreamClientInterceptor),
		observability.ClientTracing(),
	}
	opts = append(opts, extra...)
	if len(inc.CallMetadata) > 0 {
		md := metadata.New(inc.CallMetadata)
		opts = append(opts,
			grpc.WithChainUnaryInterceptor(func(ctx context.Context, method string, req, reply any, cc *grpc.ClientConn, invoker grpc.UnaryInvoker, callOpts ...grpc.CallOption) error {
				return invoker(withCallMetadata(ctx, md), method, req, reply, cc, callOpts...)
			}),
			grpc.WithChainStreamInterceptor(func(ctx context.Context, desc *grpc.StreamDesc, cc *grpc.ClientConn, method string, streamer grpc.Streamer, callOpts ...grpc.CallOption) (grpc.ClientStream, error) {
				return streamer(withCallMetadata(ctx, md), desc, cc, method, callOpts...)
			}),
		)
	}
	if sock, ok := strings.CutPrefix(inc.Address, "unix://"); ok {
		return unixDial(sock, opts)
	}
	return tcpDial(inc.Address, opts)
}

// withCallMetadata attaches the incarnation's routing metadata to an outgoing call's context,
// replacing any value the caller set there for the same keys: the incarnation, not the call site,
// decides which sandbox a call reaches. Metadata gRPC adds after the interceptors (per-RPC
// credentials, a stats handler's TagRPC, a load balancer's pick) is not replaced.
func withCallMetadata(ctx context.Context, md metadata.MD) context.Context {
	out, _ := metadata.FromOutgoingContext(ctx)
	out = out.Copy()
	for k, v := range md {
		out[k] = v
	}
	return metadata.NewOutgoingContext(ctx, out)
}

// unixDial connects to a harnesswire server on a unix socket (runtime/local).
func unixDial(sock string, opts []grpc.DialOption) (api.Harness, func() error, error) {
	conn, err := grpc.NewClient(
		"passthrough:///agentlocal",
		append(opts, grpc.WithContextDialer(func(ctx context.Context, _ string) (net.Conn, error) {
			var d net.Dialer
			return d.DialContext(ctx, "unix", sock)
		}))...,
	)
	if err != nil {
		return nil, nil, fmt.Errorf("placement: dial unix %s: %w", sock, err)
	}
	return harnesswire.NewClientHarness(v1.NewHarnessClient(conn)), conn.Close, nil
}

// tcpDial connects to a harnesswire server at a TCP host:port with the transport credentials in
// opts: cleartext HTTP/2 for DefaultDial, or what a DefaultDialWith caller set.
// integrations/substrate sets mTLS credentials to reach the atenet-router, which selects the actor
// from the call metadata.
func tcpDial(address string, opts []grpc.DialOption) (api.Harness, func() error, error) {
	conn, err := grpc.NewClient(address, opts...)
	if err != nil {
		return nil, nil, fmt.Errorf("placement: dial %s: %w", address, err)
	}
	return harnesswire.NewClientHarness(v1.NewHarnessClient(conn)), conn.Close, nil
}

// ErrCheckpointing is returned when another operation holds the session's checkpoint mark. It is
// retryable once that operation returns; session.Service maps it to codes.Aborted.
var ErrCheckpointing = errors.New("placement: session is being checkpointed")

type journalVerificationError struct{ cause error }

func (e *journalVerificationError) Error() string { return e.cause.Error() }
func (e *journalVerificationError) Unwrap() error { return e.cause }

// IsJournalVerificationFailure reports the private marker placement adds at an exact host-owned
// verification boundary. A Runtime cannot construct this marker by returning either exported
// tamper sentinel or by calling a controller verification helper itself.
func IsJournalVerificationFailure(err error) bool {
	if _, ok := err.(*journalVerificationError); ok {
		return true
	}
	if left, ok := err.(*ComputeLeftRunningError); ok && left.reported {
		_, ok = left.Cause.(*journalVerificationError)
		return ok
	}
	return false
}

func markJournalVerificationFailure(err error) error {
	if err != nil && errors.Is(err, controller.ErrJournalTampered) {
		return &journalVerificationError{cause: err}
	}
	return err
}

func markControllerJournalVerificationFailure(c *controller.Controller, err error) error {
	if c != nil && c.IsJournalVerificationFailure(err) {
		return &journalVerificationError{cause: err}
	}
	return err
}

// liveHarness is one harness connection and its idempotent cleanup.
type liveHarness struct {
	harness api.Harness
	cancel  context.CancelCauseFunc
	once    sync.Once
	close   func() error
	err     error
}

// end cancels the turn's context, which ends its Connect stream, and closes the connection. It is
// idempotent because approval handoff can close it before the turn's deferred cleanup runs.
func (l *liveHarness) end(cause error) error {
	l.once.Do(func() {
		l.cancel(cause)
		l.err = l.close()
	})
	return l.err
}

// openHarness dials the incarnation's harness and refuses an already-held checkpoint mark before
// returning the connection. The returned context is cancelled when the connection is closed.
//
// Exec and Resume hold ordinary operation admission through connection close, so a stateful Fork
// cannot install its mark concurrently. The final check still protects the connection boundary if a
// mark was installed during compute allocation or by another guarded operation.
func (p *Placer) openHarness(ctx context.Context, sessionUID string, inc api.Incarnation) (context.Context, *liveHarness, error) {
	har, closeHarness, err := p.dial(inc)
	if err != nil {
		return ctx, nil, err
	}
	ctx, cancel := context.WithCancelCause(ctx)
	l := &liveHarness{harness: har, cancel: cancel, close: closeHarness}
	p.sessions.mu.Lock()
	if _, ok := p.sessions.checkpoints[sessionUID]; ok {
		p.sessions.mu.Unlock()
		// Nothing was sent on the connection, so the close error carries no information.
		_ = l.end(context.Canceled)
		return ctx, nil, fmt.Errorf("%w: session %q", ErrCheckpointing, sessionUID)
	}
	p.sessions.mu.Unlock()
	return ctx, l, nil
}

// releaseHarness closes a turn's harness connection when the turn returns.
func (p *Placer) releaseHarness(ctx context.Context, sessionUID, incarnationID string, l *liveHarness) error {
	_, finish := observability.BeginDebug(context.WithoutCancel(ctx), p.logger, "placement", "close_harness",
		"session_uid", sessionUID,
		"incarnation_id", incarnationID,
	)
	err := l.end(context.Canceled)
	finish(err, "error_kind", closeErrorKind(err))
	return err
}

// refuseDuringCheckpoint fails with ErrCheckpointing while a checkpoint of the session is in
// progress. It is an early exit only; openHarness is where the refusal is enforced.
func (p *Placer) refuseDuringCheckpoint(sessionUID string) error {
	p.sessions.mu.Lock()
	defer p.sessions.mu.Unlock()
	if _, ok := p.sessions.checkpoints[sessionUID]; ok {
		return fmt.Errorf("%w: session %q", ErrCheckpointing, sessionUID)
	}
	return nil
}

// markCheckpoint excludes competing checkpoints and new harness connections. The caller holds
// ordinary operation admission, so no other local turn can overlap it. It fails with
// ErrCheckpointing, changing nothing, while another operation holds the mark.
// Pair success with endCheckpoint.
func (s *sessionSet) markCheckpoint(sessionUID string) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.setCheckpointLocked(sessionUID)
}

// setCheckpointLocked sets the shared mark, or fails if another operation holds it.
// The caller holds sessionSet.mu.
func (s *sessionSet) setCheckpointLocked(sessionUID string) error {
	if _, ok := s.checkpoints[sessionUID]; ok {
		return fmt.Errorf("%w: session %q checkpoint mark is held by another operation", ErrCheckpointing, sessionUID)
	}
	if s.checkpoints == nil {
		s.checkpoints = map[string]struct{}{}
	}
	s.checkpoints[sessionUID] = struct{}{}
	return nil
}

// endCheckpoint lifts the mark set by markCheckpoint.
func (s *sessionSet) endCheckpoint(sessionUID string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	delete(s.checkpoints, sessionUID)
}

// Suspend transitions the incarnation to cold via SnapshotExternal, then records the SnapshotRef
// in a SUSPEND lifecycle event so Resume can recover it from the tamper-evident chain (§5.1).
// Snapshot owns dedicated compute release and retains the handles Restore needs; Stop would
// destructively tear them down. Snapshot keys on the session id plus the compute instance the
// journal last recorded, so a backend can refuse to checkpoint compute that replaced the one the
// session's turns ran on (api.ErrMemoryStateLost); nothing is journaled then.
//
// Suspend does not interrupt a running turn. While an Exec or Resume of the session runs through
// this Placer or its Registry, Suspend fails with ErrSessionBusy without touching compute or the
// journal, and the caller retries once the turn has returned. So the checkpoint never runs under an
// open harness stream of a turn this Registry drives.
//
// Suspend also holds the session's checkpoint mark, the one a stateful Fork holds, from before it
// snapshots until it has recorded the SUSPEND event. While a fork of the session holds the mark,
// from its checkpoint until its last child is cloned, Suspend fails with ErrCheckpointing without
// touching compute or the journal; a fork that arrives during a Suspend is refused the same way. So
// a Suspend can neither fail the fork's SUSPEND record nor replace the snapshot its children clone
// from.
func (p *Placer) Suspend(ctx context.Context, log eventlog.Store, sessionUID string) (ref api.SnapshotRef, err error) {
	ctx = observability.EnsureRequestID(ctx)
	ctx, finish := observability.BeginDebug(ctx, p.logger, "placement", "suspend", "session_uid", sessionUID)
	defer func() { finish(err, "error_kind", placementErrorKind(err)) }()

	release, err := p.trySessionLock(sessionUID)
	if err != nil {
		return api.SnapshotRef{}, err
	}
	defer release()
	// The guard is taken first and never waited on (tryLock), and the mark is set under
	// sessionSet.mu, which is never held while taking the guard, so the two cannot deadlock.
	if err := p.sessions.markCheckpoint(sessionUID); err != nil {
		return api.SnapshotRef{}, err
	}
	defer p.sessions.endCheckpoint(sessionUID)

	return p.suspend(ctx, log, sessionUID, nil, nil)
}

// suspend runs with the shared session guard already held. A nil cursor gives public Suspend a
// fresh publication fence after capture; automatic parks supply the invocation fence and head.
type suspendCursor struct {
	head, fence int64
	observer    controller.Observer
}

type suspendJournal struct {
	// records were verified before Registry.Suspend used approval evidence to choose a Placer.
	records               []eventlog.Record
	incarnationID         string
	computeInstance       string
	requireCheckpointSafe bool
	captured              *bool
	expectedSnapshotLocal string
	// skipRecordedCheckpoint is set only by failed-Resume reconciliation. It appends nothing when
	// compute_state is still COLD at the ref Snapshot returned, so retries on a runtime that repeats
	// its ref do not grow the journal. An ordinary Suspend always records SUSPEND.
	skipRecordedCheckpoint bool
	// beforeCapture and afterCapture, when set, run around the Snapshot call. An error from
	// afterCapture refuses the result whether or not a SUSPEND would be appended.
	beforeCapture func() error
	afterCapture  func() error
}

func (p *Placer) suspend(ctx context.Context, log eventlog.Store, sessionUID string, cursor *suspendCursor, journal *suspendJournal) (ref api.SnapshotRef, err error) {
	// Applies to public, recorded-route and automatic approval snapshots alike.
	if err := eventlog.CheckWritable(log); err != nil {
		return api.SnapshotRef{}, err
	}
	// The snapshot must capture the compute the session's turns ran on, exactly as a stateful fork's
	// does (forkSource): a SUSPEND recording a replacement's snapshot would put a checkpoint without
	// the session's state on the chain. Pass the instance the journal last recorded for this
	// Placer's harness so the backend refuses another actor (api.ErrMemoryStateLost); the session
	// guard the caller holds keeps any turn of this Registry from recording a newer one meanwhile.
	var recs []eventlog.Record
	if journal == nil {
		recs, err = log.Read(1)
		if err != nil {
			return api.SnapshotRef{}, fmt.Errorf("placement: read session journal: %w", err)
		}
	} else {
		recs = journal.records
	}
	head := int64(0)
	if len(recs) > 0 {
		head = recs[len(recs)-1].Seq
	}
	// A peer may decide the gate after handoffPark's inspection. Report that movement before the
	// newer state can be mistaken for an unsafe checkpoint boundary.
	if cursor != nil && head != cursor.head {
		return api.SnapshotRef{}, fmt.Errorf("%w: session head changed from seq %d to %d while approval handoff was being prepared", eventlog.ErrConflict, cursor.head, head)
	}
	// Stateless recovery reconstructs the required harness state from the journal, so replaying an
	// incomplete turn is safe regardless of whether the runtime retained process memory. A
	// memory-capable backend can host either tier, so read its descriptor before applying the
	// memory-only checkpoint rule. Backends without memory snapshots keep Suspend's no-admission path.
	memoryCheckpoint := false
	if p.backend.Capabilities().MemorySnapshot {
		desc, describeErr := p.admitSuspend(ctx, sessionUID)
		if describeErr != nil {
			return api.SnapshotRef{}, describeErr
		}
		memoryCheckpoint = desc.Capabilities.Resumability == api.ResumabilityRequiresMemorySnapshot
		if memoryCheckpoint || journal != nil && journal.requireCheckpointSafe {
			if checkpointErr := controller.ValidateCheckpointState(recs); checkpointErr != nil {
				return api.SnapshotRef{}, markJournalVerificationFailure(checkpointErr)
			}
		}
	}
	fence := int64(0)
	if cursor != nil {
		fence = cursor.fence
		// Admission Describe may have raced a peer approval. The journal is append-only, so an
		// unchanged head preserves the records already validated above.
		currentHead, err := log.Head()
		if err != nil {
			return api.SnapshotRef{}, fmt.Errorf("placement: reread session head: %w", err)
		}
		if currentHead != head {
			return api.SnapshotRef{}, fmt.Errorf("%w: session advanced from seq %d to %d while Suspend was being prepared", eventlog.ErrConflict, head, currentHead)
		}
	} else if memoryCheckpoint || journal != nil {
		// Public memory Suspend and every Registry-routed Suspend confirm that the append-only journal
		// still has the records whose checkpoint state or route was validated above.
		currentHead, err := log.Head()
		if err != nil {
			return api.SnapshotRef{}, fmt.Errorf("placement: reread session head: %w", err)
		}
		if currentHead != head {
			return api.SnapshotRef{}, fmt.Errorf("%w: session advanced from seq %d to %d while Suspend was being prepared", eventlog.ErrConflict, head, currentHead)
		}
	}
	// Pass the checkpoint the journal last recorded too, so the backend refuses compute holding a
	// snapshot the journal never recorded (one an earlier Snapshot refused) instead of capturing it.
	instance, _ := controller.LatestComputeInstance(recs, p.ranHere)
	if journal != nil && journal.computeInstance != "" {
		instance = journal.computeInstance
	}
	incarnationID := sessionUID
	if journal != nil && journal.incarnationID != "" {
		incarnationID = journal.incarnationID
	}
	inc := api.Incarnation{ID: incarnationID, ComputeInstance: instance, RecordedCheckpoint: recordedCheckpoint(recs, sessionUID)}
	if journal != nil && journal.beforeCapture != nil {
		if err := journal.beforeCapture(); err != nil {
			return api.SnapshotRef{}, err
		}
	}
	ref, err = p.backend.Snapshot(ctx, inc, api.SnapshotExternal)
	if err != nil {
		// Public Suspend classifies cancellation at the runtime boundary so a later journal failure
		// cannot inherit it. Approval handoff retains its existing operational failure semantics.
		if cursor == nil {
			err = callerContextError(ctx, err)
		}
		return api.SnapshotRef{}, err
	}
	if journal != nil && journal.captured != nil {
		*journal.captured = true
	}
	if journal != nil && journal.expectedSnapshotLocal != "" && ref.Local != journal.expectedSnapshotLocal {
		return api.SnapshotRef{}, fmt.Errorf("%w: runtime returned snapshot for %q, want session %q", api.ErrInvalidCheckpoint, ref.Local, journal.expectedSnapshotLocal)
	}
	if journal != nil && journal.afterCapture != nil {
		if err := journal.afterCapture(); err != nil {
			return api.SnapshotRef{}, err
		}
	}
	if journal != nil && journal.skipRecordedCheckpoint {
		// currentOwnedSuspend looks past a CloseApproval receipt, but the stored compute_state does not
		// (SES-8): it reads LIVE until another SUSPEND.
		current, cold := currentOwnedSuspend(recs, sessionUID)
		if cold && current == ref && computestate.Of(recs) == api.ComputeCold {
			return ref, nil
		}
	}
	if cursor == nil && (memoryCheckpoint || journal != nil) {
		// Fence only after capture. A peer that observes the actor transitioning can return busy
		// without invalidating this successful capture merely by minting a newer, unused fence. A
		// routed stateless Suspend also binds publication to the verified routing evidence.
		fence, err = log.NewFence()
		if err != nil {
			return api.SnapshotRef{}, err
		}
		currentHead, err := log.Head()
		if err != nil {
			return api.SnapshotRef{}, fmt.Errorf("placement: read session head after snapshot: %w", err)
		}
		if currentHead != head {
			return api.SnapshotRef{}, fmt.Errorf("%w: session advanced from seq %d to %d while Suspend captured compute", eventlog.ErrConflict, head, currentHead)
		}
	}
	_, appendFinished := observability.BeginDebug(ctx, p.logger, "placement", "append_suspend_event", "session_uid", sessionUID)
	lc := api.Lifecycle{Kind: api.LifecycleSuspend, Snapshot: &ref}
	if cursor == nil && !memoryCheckpoint && journal == nil {
		err = appendLifecycle(log, lc)
	} else {
		var record eventlog.Record
		record, err = log.Append(head, fence, api.Event{Kind: api.EventLifecycle, Lifecycle: &lc})
		if err == nil && cursor != nil && cursor.observer.OnRecord != nil {
			cursor.observer.OnRecord(record)
		}
	}
	appendFinished(err, "error_kind", placementErrorKind(err))
	if err != nil {
		return api.SnapshotRef{}, err
	}
	return ref, nil
}

// handoffPark releases the invocation connection before compute, keeping the same guard and
// fence through the captured-head SUSPEND append. Only a fully committed handoff returns park, and
// only then is the compute guard disarmed: a handoff that fails before its SUSPEND commits leaves
// the compute to the guard.
func (p *Placer) handoffPark(ctx context.Context, log eventlog.Store, sessionUID string, fence int64, park *api.ApprovalParkedError, closeInvocation func() error, observer controller.Observer, guard *computeGuard) error {
	if err := p.sessions.markCheckpoint(sessionUID); err != nil {
		return err
	}
	defer p.sessions.endCheckpoint(sessionUID)
	state, err := controller.InspectApproval(log, 0)
	if err != nil {
		return err
	}
	if state == nil || state.Inherited || state.Receipt != nil || state.Request == nil || state.Decision != nil ||
		park.Ref != (api.ApprovalRef{ExecutionID: state.ExecutionID, ToolCallID: state.Call.ID, RequestSeq: state.Request.Seq}) {
		return fmt.Errorf("%w: park does not match the recorded owned request", controller.ErrReplayDiverged)
	}
	if err := closeInvocation(); err != nil {
		return err
	}
	if _, err := p.suspend(ctx, log, sessionUID, &suspendCursor{head: state.Head, fence: fence, observer: observer}, nil); err != nil {
		return err
	}
	guard.disarm()
	return park
}

// Resume returns *api.ApprovalParkedError for an owned pending request without runtime IO or a new
// fence. A call-only cut mints a fence and repairs one request at the captured head, also without
// runtime IO. Both first verify the journal's hash chain and return controller.ErrJournalTampered
// on a mismatch. Neither park proves cold compute: only a committed SUSPEND records that. Otherwise
// Resume restores the recorded SnapshotRef (or the session handle when no owned SUSPEND exists),
// mints a new fence, re-drives the turn and records RESUME on ordinary success. A new gate instead
// closes the dial, snapshots and commits SUSPEND under that recovery fence, returning a typed park
// without RESUME. Repair/handoff failures return their actual cause. After restoring this session's
// own durable checkpoint, a later failure best-effort snapshots the actor again and records a fresh
// SUSPEND while preserving that cause. When reconciliation is unsafe, loses a race, or fails before
// capture, compute left running follows *ComputeLeftRunningError (RT-7).
func (p *Placer) Resume(ctx context.Context, log eventlog.Store, sessionUID string, opts ...ResumeOption) error {
	var cfg resumeConfig
	for _, o := range opts {
		o(&cfg)
	}
	release, err := p.trySessionLock(sessionUID)
	if err != nil {
		return err
	}
	defer release()
	return p.resume(ctx, log, sessionUID, cfg)
}

// resumeApproval answers an unresolved gate without allocating an actor. Inspection/route checks
// precede this helper under the shared guard; only a missing request needs a new writer fence.
// beforeRepair, when set, runs before that request's fence is minted, and its error refuses the
// repair.
func (p *Placer) resumeApproval(log eventlog.Store, sessionUID string, state *controller.ApprovalState, cfg resumeConfig, beforeRepair func() error) (bool, error) {
	if state == nil || state.Receipt != nil {
		return false, nil
	}
	if state.Inherited {
		return true, controller.ErrInheritedToolIntent
	}
	if state.Decision != nil {
		return false, nil
	}
	// Neither the park nor the repair runs the controller, so this checks the chain itself
	// (CHAIN-12): a tampered journal is refused before a park is reported or, for the repair,
	// before Describe, a fence or the append.
	if err := controller.VerifyJournal(log); err != nil {
		return true, markJournalVerificationFailure(err)
	}
	if state.Request != nil {
		return true, &api.ApprovalParkedError{Ref: api.ApprovalRef{ExecutionID: state.ExecutionID, ToolCallID: state.Call.ID, RequestSeq: state.Request.Seq}}
	}
	if beforeRepair != nil {
		if err := beforeRepair(); err != nil {
			return true, err
		}
	}
	fence, err := p.resumeFence(log, sessionUID, cfg.expectedLastSeq)
	if err != nil {
		return true, err
	}
	record, err := log.Append(state.Head, fence, api.Event{ExecutionID: state.ExecutionID, Kind: api.EventApprovalRequest, Approval: &api.ApprovalRequest{ToolCallID: state.Call.ID}})
	if err != nil {
		return true, err
	}
	if cfg.observer.OnRecord != nil {
		cfg.observer.OnRecord(record)
	}
	return true, &api.ApprovalParkedError{Ref: api.ApprovalRef{ExecutionID: state.ExecutionID, ToolCallID: state.Call.ID, RequestSeq: record.Seq}}
}

// resumeFence checks the cursor after fencing older writers. A checked early mint has no harness
// connection yet, so hold the checkpoint mark until it completes: Fork must not miss that mint and
// snapshot under a fence it can invalidate. Never hold the mark through Restore or openHarness,
// which must still be able to open the turn's connection. The minted fence is returned with an error of
// the check too, so that the caller still knows it as its own.
func (p *Placer) resumeFence(log eventlog.Store, sessionUID string, expected *int64) (int64, error) {
	if expected != nil {
		if err := p.sessions.markCheckpoint(sessionUID); err != nil {
			return 0, err
		}
		defer p.sessions.endCheckpoint(sessionUID)
	}
	fence, err := log.NewFence()
	if err != nil {
		return 0, err
	}
	return fence, checkResumeHead(log, expected)
}

// resume runs the recovery transition with the session guard already held by Placer or Registry.
func (p *Placer) resume(ctx context.Context, log eventlog.Store, sessionUID string, cfg resumeConfig) (err error) {
	ctx = observability.EnsureRequestID(ctx)
	var inc api.Incarnation
	ctx, finish := observability.BeginDebug(ctx, p.logger, "placement", "resume", "session_uid", sessionUID)
	defer func() {
		finish(err, "error_kind", placementErrorKind(err), "incarnation_id", inc.ID, "runtime", inc.Runtime)
	}()

	if err := eventlog.CheckWritable(log); err != nil {
		return err
	}
	if cfg.journal == nil {
		cfg.journal = controller.NewResumeJournal(log)
	}
	state, err := cfg.journal.Approval()
	if err != nil {
		return err
	}
	if handled, err := p.resumeApproval(log, sessionUID, state, cfg, func() error {
		return p.refuseOverrideRepair(ctx, sessionUID, cfg.override)
	}); handled {
		return err
	}
	// Gate before Restore, exactly as Exec does before Create: Resume re-drives an interrupted turn,
	// so it must not reach a harness the backend cannot host.
	desc, err := p.admit(ctx, sessionUID)
	if err != nil {
		return err
	}
	if err := refuseStatefulOverride(desc, cfg.override); err != nil {
		return err
	}
	_, sourceFinished := observability.BeginDebug(ctx, p.logger, "placement", "resolve_resume_source", "session_uid", sessionUID)
	recs, err := cfg.journal.Read()
	if err != nil {
		sourceFinished(err, "error_kind", placementErrorKind(err))
		if cfg.journal.IsVerificationFailure(err) {
			return markJournalVerificationFailure(err)
		}
		return err
	}
	if desc.Capabilities.Resumability == api.ResumabilityRequiresMemorySnapshot {
		// Report movement since the registry's entry check before classifying the new turn.
		// Compare this read's head, not a separate read that could race with its contents.
		if cfg.expectedLastSeq != nil {
			var head int64
			if len(recs) > 0 {
				head = recs[len(recs)-1].Seq
			}
			if err := checkCursor(head, *cfg.expectedLastSeq); err != nil {
				sourceFinished(err, "error_kind", placementErrorKind(err))
				return err
			}
		}
		if err := cfg.journal.Validate(desc); err != nil {
			sourceFinished(err, "error_kind", placementErrorKind(err))
			return markJournalVerificationFailure(err)
		}
	}
	ref := lastSuspendRef(recs, sessionUID)
	reconcileSource, sourceBound := failedResumeReconcileSource(recs, sessionUID, p.backend.Capabilities())
	// Reconciliation needs a fence before it is known whether this Resume will reach its turn. Only a
	// store that can mint one conditionally may do that; any other keeps the single mint after the dial.
	fences, claimable := log.(fenceClaimer)
	canReconcile := sourceBound && reconcileSource.canReconcile() && !cfg.override && claimable
	if _, shared := p.backend.(api.CleanupRuntime); !shared {
		reconcileSource.requirePhysicalID = true
	}
	sourceFinished(nil, "memory_snapshot", ref.Memory)
	guard := &computeGuard{p: p, log: log, sessionUID: sessionUID, override: cfg.override}
	if len(recs) > 0 {
		guard.headBefore = recs[len(recs)-1].Seq
	}
	if err := p.refuseDuringCheckpoint(sessionUID); err != nil {
		return err
	}
	reconcileFence, fenceBefore := int64(0), int64(0)
	var reconcileFenceErr error
	fenceAfterRecheck := false
	if live, ok := p.backend.(LiveDescriber); ok {
		fenceAfterRecheck = live.DescribesLiveHarness()
	}
	if cfg.expectedLastSeq != nil {
		// Refuse known movement before waking compute. This is not yet the turn's writer fence:
		// a Fork can finish during Restore, before openHarness registers this turn.
		if fenceBefore, err = p.resumeFence(log, sessionUID, cfg.expectedLastSeq); err != nil {
			return err
		}
	} else if claimable {
		if fenceBefore, err = fences.CurrentFence(); err != nil {
			return err
		}
	}
	// From here a failure can tell a peer's fence from this Resume's, whichever path it takes.
	guard.expectFence(fences, fenceBefore)
	// claimFence sets reconcileFence, or gives up reconciliation when a peer may hold the compute.
	claimFence := func() (err error) {
		reconcileFence, err = p.claimResumeFence(log, fences, sessionUID, fenceBefore, reconcileSource.head(), cfg.expectedLastSeq)
		canReconcile = err == nil && reconcileFence != 0
		if canReconcile {
			guard.expectFence(fences, reconcileFence)
		}
		return err
	}
	operationCtx := ctx
	harnessClosed := true
	var harnessCloseErr error
	checkpointAttempted := false
	reconcileBlocked := false
	resumeObserver := cfg.observer
	resumeObserver.OnRecord = func(record eventlog.Record) {
		if sourceBound && !reconcileSource.observe(record) {
			reconcileBlocked = true
		}
		if cfg.observer.OnRecord != nil {
			cfg.observer.OnRecord(record)
		}
	}
	// A backend that can tell instances apart reads the one this harness's turns last ran on (or the
	// clone a fork child's FORK marker recorded, before its first turn). It can refuse a replacement
	// before resume and classify permanent loss after a failure. Each callback reads the journal
	// when the backend decides, so a turn another host journals between those checks is seen.
	defer guard.settle(operationCtx, &err)
	defer func() {
		if err == nil || !guard.armed || !canReconcile || checkpointAttempted || reconcileBlocked ||
			isReconcileContention(err) || IsJournalVerificationFailure(err) ||
			!harnessClosed || harnessCloseErr != nil {
			return
		}
		p.reconcileFailedResume(operationCtx, log, sessionUID, reconcileSource, cfg.observer, guard, fences, reconcileFence)
	}()
	inc, err = p.allocate(ctx, log, sessionUID, "restore", func() (in api.Incarnation, err error) {
		defer func() {
			if err == nil {
				guard.arm(in)
			}
		}()
		if r, ok := p.backend.(api.InstanceRestorer); ok {
			return r.RestoreInstance(ctx, ref, func() (string, error) {
				recs, err := log.Read(1)
				if err != nil {
					return "", fmt.Errorf("placement: read session journal: %w", err)
				}
				instance, _ := controller.LatestComputeInstance(recs, p.ranHere)
				return instance, nil
			})
		}
		return p.backend.Restore(ctx, ref)
	}, func(restored api.Incarnation, effectErr error) {
		if effectErr == nil && canReconcile {
			if reconcileSource.requirePhysicalID && restored.ComputeInstance == "" {
				canReconcile = false
				return
			}
			if !fenceAfterRecheck {
				reconcileFenceErr = claimFence()
			}
		}
	})
	if err != nil {
		return err
	}
	if reconcileFenceErr != nil {
		return reconcileFenceErr
	}
	_, dialFinished := observability.BeginDebug(ctx, p.logger, "placement", "dial_harness",
		"session_uid", sessionUID,
		"incarnation_id", inc.ID,
		"runtime", inc.Runtime,
		"transport", addressTransport(inc.Address),
	)
	ctx, live, err := p.openHarness(ctx, sessionUID, inc)
	if err != nil {
		dialFinished(err, "error_kind", "harness_dial_failed")
		return err
	}
	dialFinished(nil)
	harnessClosed = false
	defer func() {
		// Ordinary cleanup logs close failures without replacing the turn outcome.
		harnessCloseErr = p.releaseHarness(ctx, sessionUID, inc.ID, live)
		harnessClosed = true
	}()
	har := live.harness
	closeInvocation := func() error {
		if err := ctx.Err(); err != nil {
			return err
		}
		harnessCloseErr = p.releaseHarness(ctx, sessionUID, inc.ID, live)
		harnessClosed = true
		return harnessCloseErr
	}
	if err := p.recheck(ctx, sessionUID, har, cfg.override); err != nil {
		return err
	}
	// Keep the fence claimed after Restore: minting another here would silently supersede a peer that
	// took over while this operation connected to the harness. A LiveDescriber backend claims it only
	// now, because its recheck above precedes the fence. Without a claim, this Resume has reached its
	// turn and supersedes older writers as any Resume does, but no longer suspends the compute. One
	// bound to a source that moved is about to refuse, so it must not fence out the writer that moved it.
	_, fenceFinished := observability.BeginDebug(ctx, p.logger, "placement", "mint_fence", "session_uid", sessionUID)
	if canReconcile && fenceAfterRecheck {
		if err := claimFence(); err != nil {
			fenceFinished(err, "error_kind", "new_fence_failed")
			return err
		}
	}
	fence := reconcileFence
	switch {
	case canReconcile:
		if err = checkResumeHead(log, cfg.expectedLastSeq); err != nil {
			reconcileBlocked = true
			fenceFinished(err, "error_kind", placementErrorKind(err))
			return err
		}
	case sourceBound:
		fence, err = p.boundResumeFence(log, fences, sessionUID, reconcileSource, cfg.expectedLastSeq)
	default:
		fence, err = p.resumeFence(log, sessionUID, cfg.expectedLastSeq)
	}
	if fence != 0 {
		guard.expectFence(fences, fence)
	}
	if err != nil {
		fenceFinished(err, "error_kind", "new_fence_failed")
		return err
	}
	fenceFinished(nil)
	inc.FenceToken = fence
	if sourceBound {
		err := reconcileSource.requireUnchanged(log)
		if err == nil && canReconcile {
			// A peer that fenced since the claim may have written nothing yet. Stop before recovery, which
			// can call the model again before its first append is refused. If by now the peer has written,
			// the session was deleted or the source fails verification, report that instead. Recovery will
			// not verify the chain, so this reads all of it.
			if err = requireCurrentFence(fences, fence); errors.Is(err, eventlog.ErrFenced) {
				if _, moved := reconcileSource.readUnchanged(log); isReconcileContention(moved) || IsJournalVerificationFailure(moved) {
					err = moved
				}
				// A deletion moves the head too, and can commit after readUnchanged's own writable check.
				if errors.Is(err, eventlog.ErrConflict) {
					if deleted := eventlog.CheckWritable(log); errors.Is(deleted, eventlog.ErrDeleted) {
						err = deleted
					}
				}
			}
		}
		if err != nil {
			reconcileBlocked = true
			return err
		}
	}
	if err := ctx.Err(); err != nil {
		return allocationStartError(operationCtx, err)
	}
	copts := append(p.controllerOpts(fence, sessionUID, resumeObserver), controller.WithHarness(cfg.harness),
		p.computeInstance(inc))
	if desc.Capabilities.Resumability == api.ResumabilityRequiresMemorySnapshot {
		copts = append(copts, controller.WithResumeJournal(cfg.journal))
	}
	if p.modelPolicy != nil {
		copts = append(copts, controller.WithModelPolicy(*p.modelPolicy))
	}
	controllerLog := log
	var recoveryLog *failedResumeStore
	if sourceBound {
		recoveryLog = &failedResumeStore{Store: log, source: &reconcileSource}
		controllerLog = recoveryLog
	}
	c, err := controller.New(controllerLog, p.model, copts...)
	if err != nil {
		return err
	}
	_, err = c.Resume(ctx, har)
	if recoveryLog != nil && recoveryLog.contended.Load() {
		reconcileBlocked = true
	}
	if err != nil {
		var park *api.ApprovalParkedError
		if errors.As(err, &park) && api.IsParkUnwind(err, park.Ref) {
			// The park suspends or keeps the compute under the journal's approval gate.
			checkpointAttempted = true
			return p.handoffPark(operationCtx, log, sessionUID, fence, park, closeInvocation, cfg.observer, guard)
		}
		return controllerError(ctx, markControllerJournalVerificationFailure(c, err))
	}
	head := int64(0)
	if sourceBound {
		if err := reconcileSource.requireUnchanged(log); err != nil {
			reconcileBlocked = true
			return err
		}
		head = reconcileSource.head()
	} else {
		head, err = log.Head()
		if err != nil {
			return err
		}
	}
	// RESUME marker under the incarnation's fence (controller.Resume used the same token).
	_, appendFinished := observability.BeginDebug(ctx, p.logger, "placement", "append_resume_event", "session_uid", sessionUID)
	record, err := log.Append(head, fence, api.Event{Kind: api.EventLifecycle, Lifecycle: &api.Lifecycle{Kind: api.LifecycleResume}})
	if err != nil && (errors.Is(err, eventlog.ErrConflict) || errors.Is(err, eventlog.ErrFenced) || errors.Is(err, eventlog.ErrDeleted)) {
		reconcileBlocked = true
	}
	appendFinished(err, "error_kind", placementErrorKind(err))
	if err == nil && cfg.observer.OnRecord != nil {
		cfg.observer.OnRecord(record)
	}
	return err
}

// ForkChild is one child of a fan-out fork: the child's session UID and its (empty) log.
type ForkChild struct {
	UID string
	Log eventlog.Store
}

func addressTransport(address string) string {
	if strings.HasPrefix(address, "unix://") {
		return "unix"
	}
	return "tcp"
}

func placementErrorKind(err error) string {
	switch {
	case err == nil:
		return ""
	case errors.Is(err, ErrUnplaceable):
		return "unplaceable"
	case errors.Is(err, api.ErrInvalidHarnessClass):
		return "invalid_harness_class"
	case errors.Is(err, ErrDescriptorMismatch):
		return "descriptor_mismatch"
	case errors.Is(err, ErrStatefulOverride):
		return "stateful_override"
	case errors.Is(err, ErrHarnessUnavailable):
		return "harness_unavailable"
	case errors.Is(err, ErrCheckpointing):
		return "checkpointing"
	case errors.Is(err, controller.ErrCheckpointIncompleteTurn):
		return "checkpoint_incomplete_turn"
	case errors.Is(err, controller.ErrUnsafeMemoryResume):
		return "memory_resume_unsafe"
	case errors.Is(err, api.ErrMemoryStateLost):
		return "memory_state_lost"
	case IsJournalVerificationFailure(err):
		return "journal_tampered"
	case errors.Is(err, ErrSessionBusy), errors.Is(err, eventlog.ErrConflict):
		return "conflict"
	case errors.Is(err, eventlog.ErrFenced):
		return "fenced"
	case errors.Is(err, context.Canceled):
		return "canceled"
	case errors.Is(err, context.DeadlineExceeded):
		return "deadline_exceeded"
	default:
		return "operation_failed"
	}
}

func closeErrorKind(err error) string {
	if err == nil {
		return ""
	}
	return "harness_close_failed"
}

// Fork branches a session into one or more children: it provisions each child's compute through the
// Runtime SPI and copies the parent's log prefix up to atSeq so every child shares the parent's hash
// chain.
//
// The compute half depends on the harness's resumability. A STATELESS_REPLAY harness replay-forks —
// each child cold-boots and the copied journal reconstructs it, leaving the parent untouched. A
// REQUIRES_MEMORY_SNAPSHOT harness holds live state the journal cannot reconstruct (I4), so the
// parent is checkpointed first and every child is cloned from that snapshot. A live or durably
// incomplete parent turn is refused before any checkpoint side effect occurs.
//
// The whole fan-out shares ONE parent checkpoint: N children cost one snapshot and N clones, and all
// of them branch from the identical state. The parent's checkpoint mark is held until the last child
// is cloned, so a turn on the parent is refused (ErrCheckpointing) for the whole fan-out instead of
// waking the parent and replacing the snapshot the remaining children clone from.
func (p *Placer) Fork(ctx context.Context, parent eventlog.Store, parentUID string, children []ForkChild, atSeq int64) error {
	return p.ForkAndPublish(ctx, parent, parentUID, children, atSeq, nil, nil, nil)
}

// ForkAndPublish invokes reserve after parent preparation, and publish after all child journals
// are complete and parent admission ends. A publication error follows the same rollback rules as
// a fan-out error. On an explicitly effect-free first child refusal, discard tells the caller it
// can erase the reservation instead of tombstoning it.
func (p *Placer) ForkAndPublish(ctx context.Context, parent eventlog.Store, parentUID string, children []ForkChild, atSeq int64, reserve, publish func() error, discard func()) (err error) {
	ctx = observability.EnsureRequestID(ctx)
	ctx, finish := observability.BeginDebug(ctx, p.logger, "placement", "fork",
		"parent_session_uid", parentUID,
		"children", len(children),
		"at_seq", atSeq,
	)
	defer func() { finish(err, "error_kind", placementErrorKind(err)) }()

	guardRelease, err := p.guard.tryReadLock(parentUID)
	if err != nil {
		return err
	}
	defer func() {
		if guardRelease != nil {
			guardRelease()
		}
	}()
	if err := eventlog.CheckWritable(parent); err != nil {
		return err
	}
	// Validate the entire fan-out before checkpointing or provisioning. A refused target
	// must not alter its parent or earlier siblings, or trigger rollback Stop.
	for _, child := range children {
		if err := eventlog.CheckWritable(child.Log); err != nil {
			return fmt.Errorf("placement: fork child %q: %w", child.UID, err)
		}
	}
	resourceCleanup, ownsResources := p.backend.(api.ResourceCleanupRuntime)
	cleanupKey := ""
	if ownsResources {
		cleanupKey = resourceCleanup.CleanupKey()
	}
	// Plans are validated now, before any I/O, but each child's attempt is begun just before its own
	// runtime Fork, so a refused fork or a fan-out that stops early leaves no attempt for a child the
	// runtime never saw.
	plans := make([][]api.CleanupResource, len(children))
	if cleanupKey != "" {
		for i, child := range children {
			plans[i] = append([]api.CleanupResource(nil), resourceCleanup.CleanupResources(api.CleanupFork, child.UID)...)
			if err := api.ValidateCleanupPlan(plans[i]); err != nil {
				return fmt.Errorf("%w: fork child %q cleanup plan: %v", ErrUnplaceable, child.UID, err)
			}
		}
	}
	// Check the records the children inherit before admission, the parent's checkpoint or any child
	// compute (CHAIN-12): a memory-tier fork appends SUSPEND to the parent in forkSource, before
	// ForkWithComputeInstance would see the tamper.
	if err := controller.VerifyForkPrefix(parent, atSeq); err != nil {
		return markJournalVerificationFailure(err)
	}
	ref, release, err := p.forkSource(ctx, parent, parentUID, atSeq)
	if err != nil {
		return err
	}
	defer release()
	if reserve != nil {
		if err := reserve(); err != nil {
			return callerContextError(ctx, err)
		}
	}
	// Roll back only successful children from this fan-out. Failed calls may leave unknown
	// resources, so keep their recorded claims for reconciliation instead of stopping by name.
	created := make([]string, 0, len(children))
	abort := func(err error) error {
		// Release the parent first. Nothing in the teardown reads it, and holding the mark through
		// up to MaxForkChildren × rollbackTimeout of Stops would refuse its turns for that long.
		release()
		p.rollbackFork(ctx, created)
		return err
	}
	for i, child := range children {
		recorder, tracked := child.Log.(forkAllocationRecorder)
		tracked = tracked && cleanupKey != ""
		attempt := ""
		if tracked {
			if attempt, err = recorder.BeginUnpublishedAllocation(ctx, cleanupKey, "fork", plans[i]...); err != nil {
				return abort(fmt.Errorf("placement: begin fork child %q allocation: %w", child.UID, err))
			}
		}
		inc, effectErr := p.backend.Fork(ctx, ref, api.ForkOpts{ChildSessionUID: child.UID})
		// Trust only a direct attestation from this Fork call. A nested marker could be from
		// an operation that the backend invoked after it already created something. A nonzero
		// incarnation contradicts the attestation even if it lacks an ID or cleanup evidence.
		if _, ok := effectErr.(*api.ForkBusyNoEffect); ok && i == 0 && discard != nil &&
			errors.Is(effectErr, api.ErrComputeBusy) && reflect.ValueOf(inc).IsZero() {
			discard()
			return allocationStartError(ctx, effectErr)
		}
		var confirmErr error
		if tracked {
			confirmCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 5*time.Second)
			confirmErr = recorder.ConfirmAllocation(confirmCtx, attempt, confirmable(inc, effectErr))
			cancel()
			if confirmErr != nil {
				confirmErr = fmt.Errorf("placement: confirm fork child %q allocation: %w", child.UID, confirmErr)
			}
		}
		if effectErr != nil {
			// Classify the runtime failure before rollback, not a later journal refusal. The backend
			// already tore down what it created for this child.
			primary := allocationStartError(ctx, effectErr)
			if confirmErr != nil {
				primary = errors.Join(primary, confirmErr)
			}
			return abort(primary)
		}
		created = append(created, child.UID)
		if confirmErr != nil {
			return abort(confirmErr)
		}
		_, copyFinished := observability.BeginDebug(ctx, p.logger, "placement", "copy_fork_log",
			"parent_session_uid", parentUID,
			"child_session_uid", child.UID,
			"at_seq", atSeq,
		)
		// Record the clone's identity on the child's FORK marker. The child has no turn of its own
		// yet, so without it an actor created under the child's name before its first turn would be
		// attached to as if it held the cloned state. A backend that sets no instance (a stateless
		// fork) records none, and the child's first turn is not compared.
		err = markJournalVerificationFailure(controller.ForkWithComputeInstance(parent, child.Log, atSeq, inc.ComputeInstance))
		copyFinished(err, "error_kind", placementErrorKind(err))
		if err != nil {
			return abort(err)
		}
	}
	if publish != nil {
		release()
		guardRelease()
		guardRelease = nil
		if err := publish(); err != nil {
			return abort(callerContextError(ctx, err))
		}
	}
	return nil
}

// rollbackFork best-effort destroys the incarnations an aborted fan-out already provisioned. Each
// child gets its OWN budget: a Stop streams a full RAM+disk image to durable storage, so one shared
// deadline across a wide fan-out would expire partway and strand the tail — the same failure the
// detached context exists to prevent, just moved further down the list.
//
// The budget is detached from the caller's context because the likeliest cause of a mid-fan-out
// failure is the caller's deadline expiring, which is precisely when a rollback inheriting that
// context would reclaim nothing. Errors are ignored: the fork is failing regardless, and a stuck
// child must not mask the original cause.
//
// The cost of per-child budgets is that a wedged control plane parks this goroutine for up to
// MaxForkChildren × rollbackTimeout. Shared deletion admission stays held through fan-out
// rollback, but not after the children have their own copies; no database handle is held. An overall
// cap tight enough to matter would abandon the tail, stranding the workers this exists to reclaim.
func (p *Placer) rollbackFork(ctx context.Context, childUIDs []string) {
	for _, uid := range childUIDs {
		p.stopOrphan(ctx, uid)
	}
}

func (p *Placer) stopOrphan(ctx context.Context, uid string) {
	ctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), rollbackTimeout)
	defer cancel()
	_ = p.backend.Stop(ctx, api.Incarnation{ID: uid})
}

// rollbackTimeout bounds the best-effort teardown of ONE child of a failed fan-out.
const rollbackTimeout = 30 * time.Second

// forkSource produces the SnapshotRef the child is forked from, and a release func the caller must
// call once every child is cloned (it is idempotent, and a no-op for a stateless fork).
//
// For a stateless harness that is just the parent's handle (nothing to clone). For a memory harness
// it is a FRESH snapshot of the parent, recorded as a SUSPEND lifecycle event so the ref stays
// recoverable from the tamper-evident chain — the same shape Suspend records. It deliberately calls
// backend.Snapshot rather than Placer.Suspend so the fork can fence before checkpointing and commit
// the SUSPEND event with a CAS on the validated fork point.
//
// Checkpointing the parent is not undoable, so this is where a stateful fork commits: once it
// returns, the parent is cold with a SUSPEND event on its chain whether or not the children go on to
// provision. That is a recoverable state (Resume brings the parent back), not a leak, but it does
// mean a retry must fork at the new head rather than the original seq.
//
// For a stateful fork that returns a ref, the session's checkpoint mark is still held, so no turn
// opens a harness stream on the parent until release is called. If it returns an error or panics,
// the mark is already lifted.
func (p *Placer) forkSource(ctx context.Context, parent eventlog.Store, parentUID string, atSeq int64) (_ api.SnapshotRef, _ func(), err error) {
	desc, err := p.admit(ctx, parentUID)
	if err != nil {
		return api.SnapshotRef{}, nil, err
	}
	if desc.Capabilities.Resumability != api.ResumabilityRequiresMemorySnapshot {
		return api.SnapshotRef{Local: parentUID}, func() {}, nil
	}
	// A memory snapshot captures the parent's RAM as it is now, so a historical fork can never
	// succeed. Refuse it before operation or checkpoint contention, whose busy result would
	// incorrectly invite a retry. The check under admission below closes movement after this
	// preflight.
	head, err := parent.Head()
	if err != nil {
		return api.SnapshotRef{}, nil, err
	}
	if atSeq != head {
		return api.SnapshotRef{}, nil, fmt.Errorf("%w: harness %q requires %s, which can only fork at the log head (%d), not seq %d",
			ErrUnplaceable, desc.ID, desc.Capabilities.Resumability, head, atSeq)
	}
	if err := p.refuseDuringCheckpoint(parentUID); err != nil {
		return api.SnapshotRef{}, nil, err
	}
	// Exclude a local turn through the read-to-mark window. If another checkpoint already owns the
	// session, retain ErrCheckpointing rather than reporting its operation hold as ordinary traffic.
	operationRelease, err := p.trySessionLock(parentUID)
	if err != nil {
		if checkpointErr := p.refuseDuringCheckpoint(parentUID); checkpointErr != nil {
			return api.SnapshotRef{}, nil, checkpointErr
		}
		return api.SnapshotRef{}, nil, err
	}
	defer func() {
		if operationRelease != nil {
			operationRelease()
		}
	}()
	if err := p.refuseDuringCheckpoint(parentUID); err != nil {
		return api.SnapshotRef{}, nil, err
	}
	// Check the head BEFORE minting a fence. Minting is an autocommitted bump that supersedes any
	// in-flight writer, so doing it first would let a fork that is then REFUSED as unplaceable still
	// kill a turn racing on the parent — a request that changes nothing would leave the session worse
	// off than before it was asked.
	head, err = parent.Head()
	if err != nil {
		return api.SnapshotRef{}, nil, err
	}
	// A memory snapshot captures the parent's RAM as it is NOW, so it can only realize a fork taken
	// at the log head. Branching a stateful session at a historical seq would pair an old prefix with
	// present-day RAM; refuse — with no side effects at all — instead of producing that mismatch.
	if atSeq != head {
		return api.SnapshotRef{}, nil, fmt.Errorf("%w: harness %q requires %s, which can only fork at the log head (%d), not seq %d",
			ErrUnplaceable, desc.ID, desc.Capabilities.Resumability, head, atSeq)
	}
	// Refuse before the checkpoint mark, fence, snapshot, or journal write. A memory snapshot must
	// not capture RAM changed by a turn whose END is absent: Resume could otherwise run that turn
	// again and apply the mutation twice.
	recs, err := parent.Read(1)
	if err != nil {
		return api.SnapshotRef{}, nil, fmt.Errorf("placement: read parent journal: %w", err)
	}
	if len(recs) > 0 && recs[len(recs)-1].Seq != atSeq {
		return api.SnapshotRef{}, nil, fmt.Errorf("%w: parent advanced from seq %d to %d while the fork was being prepared", eventlog.ErrConflict, atSeq, recs[len(recs)-1].Seq)
	}
	if err := controller.ValidateCheckpointState(recs); err != nil {
		return api.SnapshotRef{}, nil, markJournalVerificationFailure(err)
	}
	// Atomically prevent a new stream from opening. The operation hold above excludes both running
	// turns and pre-journal connection preparation, so no stream is cancelled by Fork.
	if err := p.sessions.markCheckpoint(parentUID); err != nil {
		return api.SnapshotRef{}, nil, err
	}
	// The mark now excludes new local turns and competing checkpoints. Release ordinary operation
	// admission so calls during snapshot/fan-out keep the established ErrCheckpointing result.
	operationRelease()
	operationRelease = nil
	release := sync.OnceFunc(func() { p.sessions.endCheckpoint(parentUID) })
	// Lift the mark on every path but the one that hands release to the caller, a panic included:
	// a recovered panic in the runtime's Snapshot must not leave the parent refused for good.
	handedOff := false
	defer func() {
		if !handedOff {
			release()
		}
	}()
	if _, err := parent.NewFence(); err != nil {
		return api.SnapshotRef{}, nil, err
	}
	// A writer on another host could still have committed in the window before that fence landed.
	// Re-check now, while aborting is free: after the snapshot the parent is cold whether or not the
	// fork proceeds.
	if head, err = parent.Head(); err != nil {
		return api.SnapshotRef{}, nil, err
	}
	if atSeq != head {
		return api.SnapshotRef{}, nil, fmt.Errorf("%w: parent advanced from seq %d to %d while the fork was being prepared", eventlog.ErrConflict, atSeq, head)
	}
	// Mint the fence the record is written under now, and re-check the head while aborting is still
	// free. The local checkpoint mark excludes new streams; the second fence narrows the race with a
	// writer on another host.
	fence, err := parent.NewFence()
	if err != nil {
		return api.SnapshotRef{}, nil, err
	}
	if head, err = parent.Head(); err != nil {
		return api.SnapshotRef{}, nil, err
	}
	if atSeq != head {
		return api.SnapshotRef{}, nil, fmt.Errorf("%w: parent advanced from seq %d to %d while the fork was being prepared", eventlog.ErrConflict, atSeq, head)
	}
	// The snapshot must capture the compute the parent's turns ran on (or, for a parent that is
	// itself a fork child with no turn yet, the clone its FORK marker recorded). If that was replaced
	// under the same name, the replacement holds none of the parent's state, and every child cloned
	// from it would run without it: a child's own compute is a clone with its own instance, which its
	// FORK marker records in place of the parent's. Pass the instance the journal last recorded so
	// the backend refuses a replacement (api.ErrMemoryStateLost). The records already validated
	// above are the history the SUSPEND append below extends under its CAS on atSeq; this final head
	// check confirms that the append-only journal still has that head.
	rereadHead, err := parent.Head()
	if err != nil {
		return api.SnapshotRef{}, nil, fmt.Errorf("placement: read parent head: %w", err)
	}
	if rereadHead != atSeq {
		return api.SnapshotRef{}, nil, fmt.Errorf("%w: parent advanced from seq %d to %d while the fork was being prepared", eventlog.ErrConflict, atSeq, rereadHead)
	}
	// The parent's recorded checkpoint goes along, as in suspend, so a capture an earlier Snapshot
	// refused is not captured again and handed to the children.
	instance, _ := controller.LatestComputeInstance(recs, p.ranHere)
	ref, err := p.backend.Snapshot(ctx, api.Incarnation{ID: parentUID, ComputeInstance: instance,
		RecordedCheckpoint: recordedCheckpoint(recs, parentUID)}, api.SnapshotExternal)
	if err != nil {
		if errors.Is(err, api.ErrInvalidCheckpoint) {
			return api.SnapshotRef{}, nil, fmt.Errorf("%w: %w", ErrUnplaceable, err)
		}
		return api.SnapshotRef{}, nil, allocationStartError(ctx, err)
	}
	// A backend may refuse an unusable checkpoint inside Snapshot, leaving compute cold without a
	// ref. On success, record it before the Placer's independent cloneability check: SUSPEND keeps
	// the cold transition on the chain. CAS on atSeq — the seq the head check validated — rather
	// than a re-read head, so a writer that minted an even newer fence in the meantime aborts the
	// fork instead of silently widening the children's prefix past the RAM they were cloned from.
	if err := appendLifecycleAt(parent, atSeq, fence, api.Lifecycle{Kind: api.LifecycleSuspend, Snapshot: &ref}); err != nil {
		return api.SnapshotRef{}, nil, err
	}
	// Only now refuse an unusable checkpoint. A memory-capable runtime that yields no external handle
	// cannot clone, and cold-booting the children instead is the silent divergence this whole path
	// exists to prevent.
	if ref.ExternalURI == "" {
		return api.SnapshotRef{}, nil, fmt.Errorf("%w: runtime %q produced no external snapshot handle to clone from", ErrUnplaceable, desc.ID)
	}
	handedOff = true
	return ref, release, nil
}

// appendLifecycle mints a fresh fence and records a lifecycle event at the head observed afterward.
// Suspend holds the session guard across snapshot and append, so it cannot interrupt an Exec or
// Resume through the same guard. The fence still rejects stale writers outside that guard; a
// separate Registry or host can race this append and make it fail.
func appendLifecycle(log eventlog.Store, lc api.Lifecycle) error {
	fence, err := log.NewFence()
	if err != nil {
		return err
	}
	head, err := log.Head()
	if err != nil {
		return err
	}
	return appendLifecycleAt(log, head, fence, lc)
}

// appendLifecycleAt records a lifecycle event under the caller's fence, but only if the log head is
// still expectedLastSeq (single-writer CAS). It is the form to use when the caller already made a
// decision based on a specific head and must not have that decision invalidated underneath it. The
// fence is supplied rather than minted here so the caller can fence first and then observe a stable
// head.
func appendLifecycleAt(log eventlog.Store, expectedLastSeq, fence int64, lc api.Lifecycle) error {
	_, err := log.Append(expectedLastSeq, fence, api.Event{Kind: api.EventLifecycle, Lifecycle: &lc})
	return err
}

// startedTurns counts the turns the journal records as started that ran on this Placer, the
// inherited prefix of a forked child included: every EXECUTION_START, whether its turn completed,
// failed or was interrupted, since a turn that did not complete may still have changed the harness's
// state.
//
// A turn is attributed by the harness name its EXECUTION_START recorded (ranHere). A turn that cannot
// be attributed (a turn with no recorded name, a name this host does not serve, any turn on a Placer
// outside a Registry, or a legacy turn written before EXECUTION_START existed) is counted:
// undercounting would let a memory-tier backend cold-create compute for a session whose state it
// held, while overcounting can only refuse.
func (p *Placer) startedTurns(log eventlog.Store) (int, error) {
	recs, err := log.Read(1)
	if err != nil {
		return 0, fmt.Errorf("placement: read journal: %w", err)
	}
	n := 0
	inLegacyTurn := false
	for _, rec := range recs {
		ev := rec.Event
		switch {
		case ev.Kind == api.EventExecutionStart:
			inLegacyTurn = false
			recorded := ""
			if ev.ExecutionStart != nil {
				recorded = ev.ExecutionStart.Harness
			}
			if p.ranHere(recorded) {
				n++
			}
		case ev.ExecutionID == "" && isLegacyTurnEvent(ev.Kind):
			// A legacy turn has no EXECUTION_START: it is a run of events with no execution ID that
			// an END or ERROR closes, or that is still open at the tail.
			if !inLegacyTurn {
				n++
				inLegacyTurn = true
			}
			if ev.Kind == api.EventEnd || ev.Kind == api.EventError {
				inLegacyTurn = false
			}
		}
	}
	return n, nil
}

// isLegacyTurnEvent reports whether an event of kind k with no execution ID belongs to a turn written
// before EXECUTION_START existed (the kinds controller.legacyPrefix accepts, lifecycle excluded).
func isLegacyTurnEvent(k api.EventKind) bool {
	switch k {
	case api.EventInput, api.EventModelCall, api.EventOutput, api.EventToolCall,
		api.EventToolResult, api.EventUsage, api.EventEnd, api.EventError:
		return true
	}
	return false
}

// ranHere reports whether a turn recorded under the harness name recorded may have run on this
// Placer. In a Registry the answer is whether recorded resolves to this Placer, so a name that
// aliases it counts. A standalone Placer has one backend and no map from names to backends, so a
// turn recorded under any name may have run on it: every turn counts. Every case it cannot decide
// counts as this Placer's.
func (p *Placer) ranHere(recorded string) bool {
	if recorded == "" || p.registry == nil {
		return true
	}
	q, ok := p.registry.lookup(recorded)
	return !ok || q == p
}

// recordedCheckpoint is api.SessionSpec.RecordedCheckpoint: the ref of the session's own latest
// SUSPEND as recorded, including one with no ExternalURI (runtime/local's), or the zero SnapshotRef
// when it records none. It never returns lastSuspendRef's fallback, which no SUSPEND recorded.
func recordedCheckpoint(recs []eventlog.Record, sessionUID string) api.SnapshotRef {
	ref, _ := ownSuspendRef(recs, sessionUID)
	return ref
}

// lastSuspendRef returns the SnapshotRef from the most recent SUSPEND event THIS session wrote, or —
// when there is none (a crash mid-turn, not a clean suspend) — a trivial ref naming the session so a
// filesystem-only backend re-provisions and replays the journal.
//
// The ownership check is load-bearing: a forked child inherits its parent's log prefix verbatim, so a
// parent checkpoint can sit in the child's history. Restore keys off SnapshotRef.Local (the actor
// handle), so accepting an inherited ref would restore the PARENT's incarnation under the child's
// session — two sessions bound to one actor. Every backend records its own session UID in Local, so
// a ref that names another session is history, not this session's checkpoint.
func lastSuspendRef(recs []eventlog.Record, sessionUID string) api.SnapshotRef {
	if ref, ok := ownSuspendRef(recs, sessionUID); ok {
		return ref
	}
	return api.SnapshotRef{Local: sessionUID}
}

// ownSuspendRef returns the SnapshotRef of the most recent SUSPEND event THIS session wrote and
// true, or the zero SnapshotRef and false when it wrote none (see lastSuspendRef for why a ref
// naming another session is skipped).
func ownSuspendRef(recs []eventlog.Record, sessionUID string) (api.SnapshotRef, bool) {
	for i := len(recs) - 1; i >= 0; i-- {
		ev := recs[i].Event
		if ev.Kind == api.EventLifecycle && ev.Lifecycle != nil && ev.Lifecycle.Kind == api.LifecycleSuspend && ev.Lifecycle.Snapshot != nil {
			if ev.Lifecycle.Snapshot.Local != sessionUID {
				continue // inherited from a forked-from parent, not this session's checkpoint
			}
			return *ev.Lifecycle.Snapshot, true
		}
	}
	return api.SnapshotRef{}, false
}

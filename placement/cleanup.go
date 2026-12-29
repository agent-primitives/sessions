package placement

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/agent-primitives/sessions/api"
	"github.com/agent-primitives/sessions/eventlog"
	"github.com/agent-primitives/sessions/internal/callerctx"
)

// allocationRecorder is optional so standalone event logs retain their existing behavior.
// Durable logs record an unresolved operation before compute I/O.
type allocationRecorder interface {
	BeginAllocation(ctx context.Context, backend, operation string) (string, error)
	ConfirmAllocation(ctx context.Context, attempt string, in api.Incarnation) error
}

// plannedAllocationRecorder is optional too: a journal with it also records an owned backend's
// resource plan. Without it the attempt is recorded as before, with no plan.
type plannedAllocationRecorder interface {
	BeginPlannedAllocation(ctx context.Context, backend, operation string, resources ...api.CleanupResource) (string, error)
}

// forkAllocationRecorder records a fork child's plan without publishing the child. A child journal
// without it forks untracked, as a journal without the allocation methods runs (STORE-7).
type forkAllocationRecorder interface {
	BeginUnpublishedAllocation(ctx context.Context, backend, operation string, resources ...api.CleanupResource) (string, error)
	ConfirmAllocation(ctx context.Context, attempt string, in api.Incarnation) error
}

func cleanupOperation(operation string) api.CleanupOperation {
	switch operation {
	case "create":
		return api.CleanupCreate
	case "restore":
		return api.CleanupRestore
	case "fork":
		return api.CleanupFork
	default:
		return api.CleanupOperation(operation)
	}
}

// allocate runs effect, the runtime call, between recording the attempt and confirming it.
// afterEffect, when set, sees effect's result before the confirmation, which can fail.
func (p *Placer) allocate(ctx context.Context, log eventlog.Store, sessionUID, operation string,
	effect func() (api.Incarnation, error), afterEffect func(api.Incarnation, error),
) (api.Incarnation, error) {
	recorder, tracked := log.(allocationRecorder)
	if !tracked {
		in, err := effect()
		if afterEffect != nil {
			afterEffect(in, err)
		}
		return in, allocationStartError(ctx, err)
	}
	key := ""
	planned, owned := log.(plannedAllocationRecorder)
	var attempt string
	var err error
	if cleanup, ok := p.backend.(api.ResourceCleanupRuntime); ok && owned && cleanup.CleanupKey() != "" {
		key = cleanup.CleanupKey()
		resources := append([]api.CleanupResource(nil), cleanup.CleanupResources(cleanupOperation(operation), sessionUID)...)
		if err := api.ValidateCleanupPlan(resources); err != nil {
			return api.Incarnation{}, allocationStartError(ctx, fmt.Errorf("placement: %s allocation plan: %w", operation, err))
		}
		attempt, err = planned.BeginPlannedAllocation(ctx, key, operation, resources...)
	} else {
		owned = false
		if cleanup, ok := p.backend.(api.CleanupRuntime); ok {
			key = cleanup.CleanupKey()
		}
		attempt, err = recorder.BeginAllocation(ctx, key, operation)
	}
	if err != nil {
		return api.Incarnation{}, allocationStartError(ctx, fmt.Errorf("placement: begin %s allocation: %w", operation, err))
	}
	in, effectErr := effect()
	if afterEffect != nil {
		afterEffect(in, effectErr)
	}
	// Legacy handle cleanup keeps its existing success-only confirmation. Identity-bearing cleanup
	// must also confirm a UID returned with an error, because the control-plane effect may have landed.
	if effectErr != nil && !owned {
		return in, allocationStartError(ctx, effectErr)
	}
	confirmCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 5*time.Second)
	defer cancel()
	confirmErr := recorder.ConfirmAllocation(confirmCtx, attempt, confirmable(in, effectErr))
	if confirmErr != nil {
		wrapped := fmt.Errorf("placement: confirm %s allocation: %w", operation, confirmErr)
		if effectErr != nil {
			return in, errors.Join(allocationStartError(ctx, effectErr), wrapped)
		}
		return in, wrapped
	}
	return in, allocationStartError(ctx, effectErr)
}

// rollbackTimeout bounds exact release for one child of an aborted fan-out.
const rollbackTimeout = 30 * time.Second

type forkAllocation struct {
	plan     []api.CleanupResource
	evidence api.CleanupEvidence
}

// Each child gets its own detached budget. No release receipt is written; unresolved ownership
// remains recorded and a teardown failure does not replace the primary fork failure.
func (p *Placer) rollbackFork(ctx context.Context, key string, children []forkAllocation) {
	releaser, ok := p.backend.(api.ResourceReleaseRuntime)
	if !ok || key == "" {
		return
	}
	for _, child := range children {
		childCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), rollbackTimeout)
		child.release(childCtx, releaser, key)
		cancel()
	}
}

func (child forkAllocation) release(ctx context.Context, releaser api.ResourceReleaseRuntime, key string) {
	planned := make(map[string]string, len(child.plan))
	for _, resource := range child.plan {
		planned[resource.Reference] = resource.Borrower
	}
	observed := make(map[string]api.CleanupResource)
	for _, resource := range child.evidence.Resources() {
		if borrower, ok := planned[resource.Reference]; !ok || borrower != resource.Borrower {
			return
		}
		observed[resource.Reference] = resource
	}
	// The plan is acyclic. Cache success and failure so shared borrowers are attempted once.
	results := make(map[string]bool, len(observed))
	var release func(string) bool
	release = func(ref string) bool {
		if result, attempted := results[ref]; attempted {
			return result
		}
		resource, known := observed[ref]
		result := known && (resource.Borrower == "" || release(resource.Borrower)) &&
			releaser.ReleaseResource(ctx, key, resource) == nil
		results[ref] = result
		return result
	}
	for _, resource := range child.plan {
		release(resource.Reference)
	}
}

// confirmable is what placement confirms. A failed call confirms only the UIDs it proved; without
// the session handle the journal cannot mistake it for a success that created nothing.
func confirmable(in api.Incarnation, err error) api.Incarnation {
	if err != nil {
		return api.Incarnation{Cleanup: in.Cleanup}
	}
	return in
}

// CallerContextError records the caller's outcome at failure, independently of any
// context error in Cause. Both causes remain available to direct Go callers.
// Error omits backend diagnostics: caller context statuses are not INTERNAL and
// therefore do not pass through the authorization sanitizer.
type CallerContextError struct {
	CallerErr error
	Cause     error
}

func (e *CallerContextError) Error() string {
	return fmt.Sprintf("%v: %v", ErrAdmissionInterrupted, e.CallerErr)
}
func (e *CallerContextError) Unwrap() []error {
	return []error{ErrAdmissionInterrupted, e.CallerErr, e.Cause}
}

// callerContextError records cancellation at the operation boundary that returned err. Callers
// apply it before any later persistence or cleanup so those failures keep their own classification.
func callerContextError(ctx context.Context, err error) error {
	if err != nil && ctx.Err() != nil {
		return &CallerContextError{CallerErr: ctx.Err(), Cause: err}
	}
	return err
}

// Only the caller's context during start is an admission interruption. Confirmation uses an
// independent deadline. A runtime that tears down before returning marks a failure the caller was
// still live for, so a context that ended during that teardown does not replace the primary failure.
func allocationStartError(ctx context.Context, err error) error {
	if callerctx.LiveAtFailure(err) {
		return err
	}
	return callerContextError(ctx, err)
}

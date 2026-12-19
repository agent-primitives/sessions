package controller

import (
	"errors"
	"fmt"

	"github.com/agent-primitives/sessions/api"
	"github.com/agent-primitives/sessions/eventlog"
)

// ErrUnsafeMemoryResume refuses re-entry into an interrupted memory-tier execution. Retained
// RAM may already include mutations made before the last journal write; serving recorded effects
// cannot undo them. An owned, decided, unreceipted approval gate has a separate continuation
// contract (APR-16), not ordinary prefix re-drive.
var ErrUnsafeMemoryResume = errors.New("controller: interrupted memory-tier execution cannot be safely re-entered")

// ValidateResumeState verifies records and preflights memory-tier recovery without fencing,
// writing, or touching compute. Placement calls it before Restore; Controller.Resume repeats the
// classification against its own verified journal and supplied harness. A pending approval can
// still park or repair its request without running the harness. A successful preflight is not a
// lease or permission to skip the controller's checks.
func ValidateResumeState(records []eventlog.Record, desc api.Descriptor) error {
	if err := verifyRecords("", records); err != nil {
		return err
	}
	if desc.Capabilities.Resumability != api.ResumabilityRequiresMemorySnapshot {
		return nil
	}
	events := make([]api.Event, 0, len(records))
	for _, record := range records {
		events = append(events, record.Event)
	}
	executions, err := recordedExecutions(events)
	if err != nil {
		return err
	}
	scan, err := scanApprovalRecords(records, 0)
	if err != nil {
		return err
	}
	execution, err := pendingResumeExecution(events, executions)
	if err != nil || execution == nil {
		return err
	}
	if state := scan.selected; state != nil && state.ExecutionID == execution.id && state.Receipt == nil {
		if state.Inherited {
			return ErrInheritedToolIntent
		}
		if state.Decision == nil {
			return nil // request repair or park, never Run
		}
	}
	if err := checkInheritedResumeTools(events, execution); err != nil {
		return err
	}
	return validateMemoryResume(execution, scan.selected, desc)
}

func validateMemoryResume(execution *recordedExecution, state *ApprovalState, desc api.Descriptor) error {
	if desc.Capabilities.Resumability != api.ResumabilityRequiresMemorySnapshot {
		return nil
	}
	if execution.legacyEnd == 0 && state != nil && state.ExecutionID == execution.id &&
		!state.Inherited && state.Decision != nil && state.Receipt == nil {
		_, err := memoryResumeGate(execution.stream, state, execution.id)
		return err
	}
	return ErrUnsafeMemoryResume
}

// memoryResumeGate validates APR-16's effect boundary for both preflight and sink positioning.
func memoryResumeGate(stream []api.Event, state *ApprovalState, executionID string) (int, error) {
	gate := -1
	for i, ev := range stream {
		if ev.Kind == api.EventToolCall && ev.ToolCall != nil && ev.ToolCall.ID == state.Call.ID && ev.ToolCall.Mediation == api.MediationRequiresApproval {
			gate = i
		}
	}
	if gate < 0 || gate+3 != len(stream) || stream[gate+1].Kind != api.EventApprovalRequest || stream[gate+2].Kind != api.EventApprovalResult {
		return 0, fmt.Errorf("%w: execution %q approval gate %q is not the recorded tail", ErrInvalidExecutionLog, executionID, state.Call.ID)
	}
	return gate, nil
}

func checkInheritedResumeTools(events []api.Event, execution *recordedExecution) error {
	unresolvedTools, inheritedTools := 0, 0
	var precedingCall *api.ToolCall
	precedingInherited := false
	for _, event := range events[execution.start:] {
		if event.Kind == api.EventLifecycle && event.Lifecycle != nil && event.Lifecycle.Kind == api.LifecycleFork {
			inheritedTools = unresolvedTools
			precedingInherited = precedingCall != nil
		}
		if event.ExecutionID != execution.id {
			continue
		}
		switch event.Kind {
		case api.EventToolCall:
			unresolvedTools++
			precedingCall = event.ToolCall
			precedingInherited = false
		case api.EventToolResult:
			if precedingCall != nil && event.Result != nil && event.Result.ID == precedingCall.ID {
				unresolvedTools--
				if precedingInherited {
					inheritedTools--
				}
			}
			precedingCall = nil
		case api.EventModelCall, api.EventOutput, api.EventUsage:
			precedingCall = nil
		}
	}
	if inheritedTools > 0 {
		return fmt.Errorf("%w: execution %q", ErrInheritedToolIntent, execution.id)
	}
	return nil
}

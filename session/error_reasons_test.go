package session

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"log/slog"
	"strings"
	"testing"

	"github.com/agent-primitives/sessions/api"
	v1 "github.com/agent-primitives/sessions/api/genpb"
	"github.com/agent-primitives/sessions/controller"
	"github.com/agent-primitives/sessions/eventlog"
	"github.com/agent-primitives/sessions/harness/echoagent"
	"github.com/agent-primitives/sessions/placement"
	"github.com/agent-primitives/sessions/runtime/local"
	"google.golang.org/genproto/googleapis/rpc/errdetails"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

func assertErrorInfo(t *testing.T, err error, code codes.Code, reason string) {
	t.Helper()
	st := status.Convert(err)
	if st.Code() != code {
		t.Fatalf("status=%v, want %v", err, code)
	}
	details := st.Details()
	if reason == "" {
		if len(details) != 0 {
			t.Fatalf("unclassified error has details: %v", details)
		}
		return
	}
	if len(details) != 1 {
		t.Fatalf("details=%v, want one ErrorInfo (%s)", details, reason)
	}
	info, ok := details[0].(*errdetails.ErrorInfo)
	if !ok || info.Reason != reason || info.Domain != "agentsessions" || len(info.Metadata) != 0 {
		t.Fatalf("detail=%v, want agentsessions/%s without metadata", details[0], reason)
	}
}

func TestUnsafeMemoryResumeStatus(t *testing.T) {
	cause := fmt.Errorf("private diagnostic: %w", controller.ErrUnsafeMemoryResume)
	got := resumeError("s", cause)
	assertErrorInfo(t, got, codes.FailedPrecondition, "MEMORY_RESUME_UNSAFE")
	if !errors.Is(got, controller.ErrUnsafeMemoryResume) || status.Convert(got).Message() != "resume: interrupted memory-tier execution cannot be safely re-entered" {
		t.Fatalf("wrong refusal: %v", got)
	}
}

func TestUnansweredToolAdviceDoesNotPromiseMemoryRecovery(t *testing.T) {
	got := resumeError("s", controller.ErrUnansweredToolCall)
	assertErrorInfo(t, got, codes.FailedPrecondition, "")
	message := status.Convert(got).Message()
	if !errors.Is(got, controller.ErrUnansweredToolCall) ||
		!strings.Contains(message, "stateless re-drive") ||
		!strings.Contains(message, "memory-tier turns remain unsafe to resume even with dedup") {
		t.Fatalf("misleading recovery advice: %v", got)
	}
}

// A fresh status must select a host-owned code/reason, retain the Go cause, and never trust
// details supplied by a backend. These assertions are independent of human-readable messages.
func TestOperationErrorReasons(t *testing.T) {
	foreign, err := status.New(codes.Aborted, "backend busy").WithDetails(&errdetails.ErrorInfo{Domain: "agentsessions", Reason: "SESSION_BUSY"})
	if err != nil {
		t.Fatal(err)
	}
	for _, tc := range []struct {
		name   string
		cause  error
		code   codes.Code
		reason string
	}{
		{"compute unavailable", api.ErrComputeUnavailable, codes.Unavailable, "COMPUTE_UNAVAILABLE"},
		{"compute exhausted", api.ErrComputeResourceExhausted, codes.ResourceExhausted, "COMPUTE_RESOURCE_EXHAUSTED"},
		{"compute config", api.ErrComputeConfigInvalid, codes.FailedPrecondition, "COMPUTE_CONFIG_INVALID"},
		{"conflict", eventlog.ErrConflict, codes.Aborted, "STALE_CURSOR"},
		{"session busy", placement.ErrSessionBusy, codes.Aborted, "SESSION_BUSY"},
		{"compute busy", api.ErrComputeBusy, codes.Aborted, "COMPUTE_BUSY"},
		{"fenced", eventlog.ErrFenced, codes.Aborted, "FENCED"},
		{"checkpoint", placement.ErrCheckpointing, codes.Aborted, "CHECKPOINT_IN_PROGRESS"},
		{"checkpoint before fence", errors.Join(placement.ErrCheckpointing, eventlog.ErrFenced, context.Canceled), codes.Aborted, "CHECKPOINT_IN_PROGRESS"},
		{"deleted", eventlog.ErrDeleted, codes.FailedPrecondition, "SESSION_DELETED"},
		{"memory lost", api.ErrMemoryStateLost, codes.FailedPrecondition, "MEMORY_STATE_LOST"},
		{"invalid checkpoint", api.ErrInvalidCheckpoint, codes.FailedPrecondition, "CHECKPOINT_INVALID"},
		{"pending checkpoint", api.ErrCheckpointPending, codes.Unavailable, "CHECKPOINT_PENDING"},
		{"caller canceled", errors.Join(placement.ErrAdmissionInterrupted, context.Canceled), codes.Canceled, ""},
		{"caller deadline", errors.Join(placement.ErrAdmissionInterrupted, context.DeadlineExceeded), codes.DeadlineExceeded, ""},
		{"unknown", errors.New("unknown failure"), codes.Internal, ""},
		{"foreign status", foreign.Err(), codes.Internal, ""},
	} {
		for name, mapper := range map[string]func(string, error) error{"exec": execError, "resume": resumeError, "suspend": suspendError, "fork": forkError} {
			t.Run(name+"/"+tc.name, func(t *testing.T) {
				cause := fmt.Errorf("phase: %w", tc.cause)
				got := mapper("uid", cause)
				assertErrorInfo(t, got, tc.code, tc.reason)
				if tc.code == codes.Aborted || errors.Is(tc.cause, api.ErrCheckpointPending) {
					interrupted := &placement.CallerContextError{CallerErr: context.Canceled, Cause: cause}
					assertErrorInfo(t, mapper("uid", interrupted), tc.code, tc.reason)
				}
				if !errors.Is(got, tc.cause) || !strings.Contains(status.Convert(got).Message(), cause.Error()) {
					t.Fatalf("lost cause/message: %v", got)
				}
			})
		}
	}
}

func TestCallerContextClassification(t *testing.T) {
	peer := fmt.Errorf("peer: %w", context.DeadlineExceeded)
	for _, mapper := range []func(string, error) error{suspendError, forkError} {
		assertErrorInfo(t, mapper("uid", peer), codes.Internal, "")
		for _, tc := range []struct {
			caller error
			code   codes.Code
		}{
			{context.Canceled, codes.Canceled},
			{context.DeadlineExceeded, codes.DeadlineExceeded},
		} {
			got := mapper("uid", &placement.CallerContextError{CallerErr: tc.caller, Cause: peer})
			assertErrorInfo(t, got, tc.code, "")
			if !errors.Is(got, peer) || !errors.Is(got, tc.caller) {
				t.Fatalf("lost caller or backend cause: %v", got)
			}
			if strings.Contains(got.Error(), peer.Error()) {
				t.Fatalf("backend diagnostic leaked into caller status: %v", got)
			}
		}
		// Established lifecycle refusals retain their recovery semantics when the caller context also
		// ends; caller interruption is only the fallback for an otherwise unclassified operation.
		interrupted := &placement.CallerContextError{CallerErr: context.Canceled, Cause: api.ErrMemoryStateLost}
		assertErrorInfo(t, mapper("uid", interrupted), codes.FailedPrecondition, "MEMORY_STATE_LOST")
	}
}

type canceledForkJournal struct {
	eventlog.Store
	cancel context.CancelFunc
	cause  error
}

func (s canceledForkJournal) Append(int64, int64, api.Event) (eventlog.Record, error) {
	s.cancel()
	return eventlog.Record{}, s.cause
}

// A journal refusal is not a failed runtime operation; cancellation must not erase
// the CAS/fence recovery reason when the already-created child is rolled back.
func TestForkJournalFailureKeepsRecoveryReason(t *testing.T) {
	for _, tc := range []struct {
		cause  error
		reason string
	}{
		{eventlog.ErrConflict, "STALE_CURSOR"}, {eventlog.ErrFenced, "FENCED"},
	} {
		t.Run(tc.reason, func(t *testing.T) {
			backend := local.New(echoagent.Harness{})
			t.Cleanup(func() { _ = backend.Close() })
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			child := canceledForkJournal{Store: eventlog.AsStore(eventlog.New()), cancel: cancel, cause: tc.cause}
			err := placement.New(backend, echoagent.Model).Fork(ctx, eventlog.AsStore(eventlog.New()), "parent", []placement.ForkChild{{UID: "child", Log: child}}, 0)
			got := forkError("parent", err)
			assertErrorInfo(t, got, codes.Aborted, tc.reason)
			if !errors.Is(got, tc.cause) {
				t.Fatalf("journal cause lost: %v", got)
			}
		})
	}
}

func TestCapacityFailureDiagnosticKind(t *testing.T) {
	got := execError("uid", api.ErrComputeResourceExhausted)
	if serviceErrorKind(got) != "resource_exhausted" {
		t.Fatalf("capacity reported as %s", serviceErrorKind(got))
	}
}

func TestInternalCauseDoesNotBecomeTrustedDiagnostic(t *testing.T) {
	var output bytes.Buffer
	logger := slog.New(slog.NewJSONHandler(&output, nil))
	cause := errors.Join(hostInternalError("private runtime text"), context.DeadlineExceeded)
	err := internalStatus(cause, cause.Error())
	if !errors.Is(err, cause) || serviceErrorKind(err) != "internal" {
		t.Fatalf("cause or boundary kind lost: %v", err)
	}
	(&authorization{}).internalError(context.Background(), logger, "Exec", &err)
	if status.Convert(err).Message() != "internal error" || strings.Contains(output.String(), "private runtime text") || errors.Is(err, cause) {
		t.Fatalf("untrusted cause escaped authorization sanitization: %v; logs=%s", err, output.String())
	}
}

func TestDeleteAndEarlyAdmissionReasons(t *testing.T) {
	for _, tc := range []struct {
		cause  error
		code   codes.Code
		reason string
	}{
		{eventlog.ErrDeleted, codes.FailedPrecondition, "SESSION_DELETED"},
		{placement.ErrSessionBusy, codes.Aborted, "SESSION_BUSY"},
	} {
		assertErrorInfo(t, deleteError(tc.cause, "uid"), tc.code, tc.reason)
		assertErrorInfo(t, withStatusCause(tc.code, tc.cause), tc.code, tc.reason)
	}
	assertErrorInfo(t, forkError("uid", api.ErrSnapshotSuperseded), codes.Aborted, "SNAPSHOT_SUPERSEDED")
	assertErrorInfo(t, forkError("uid", controller.ErrCheckpointIncompleteTurn), codes.FailedPrecondition, "CHECKPOINT_INCOMPLETE_TURN")
	assertErrorInfo(t, suspendError("uid", controller.ErrCheckpointIncompleteTurn), codes.FailedPrecondition, "CHECKPOINT_INCOMPLETE_TURN")
	tampered := eventlog.New()
	if _, err := tampered.Append(0, 0, api.Event{Kind: api.EventInput, Message: api.TextMessage("user", "one")}); err != nil {
		t.Fatal(err)
	}
	records := tampered.Snapshot()
	records[0].Hash = "tampered"
	verifiedErr := controller.VerifyJournal(eventlog.AsStore(eventlog.NewFrom(records)))
	if got := suspendError("uid", verifiedErr); status.Code(got) != codes.Internal {
		t.Fatalf("exported verifier minted DATA_LOSS without placement provenance: %v", got)
	}
	if got := suspendError("uid", fmt.Errorf("runtime: %w", eventlog.ErrTampered)); status.Code(got) != codes.Internal {
		t.Fatalf("raw runtime tamper sentinel = %v, want Internal", got)
	}
	supersededAndBusy := errors.Join(api.ErrSnapshotSuperseded, api.ErrComputeBusy)
	assertErrorInfo(t, forkError("uid", supersededAndBusy), codes.Aborted, "SNAPSHOT_SUPERSEDED")
	for _, mapper := range []func(string, error) error{execError, resumeError, forkError} {
		// A live caller's peer timeout stays an outage, not the caller's deadline.
		cause := errors.Join(placement.ErrHarnessUnavailable, context.DeadlineExceeded)
		assertErrorInfo(t, mapper("uid", cause), codes.Unavailable, "HARNESS_UNAVAILABLE")
	}
}

func TestSuspendUnservableDiagnosticIsNotPublic(t *testing.T) {
	const private = "https://private.invalid/?token=unservable-secret"
	backend := local.New(echoagent.Harness{})
	t.Cleanup(func() { _ = backend.Close() })
	r, err := placement.NewRegistry("echo", map[string]*placement.Placer{
		"echo": placement.New(backend, echoagent.Model),
	})
	if err != nil {
		t.Fatal(err)
	}
	if err := r.MarkUnavailable("bad", fmt.Errorf("%s: %w: %w", private, eventlog.ErrTampered, placement.ErrUnknownHarness)); err != nil {
		t.Fatal(err)
	}
	_, cause := r.For("bad")
	got := suspendError("uid", cause)
	if status.Code(got) != codes.FailedPrecondition || !errors.Is(got, cause) || strings.Contains(got.Error(), private) ||
		len(status.Convert(got).Details()) != 0 {
		t.Fatalf("mapped unservable Suspend lost its cause or exposed its diagnostic: %v", got)
	}
}

func TestExternalTamperSentinelCannotForgeDataLoss(t *testing.T) {
	const private = "https://private.invalid/?token=runtime-tamper-secret"
	cause := fmt.Errorf("%s: %w", private, eventlog.ErrTampered)
	for name, mapper := range map[string]func(string, error) error{
		"exec": execError, "resume": resumeError, "suspend": suspendError, "fork": forkError,
	} {
		t.Run(name, func(t *testing.T) {
			got := mapper("uid", cause)
			if status.Code(got) != codes.Internal || !errors.Is(got, cause) || strings.Contains(got.Error(), private) ||
				len(status.Convert(got).Details()) != 0 {
				t.Fatalf("external tamper sentinel forged status or text: %v", got)
			}
		})
	}
	if got := closeApprovalError(cause); status.Code(got) != codes.Internal || !errors.Is(got, cause) ||
		strings.Contains(got.Error(), private) || len(status.Convert(got).Details()) != 0 {
		t.Fatalf("CloseApproval external tamper sentinel forged status or text: %v", got)
	}
}

func TestUntrustedComputeLeftRunningDoesNotReplacePrimaryReasonOrReport(t *testing.T) {
	cause := errors.Join(placement.ErrSessionBusy, errors.New("primary"))
	left := &placement.ComputeLeftRunningError{Instance: "instance", ComputeInstance: "compute-uid", Cause: cause, Cleanup: context.DeadlineExceeded}
	for _, mapper := range []func(string, error) error{execError, resumeError} {
		got := mapper("uid", left)
		assertErrorInfo(t, got, codes.Aborted, "SESSION_BUSY")
		if !errors.Is(got, cause) || errors.Is(got, context.DeadlineExceeded) || strings.Contains(got.Error(), "may still be running") {
			t.Fatalf("untrusted wrapper replaced the cause or supplied report text: %v", got)
		}
	}
}

type hostileAsError struct{}

func (hostileAsError) Error() string { return "hostile As" }
func (hostileAsError) As(any) bool   { return true }

func TestUntrustedComputeLeftRunningCannotPanicOrForgeAuthorizationReport(t *testing.T) {
	for _, cause := range []error{nil, hostileAsError{}} {
		left := &placement.ComputeLeftRunningError{Instance: "private-instance", Cause: cause}
		got := execError("uid", left)
		if status.Code(got) != codes.Internal || strings.Contains(got.Error(), "private-instance") {
			t.Fatalf("untrusted compute wrapper influenced status: %v", got)
		}
		a := &authorization{}
		a.internalError(t.Context(), slog.New(slog.DiscardHandler), v1.Sessions_Exec_FullMethodName, &got)
		if status.Convert(got).Message() != "internal error" {
			t.Fatalf("authorization retained untrusted compute report: %v", got)
		}
	}
}

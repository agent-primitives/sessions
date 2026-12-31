package placement

import (
	"context"
	"errors"
	"slices"
	"testing"

	"github.com/agent-primitives/sessions/api"
	"github.com/agent-primitives/sessions/eventlog"
	"github.com/agent-primitives/sessions/harness/echoagent"
)

type releaseForkBackend struct {
	*allocationBackend
	missingBorrower, conflictingEvidence bool
	actorErr, tagErr                     error
	released                             []string
}

func (*releaseForkBackend) CleanupKey() string { return "fork-key" }
func (*releaseForkBackend) CleanupResources(_ api.CleanupOperation, child string) []api.CleanupResource {
	return []api.CleanupResource{{Reference: child + "/tag", Borrower: child + "/actor"}, {Reference: child + "/actor"}}
}
func (b *releaseForkBackend) Fork(_ context.Context, _ api.SnapshotRef, opts api.ForkOpts) (api.Incarnation, error) {
	plan := b.CleanupResources(api.CleanupFork, opts.ChildSessionUID)
	if b.missingBorrower {
		plan = plan[:1]
	}
	if b.conflictingEvidence {
		plan[0].Borrower = ""
	}
	for i := range plan {
		plan[i].UID = "uid:" + plan[i].Reference
	}
	evidence, err := api.NewCleanupEvidence(plan)
	return api.Incarnation{ID: opts.ChildSessionUID, Cleanup: evidence}, err
}
func (b *releaseForkBackend) ReleaseResource(_ context.Context, key string, resource api.CleanupResource) error {
	if key != b.CleanupKey() || resource.UID != "uid:"+resource.Reference {
		return errors.New("incorrect release identity")
	}
	b.released = append(b.released, resource.Reference)
	if resource.Borrower == "" {
		return b.actorErr
	}
	return b.tagErr
}
func (*releaseForkBackend) Stop(context.Context, api.Incarnation) error {
	panic("fork rollback used Stop")
}

type releaseForkLog struct {
	eventlog.Store
	confirmErr, copyErr error
}

func (*releaseForkLog) BeginUnpublishedAllocation(context.Context, string, string, ...api.CleanupResource) (string, error) {
	return "attempt", nil
}
func (l *releaseForkLog) ConfirmAllocation(context.Context, string, api.Incarnation) error {
	return l.confirmErr
}
func (l *releaseForkLog) Append(seq, fence int64, event api.Event) (eventlog.Record, error) {
	if l.copyErr != nil {
		return eventlog.Record{}, l.copyErr
	}
	return l.Store.Append(seq, fence, event)
}

func TestForkRollbackReleaseProof(t *testing.T) {
	fault := errors.New("fork fault")
	first := []string{"one/actor", "one/tag"}
	both := append(slices.Clone(first), "two/actor", "two/tag")
	for _, tc := range []struct {
		name                                                                                         string
		singleChild                                                                                  bool
		failConfirm, failCopy, missingBorrower, conflictingEvidence, failActor, failTag, unsupported bool
		want                                                                                         []string
	}{
		{name: "publish", want: both},
		{name: "copy", failCopy: true, want: both},
		{name: "confirm", failConfirm: true, want: both},
		{name: "single child confirm", singleChild: true, failConfirm: true, want: first},
		{name: "missing borrower", missingBorrower: true},
		{name: "evidence disagrees with plan", conflictingEvidence: true},
		{name: "unresolved actor", failActor: true, want: []string{"one/actor", "two/actor"}},
		{name: "unresolved tag", failTag: true, want: both},
		{name: "unsupported", unsupported: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			plainLog := func() eventlog.Store { return eventlog.AsStore(eventlog.New()) }
			last := &releaseForkLog{Store: plainLog()}
			children := []ForkChild{{UID: "one", Log: last}}
			if !tc.singleChild {
				children[0].Log = &releaseForkLog{Store: plainLog()}
				children = append(children, ForkChild{UID: "two", Log: last})
			}
			backend := &releaseForkBackend{allocationBackend: &allocationBackend{}, missingBorrower: tc.missingBorrower, conflictingEvidence: tc.conflictingEvidence}
			if tc.failConfirm {
				last.confirmErr = fault
			}
			if tc.failCopy {
				last.copyErr = fault
			}
			if tc.failActor {
				backend.actorErr = errors.New("actor UID mismatch")
			}
			if tc.failTag {
				backend.tagErr = errors.New("tag UID mismatch")
			}
			var rt Backend = backend
			if tc.unsupported {
				rt = struct {
					Backend
					api.ResourceCleanupRuntime
				}{backend, backend}
			}
			published := false
			publish := func() error { published = true; return fault }
			err := New(rt, echoagent.Model).ForkAndPublish(t.Context(), plainLog(), "parent", children, 0, nil, publish, nil)
			if !errors.Is(err, fault) || published == (tc.failConfirm || tc.failCopy) || !slices.Equal(backend.released, tc.want) {
				t.Fatalf("err=%v publish called=%t released=%v; want primary fault and releases %v", err, published, backend.released, tc.want)
			}
		})
	}
}

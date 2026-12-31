package substrate_test

import (
	"context"
	"errors"
	"testing"

	"github.com/agent-primitives/sessions/api"
	"github.com/agent-primitives/sessions/runtime/substrate"
)

type releaseRuntime interface {
	ReleaseResource(context.Context, string, api.CleanupResource) error
}
type actorOnlyControl struct {
	substrate.ControlClient
	delete func(context.Context, substrate.ActorRef, string) error
}

func (m actorOnlyControl) DeleteActorUID(ctx context.Context, ref substrate.ActorRef, uid string) error {
	return m.delete(ctx, ref, uid)
}

type exactControl struct {
	*mockCloner
	actorErr, tagDeleteErr error
	actorUID, tagUID       string
	releases               []string
}

func (m *exactControl) DeleteActorUID(ctx context.Context, ref substrate.ActorRef, uid string) error {
	m.releases = append(m.releases, "actor:"+uid)
	if m.actorErr != nil {
		return m.actorErr
	}
	if m.actorUID != "" && m.actorUID != uid {
		return errors.New("UID conflict")
	}
	delete(m.actors, ref.Name)
	return nil
}
func (m *exactControl) DeleteTagUID(ctx context.Context, ref substrate.SnapshotID, uid string) error {
	m.releases = append(m.releases, "tag:"+uid)
	if m.tagDeleteErr != nil {
		return m.tagDeleteErr
	}
	if m.tagUID != "" && m.tagUID != uid {
		return errors.New("UID conflict")
	}
	return nil
}

func TestExactReleaseBoundary(t *testing.T) {
	m := &exactControl{mockCloner: newClonerWithSuspendedParent()}
	b := newMemoryBackend(m, key)
	r, ok := any(b).(releaseRuntime)
	if !ok {
		t.Fatal("missing exact release SPI")
	}
	plan := b.CleanupResources(api.CleanupFork, "child")
	for _, tc := range []struct {
		name, key string
		resource  api.CleanupResource
	}{
		{"empty key", "", api.CleanupResource{Reference: plan[1].Reference, UID: "actor"}},
		{"wrong key", "other", api.CleanupResource{Reference: plan[1].Reference, UID: "actor"}},
		{"empty UID", "key", api.CleanupResource{Reference: plan[1].Reference}},
		{"malformed", "key", api.CleanupResource{Reference: "substrate:v1:actor:bad:bad", UID: "actor"}},
		{"version", "key", api.CleanupResource{Reference: "substrate:v2:actor:c3BhY2U:Y2hpbGQ", UID: "actor"}},
		{"kind", "key", api.CleanupResource{Reference: "substrate:v1:template:c3BhY2U:Y2hpbGQ", UID: "actor"}},
		{"scope", "key", api.CleanupResource{Reference: "substrate:v1:actor:b3RoZXI:Y2hpbGQ", UID: "actor"}},
		{"noncanonical", "key", api.CleanupResource{Reference: "substrate:v1:actor:c3BhY2U:Y2hpbGR", UID: "actor"}},
		{"empty name", "key", api.CleanupResource{Reference: "substrate:v1:actor:c3BhY2U:", UID: "actor"}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if r.ReleaseResource(context.Background(), tc.key, tc.resource) == nil || len(m.releases) != 0 {
				t.Fatal("invalid release mutated")
			}
		})
	}
	for i, uid := range []string{"tag", "actor"} {
		resource := plan[i]
		resource.UID = uid
		if err := r.ReleaseResource(context.Background(), "key", resource); err != nil {
			t.Fatal(err)
		}
	}
	if len(m.releases) != 2 {
		t.Fatal(m.releases)
	}
	unsupported := newMemoryBackend(struct{ substrate.ControlClient }{newClonerWithSuspendedParent()}, key)
	resource := plan[1]
	resource.UID = "actor"
	if any(unsupported).(releaseRuntime).ReleaseResource(context.Background(), "key", resource) == nil {
		t.Fatal("unsupported client accepted")
	}
}

func TestExactReleaseActorOnlyClient(t *testing.T) {
	m := &exactControl{mockCloner: newClonerWithSuspendedParent()}
	b := newMemoryBackend(actorOnlyControl{ControlClient: m, delete: m.DeleteActorUID}, key)
	plan := b.CleanupResources(api.CleanupFork, "child")
	plan[0].UID, plan[1].UID = "tag", "actor"
	if err := b.ReleaseResource(t.Context(), "key", plan[1]); err != nil {
		t.Fatal(err)
	}
	if err := b.ReleaseResource(t.Context(), "key", plan[0]); err == nil || len(m.releases) != 1 {
		t.Fatalf("missing tag capability: err=%v releases=%v", err, m.releases)
	}
}

func TestReplayForkReleasesOnlyItsOwnActor(t *testing.T) {
	for _, attach := range []bool{false, true} {
		m := &exactControl{mockCloner: newClonerWithSuspendedParent()}
		if attach {
			m.exists("child", substrate.StatusSuspended)
		}
		m.resumeErr = errors.New("resume failed")
		in, err := newBackend(m).Fork(t.Context(), api.SnapshotRef{Local: "parent"}, api.ForkOpts{ChildSessionUID: "child"})
		if !errors.Is(err, m.resumeErr) || len(in.Cleanup.Resources()) != 0 {
			t.Fatalf("attach=%t: err=%v evidence=%v", attach, err, in.Cleanup.Resources())
		}
		_, exists := m.actors["child"]
		if attach && (len(m.releases) != 0 || !exists) ||
			!attach && (len(m.releases) != 1 || exists) {
			t.Fatalf("attach=%t: releases=%v actors=%v", attach, m.releases, m.actors)
		}
	}
}

func TestFailedForkExactOrdering(t *testing.T) {
	for _, tc := range []struct {
		name             string
		actorErr, tagErr error
		unknown          bool
		want             int
	}{
		{name: "known", want: 2}, {name: "actor error", actorErr: errors.New("actor failed"), want: 1},
		{name: "tag error", tagErr: errors.New("tag failed"), want: 2}, {name: "unknown create", unknown: true, want: 0},
	} {
		t.Run(tc.name, func(t *testing.T) {
			m := &exactControl{mockCloner: newClonerWithSuspendedParent(), actorErr: tc.actorErr, tagDeleteErr: tc.tagErr}
			primary := errors.New("resume failed")
			m.resumeErr = primary
			if tc.unknown {
				m.cloneErr = primary
			}
			b := newMemoryBackend(m) // keyless private compensation must still use first-hand identities
			_, err := b.Fork(context.Background(), api.SnapshotRef{Local: "parent", ExternalURI: "snap-parent-1", Memory: true}, api.ForkOpts{ChildSessionUID: "child"})
			if !errors.Is(err, primary) {
				t.Fatalf("primary lost: %v", err)
			}
			if len(m.releases) != tc.want {
				t.Fatalf("releases=%v want %d", m.releases, tc.want)
			}
			if tc.want > 0 && m.releases[0][:6] != "actor:" {
				t.Fatal(m.releases)
			}
			for _, call := range m.calls {
				if call == "suspend:child" || call == "delete:child" || call == "untag:fork-child" {
					t.Fatalf("name mutation %s", call)
				}
			}
		})
	}
}

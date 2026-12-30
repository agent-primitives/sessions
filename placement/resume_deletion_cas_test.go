package placement

import (
	"context"
	"errors"
	"fmt"
	"reflect"
	"testing"

	"github.com/agent-primitives/sessions/api"
	v1 "github.com/agent-primitives/sessions/api/genpb"
	"github.com/agent-primitives/sessions/eventlog"
	"github.com/agent-primitives/sessions/harness/echoagent"
	"github.com/agent-primitives/sessions/sqlitelog"
)

type resumeAdmissionProbe struct {
	eventlog.Store
	onWritable func()
	onHead     func()
}

func (s resumeAdmissionProbe) CheckWritable() error {
	s.onWritable()
	return eventlog.CheckWritable(s.Store)
}

func (s resumeAdmissionProbe) Head() (int64, error) {
	s.onHead()
	return s.Store.Head()
}

// Dropping either entry check or moving it outside the guard must fail before routing or effects.
func TestRegistryResumeDeletionAndCursorAdmission(t *testing.T) {
	for _, deleted := range []bool{false, true} {
		name := "stale cursor"
		if deleted {
			name = "deleted session"
		}
		t.Run(name, func(t *testing.T) {
			s, db := deletionStore(t)
			if err := s.PutSession(sqlitelog.SessionMeta{UID: "s", Harness: "echo"}); err != nil {
				t.Fatal(err)
			}
			log := s.Session("s")
			expected, want := int64(0), eventlog.ErrConflict
			wantWritable, wantHeads := 2, 1 // a moved head is checked again for a deletion
			if deleted {
				if _, err := s.DeleteSession(t.Context(), "s"); err != nil {
					t.Fatal(err)
				}
				expected, want, wantWritable, wantHeads = 1, eventlog.ErrDeleted, 1, 0
			} else {
				f, err := log.NewFence()
				if err != nil {
					t.Fatal(err)
				}
				zero := int64(0)
				if _, err := log.Append(0, f, api.Event{Kind: api.EventExecutionStart, ExecutionID: "turn", ExecutionStart: &api.ExecutionStart{Harness: "echo", InputCount: &zero}}); err != nil {
					t.Fatal(err)
				}
			}
			p, b := newDeletionPlacer(t, false)
			r, err := NewRegistry("echo", map[string]*Placer{"echo": p})
			if err != nil {
				t.Fatal(err)
			}
			assertGuard := func() {
				if err := r.WithSessionGuard("s", func() error { return nil }); !errors.Is(err, ErrSessionBusy) {
					t.Errorf("admission check outside Resume guard: %v", err)
				}
			}
			writableChecks, headChecks := 0, 0
			probe := resumeAdmissionProbe{Store: log, onWritable: func() {
				writableChecks++
				assertGuard()
			}, onHead: func() {
				headChecks++
				assertGuard()
			}}
			before := rawDeletionState(t, db)
			if err := r.Resume(t.Context(), probe, "s", "echo", WithResumeExpectedLastSeq(expected), WithResolvedHarnessCheck(func(string) error {
				t.Error("refused Resume reached routing")
				return nil
			})); !errors.Is(err, want) {
				t.Fatalf("Resume = %v, want %v", err, want)
			}
			if writableChecks != wantWritable || headChecks != wantHeads {
				t.Errorf("writable checks=%d, head checks=%d; want %d, %d", writableChecks, headChecks, wantWritable, wantHeads)
			}
			if len(b.calls) != 0 {
				t.Errorf("refused Resume reached runtime/model/dial: %v", b.calls)
			}
			if got := rawDeletionState(t, db); !reflect.DeepEqual(before, got) {
				t.Error("refused Resume mutated durable state")
			}
			if err := r.WithSessionGuard("s", func() error { return nil }); err != nil {
				t.Errorf("refused Resume retained guard: %v", err)
			}
		})
	}
}

// deletingLog is a SQLite journal that runs onCall before the numbered call to it.
type deletingLog struct {
	*sqlitelog.Log
	calls, at int
	onCall    func()
}

func (l *deletingLog) step() *sqlitelog.Log {
	if l.calls++; l.calls == l.at {
		l.onCall()
	}
	return l.Log
}

func (l *deletingLog) CheckWritable() error         { return l.step().CheckWritable() }
func (l *deletingLog) Head() (int64, error)         { return l.step().Head() }
func (l *deletingLog) NewFence() (int64, error)     { return l.step().NewFence() }
func (l *deletingLog) CurrentFence() (int64, error) { return l.step().CurrentFence() }
func (l *deletingLog) Read(from int64) ([]eventlog.Record, error) {
	return l.step().Read(from)
}
func (l *deletingLog) ReadProto(from int64) ([]*v1.LogRecord, error) {
	return l.step().ReadProto(from)
}
func (l *deletingLog) NewFenceIfCurrent(expectedLastSeq, fence int64) (int64, error) {
	return l.step().NewFenceIfCurrent(expectedLastSeq, fence)
}
func (l *deletingLog) Append(expectedLastSeq, fence int64, ev api.Event) (eventlog.Record, error) {
	return l.step().Append(expectedLastSeq, fence, ev)
}

// instanceBackend tells compute instances apart, so its Resumes can suspend the compute again.
type instanceBackend struct {
	*deletionBackend
	live      bool
	onRestore func()
}

func (b *instanceBackend) DescribesLiveHarness() bool { return b.live }

func (b *instanceBackend) Restore(ctx context.Context, ref api.SnapshotRef) (api.Incarnation, error) {
	in, err := b.deletionBackend.Restore(ctx, ref)
	in.ComputeInstance = "instance"
	b.onRestore()
	return in, err
}

// A deletion is final, and it also appends a record and advances the fence. Wherever another host's
// deletion lands in a Resume, the call reports it, never the moved head as a conflict to retry (OPS-34).
func TestResumeReportsDeletionBeforeAnyStoreCall(t *testing.T) {
	store, err := sqlitelog.Open(":memory:")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = store.Close() })
	for _, memory := range []bool{false, true} {
		for _, live := range []bool{false, true} {
			for _, checked := range []bool{false, true} {
				for _, peer := range []string{"none", "restore", "dial"} {
					name := fmt.Sprintf("memory=%t live=%t checked=%t peer fence=%s", memory, live, checked, peer)
					t.Run(name, func(t *testing.T) {
						for at := 1; ; at++ {
							uid := fmt.Sprintf("%s/%d", name, at)
							base := store.Session(uid)
							deleted := false
							log := &deletingLog{Log: base, at: at, onCall: func() {
								deleted = true
								if _, err := store.DeleteSession(t.Context(), uid); err != nil {
									t.Fatal(err)
								}
							}}
							fencePeer := func(when string) {
								if peer == when && !deleted {
									if _, err := base.NewFence(); err != nil {
										t.Fatal(err)
									}
								}
							}
							_, inner := newDeletionPlacer(t, memory)
							resuming := false
							backend := &instanceBackend{deletionBackend: inner, live: live, onRestore: func() { fencePeer("restore") }}
							p := New(backend, echoagent.Model, WithDialer(func(api.Incarnation) (api.Harness, func() error, error) {
								if resuming {
									fencePeer("dial")
								}
								return echoagent.Harness{}, func() error { return nil }, nil
							}))
							r, err := NewRegistry("echo", map[string]*Placer{"echo": p})
							if err != nil {
								t.Fatal(err)
							}
							if _, err := p.Exec(t.Context(), base, uid, []api.Message{*api.TextMessage("user", "hi")}, 0); err != nil {
								t.Fatal(err)
							}
							if _, err := p.Suspend(t.Context(), base, uid); err != nil {
								t.Fatal(err)
							}
							head, err := base.Head()
							if err != nil {
								t.Fatal(err)
							}
							resuming = true
							var opts []RegistryResumeOption
							if checked {
								opts = append(opts, WithResumeExpectedLastSeq(head))
							}
							err = r.Resume(t.Context(), log, uid, "echo", opts...)
							superseded := peer == "dial" && errors.Is(err, eventlog.ErrFenced)
							if !deleted {
								if err != nil && !superseded {
									t.Fatalf("Resume without a deletion = %v", err)
								}
								if at < 10 {
									t.Fatalf("Resume made %d store calls, want the sweep to cover its checks", at-1)
								}
								return
							}
							if !errors.Is(err, eventlog.ErrDeleted) && !superseded || errors.Is(err, eventlog.ErrConflict) {
								t.Errorf("deletion before store call %d: Resume = %v, want ErrDeleted", at, err)
							}
						}
					})
				}
			}
		}
	}
}

// Exec compares its cursor after admission, which a deletion can also precede.
func TestExecReportsDeletionBeforeAnyStoreCall(t *testing.T) {
	store, err := sqlitelog.Open(":memory:")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = store.Close() })
	input := []api.Message{*api.TextMessage("user", "hi")}
	for at := 1; ; at++ {
		uid, deleted := fmt.Sprintf("s-%d", at), false
		base := store.Session(uid)
		p, _ := newDeletionPlacer(t, false)
		if _, err := p.Exec(t.Context(), base, uid, input, 0); err != nil {
			t.Fatal(err)
		}
		head, err := base.Head()
		if err != nil {
			t.Fatal(err)
		}
		log := &deletingLog{Log: base, at: at, onCall: func() {
			deleted = true
			if _, err := store.DeleteSession(t.Context(), uid); err != nil {
				t.Fatal(err)
			}
		}}
		_, err = p.Exec(t.Context(), log, uid, input, head)
		if !deleted {
			if err != nil || at < 5 {
				t.Fatalf("Exec without a deletion = %v after %d store calls", err, at-1)
			}
			return
		}
		if !errors.Is(err, eventlog.ErrDeleted) || errors.Is(err, eventlog.ErrConflict) {
			t.Errorf("deletion before store call %d: Exec = %v, want ErrDeleted", at, err)
		}
	}
}

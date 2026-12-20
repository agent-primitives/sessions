package controller

import (
	"errors"
	"fmt"
	"math/big"
	"testing"
	"time"

	"github.com/agent-primitives/sessions/api"
	"github.com/agent-primitives/sessions/eventlog"
)

type changingResumeStore struct {
	eventlog.Store
	records []eventlog.Record
	readErr error
	reads   int
}

func (s *changingResumeStore) Read(int64) ([]eventlog.Record, error) {
	s.reads++
	return s.records, s.readErr
}

func completedResumeRecords(t *testing.T) []eventlog.Record {
	t.Helper()
	zero := int64(0)
	return checkpointRecords(t,
		api.Event{ExecutionID: "e", Kind: api.EventExecutionStart, ExecutionStart: &api.ExecutionStart{InputCount: &zero}},
		api.Event{ExecutionID: "e", Kind: api.EventOutput, Message: api.TextMessage("assistant", "original")},
		api.Event{ExecutionID: "e", Kind: api.EventEnd, End: &api.HarnessEnd{State: "COMPLETED"}},
	)
}

func TestResumeJournalReusesOnlyUnchangedEvidence(t *testing.T) {
	desc := api.Descriptor{Capabilities: api.Capabilities{Resumability: api.ResumabilityRequiresMemorySnapshot}}
	for _, change := range []string{"unchanged", "append", "bad append", "tamper", "truncate", "replace", "read error"} {
		t.Run(change, func(t *testing.T) {
			s := &changingResumeStore{Store: eventlog.AsStore(eventlog.New()), records: completedResumeRecords(t)}
			j := NewResumeJournal(s)
			if _, err := j.Approval(); err != nil {
				t.Fatal(err)
			}
			if _, err := j.Invocation(); err != nil {
				t.Fatal(err)
			}
			if _, err := j.Read(); err != nil {
				t.Fatal(err)
			}
			if err := j.Validate(desc); err != nil {
				t.Fatal(err)
			}
			cached := j.state
			if !cached.verified || !cached.executionsReady || !cached.approvalReady {
				t.Fatal("preflight did not populate cache")
			}
			switch change {
			case "append", "bad append":
				log := eventlog.NewFrom(s.records)
				zero := int64(0)
				if _, err := log.Append(log.Head(), log.NewFence(), api.Event{ExecutionID: "peer", Kind: api.EventExecutionStart, ExecutionStart: &api.ExecutionStart{InputCount: &zero}}); err != nil {
					t.Fatal(err)
				}
				s.records = log.Read(1)
				if change == "bad append" {
					s.records[len(s.records)-1].Hash = "bad"
				}
			case "tamper":
				// Mutate shared payload memory while leaving the recorded hash untouched.
				s.records[1].Event.Message.Parts[0].Text.Text = "tampered"
			case "truncate":
				s.records = s.records[:1]
			case "replace":
				log := eventlog.New()
				f := log.NewFence()
				for _, r := range completedResumeRecords(t) {
					if r.Event.Message != nil {
						r.Event.Message = api.TextMessage("assistant", "replacement")
					}
					if _, err := log.Append(log.Head(), f, r.Event); err != nil {
						t.Fatal(err)
					}
				}
				s.records = log.Read(1)
			case "read error":
				s.readErr = errors.New("read failed")
			}
			c, err := New(s, nil, WithResumeJournal(j))
			if err != nil {
				t.Fatal(err)
			}
			h := &resumeDescriptorHarness{desc: desc}
			resumed, err := c.Resume(t.Context(), h)
			switch change {
			case "unchanged":
				if err != nil || j.state != cached || s.reads != 4 {
					t.Fatalf("reuse: err=%v reads=%d", err, s.reads)
				}
			case "append":
				if !errors.Is(err, ErrUnsafeMemoryResume) || j.state == cached || j.state.verifiedPrefix != len(cached.records) {
					t.Fatalf("append was not reclassified: %v", err)
				}
			case "read error":
				if !errors.Is(err, s.readErr) || c.IsJournalVerificationFailure(err) {
					t.Fatalf("read error: %v", err)
				}
			default:
				if !errors.Is(err, ErrJournalTampered) || !c.IsJournalVerificationFailure(err) {
					t.Fatalf("changed evidence accepted/unclassified: %v", err)
				}
			}
			if resumed || h.runs != 0 {
				t.Fatal("re-entered harness")
			}
		})
	}
}

func TestResumeJournalCannotAuthorizeAnotherStore(t *testing.T) {
	good := &changingResumeStore{Store: eventlog.AsStore(eventlog.New()), records: completedResumeRecords(t)}
	j := NewResumeJournal(good)
	if _, err := j.Read(); err != nil {
		t.Fatal(err)
	}
	if err := j.Validate(api.Descriptor{}); err != nil {
		t.Fatal(err)
	}
	bad := &changingResumeStore{Store: good.Store, records: completedResumeRecords(t)}
	bad.records[1].Event.Message = api.TextMessage("assistant", "changed")
	c, err := New(bad, nil, WithResumeJournal(j))
	if err != nil {
		t.Fatal(err)
	}
	if _, err := c.Resume(t.Context(), &resumeDescriptorHarness{}); !errors.Is(err, ErrJournalTampered) {
		t.Fatalf("Resume = %v", err)
	}
	bad.readErr = ErrJournalTampered // An external sentinel is not verified corruption evidence.
	if _, err := c.Resume(t.Context(), &resumeDescriptorHarness{}); c.IsJournalVerificationFailure(err) {
		t.Fatalf("trusted external sentinel: %v", err)
	}
}

func TestResumeJournalApprovalCannotMutateProjection(t *testing.T) {
	log := gateLog(t, gateEvents()[:4]...)
	j := NewResumeJournal(log)
	if err := j.Validate(api.Descriptor{}); err != nil {
		t.Fatal(err)
	}
	state, err := j.Approval()
	if err != nil {
		t.Fatal(err)
	}
	state.Inherited = true
	state.Call.ID = "changed"
	state.Decision.Event.ApprovalResult.Approved = false
	state.Request.Seq = 99
	again, err := j.Approval()
	if err != nil {
		t.Fatal(err)
	}
	if again.Inherited || again.Call.ID == "changed" || !again.Decision.Event.ApprovalResult.Approved || again.Request.Seq == 99 {
		t.Fatal("caller mutated cached approval")
	}
}

func TestResumeJournalZeroValueAndNilOptionVerifyNormally(t *testing.T) {
	for _, view := range []*ResumeJournal{nil, {}} {
		bad := &changingResumeStore{Store: eventlog.AsStore(eventlog.New()), records: completedResumeRecords(t)}
		bad.records[1].Hash = "bad"
		c, err := New(bad, nil, WithResumeJournal(view))
		if err != nil {
			t.Fatal(err)
		}
		if _, err := c.Resume(t.Context(), &resumeDescriptorHarness{}); !errors.Is(err, ErrJournalTampered) || !c.IsJournalVerificationFailure(err) {
			t.Fatalf("Resume with empty view = %v", err)
		}
	}
}

func TestResumeJournalReadDoesNotExposeVerifiedProjection(t *testing.T) {
	store := &changingResumeStore{Store: eventlog.AsStore(eventlog.New()), records: completedResumeRecords(t)}
	j := NewResumeJournal(store)
	records, err := j.Read()
	if err != nil {
		t.Fatal(err)
	}
	if err := j.Validate(api.Descriptor{}); err != nil {
		t.Fatal(err)
	}
	records[1].Event.Message.Parts[0].Text.Text = "changed"
	if j.state.records[1].Event.Message.Text() != "original" {
		t.Fatal("read exposed cached payload")
	}
	if _, err := j.Read(); !j.IsVerificationFailure(err) {
		t.Fatalf("mutation was not detected: %v", err)
	}
}

func TestResumeJournalPreservesNonNativeArguments(t *testing.T) {
	events := gateEvents()[:4]
	// The SPI still accepts typed numeric values that the wire form normalizes to float64.
	events[1].ToolCall.Args = map[string]any{"count": int(3)}
	log := gateLog(t, events...)
	j := NewResumeJournal(log)
	state, err := j.Approval()
	if err != nil {
		t.Fatal(err)
	}
	if _, ok := state.Call.Args["count"].(int); !ok {
		t.Fatal("normalized live tool arguments")
	}
	if j.state.cacheable {
		t.Fatal("non-native record must take the fresh projection path")
	}
	first := j.state
	if _, err := j.Approval(); err != nil {
		t.Fatal(err)
	}
	if j.state == first {
		t.Fatal("reused normalized comparison evidence")
	}
	if err := j.Validate(api.Descriptor{}); err != nil {
		t.Fatal(err)
	}
	if !j.detachMiss || j.state.snapshot != nil {
		t.Fatal("failed detachment retained normalized snapshot")
	}
	for range 2 {
		if _, err := j.Read(); err != nil {
			t.Fatal(err)
		}
		if j.state.snapshot != nil || j.state.cacheable {
			t.Fatal("repeated detachment after known cache miss")
		}
		if err := j.Validate(api.Descriptor{}); err != nil {
			t.Fatal(err)
		}
	}
	if !j.matchesVerified(j.observed) {
		t.Fatal("skipping detachment lost verified evidence")
	}
}

func TestResumeJournalSharesControllerCheckpoint(t *testing.T) {
	for _, zeroView := range []bool{false, true} {
		for _, first := range []string{"outputs", "resume"} {
			for _, next := range []string{"outputs", "resume", "exec", "replay"} {
				for _, change := range []string{"truncate", "replace"} {
					t.Run(fmt.Sprintf("zero=%t/%s/%s/%s", zeroView, first, next, change), func(t *testing.T) {
						s := &changingResumeStore{Store: eventlog.AsStore(eventlog.New()), records: completedResumeRecords(t)}
						j := NewResumeJournal(s)
						if zeroView {
							j = &ResumeJournal{}
						}
						c, err := New(s, nil, WithResumeJournal(j))
						if err != nil {
							t.Fatal(err)
						}
						h := &resumeDescriptorHarness{}
						if first == "outputs" {
							_, err = c.Outputs()
						} else {
							_, err = c.Resume(t.Context(), h)
						}
						if err != nil {
							t.Fatal(err)
						}
						if change == "truncate" {
							s.records = nil
						} else {
							log := eventlog.New()
							f := log.NewFence()
							for _, r := range s.records {
								r.Event.Timestamp = r.Event.Timestamp.Add(time.Second)
								if _, err := log.Append(log.Head(), f, r.Event); err != nil {
									t.Fatal(err)
								}
							}
							s.records = log.Read(1)
						}
						switch next {
						case "outputs":
							_, err = c.Outputs()
						case "resume":
							_, err = c.Resume(t.Context(), h)
						case "exec":
							err = c.Exec(t.Context(), h, nil, 0)
						case "replay":
							_, err = c.Replay(t.Context(), h)
						}
						if !errors.Is(err, ErrJournalTampered) || !c.IsJournalVerificationFailure(err) || h.runs != 0 {
							t.Fatalf("checkpoint bypass: %v, runs=%d", err, h.runs)
						}
					})
				}
			}
		}
	}
}

func TestResumeJournalRoutingDoesNotBuildSnapshot(t *testing.T) {
	store := &changingResumeStore{Store: eventlog.AsStore(eventlog.New()), records: completedResumeRecords(t)}
	j := NewResumeJournal(store)
	if _, err := j.Approval(); err != nil {
		t.Fatal(err)
	}
	if _, err := j.Invocation(); err != nil {
		t.Fatal(err)
	}
	if _, err := j.Read(); err != nil {
		t.Fatal(err)
	}
	if j.reuse || j.state.snapshot != nil || j.state.cacheable {
		t.Fatal("routing eagerly copied journal")
	}
	if err := j.Validate(api.Descriptor{Capabilities: api.Capabilities{Resumability: api.ResumabilityRequiresMemorySnapshot}}); err != nil {
		t.Fatal(err)
	}
	if !j.reuse || !j.state.cacheable || len(j.state.snapshot) != len(store.records) {
		t.Fatal("memory preflight did not prepare reusable state")
	}
}

func TestResumeVerificationFailureDoesNotAdvanceControllerCheckpoint(t *testing.T) {
	store := &changingResumeStore{Store: eventlog.AsStore(eventlog.New()), records: completedResumeRecords(t)}
	c, err := New(store, nil, WithResumeJournal(NewResumeJournal(store)))
	if err != nil {
		t.Fatal(err)
	}
	if _, err := c.Outputs(); err != nil {
		t.Fatal(err)
	}
	n, hash := c.journal.n, c.journal.hash
	store.records = append(store.records, eventlog.Record{Seq: int64(n + 1), PrevHash: hash, Hash: "bad", Event: api.Event{Kind: api.EventLifecycle}})
	if _, err := c.Resume(t.Context(), &resumeDescriptorHarness{}); !errors.Is(err, ErrJournalTampered) {
		t.Fatalf("Resume = %v", err)
	}
	if c.journal.n != n || c.journal.hash != hash {
		t.Fatal("failed verification advanced checkpoint")
	}
}

func TestResumeJournalRetainsVerifiedPrefixAcrossCacheMisses(t *testing.T) {
	for _, typed := range []bool{false, true} {
		for _, intervening := range []bool{false, true} {
			for _, change := range []string{"truncate", "replace", "mutate", "unchanged"} {
				t.Run(fmt.Sprintf("typed=%t/intervening=%t/%s", typed, intervening, change), func(t *testing.T) {
					records := completedResumeRecords(t)
					if typed {
						events := gateEvents()
						events[1].ToolCall.Args = map[string]any{"count": int(3), "nested": map[string][]int{"values": {1, 2}}}
						records = checkpointRecords(t, events...)
					}
					store := &changingResumeStore{Store: eventlog.AsStore(eventlog.New()), records: records}
					j := NewResumeJournal(store)
					if _, err := j.Read(); err != nil {
						t.Fatal(err)
					}
					if err := j.Validate(api.Descriptor{}); err != nil {
						t.Fatal(err)
					}
					if typed && j.state.cacheable {
						t.Fatal("fixture did not exercise cache miss")
					}
					if j.verifiedLen() != len(records) || !j.matchesVerified(records) {
						t.Fatal("verified evidence lost record contents")
					}
					if intervening {
						log := eventlog.NewFrom(records)
						if _, err := log.Append(log.Head(), log.NewFence(), api.Event{Kind: api.EventLifecycle, Lifecycle: &api.Lifecycle{Kind: api.LifecycleResume}}); err != nil {
							t.Fatal(err)
						}
						store.records = log.Read(1)
						if _, err := j.Approval(); err != nil {
							t.Fatal(err)
						}
						if j.state.verified {
							t.Fatal("intervening append should be unverified")
						}
					}
					switch change {
					case "truncate":
						store.records = nil
					case "replace":
						log := eventlog.New()
						fence := log.NewFence()
						for _, r := range store.records {
							r.Event.Timestamp = r.Event.Timestamp.Add(time.Second)
							if _, err := log.Append(log.Head(), fence, r.Event); err != nil {
								t.Fatal(err)
							}
						}
						store.records = log.Read(1)
					case "mutate":
						if typed {
							store.records[1].Event.ToolCall.Args["nested"].(map[string][]int)["values"][0] = 99
						} else {
							store.records[1].Event.Message.Parts[0].Text.Text = "changed"
						}
					}
					c, err := New(store, nil, WithResumeJournal(j))
					if err != nil {
						t.Fatal(err)
					}
					h := &resumeDescriptorHarness{}
					resumed, err := c.Resume(t.Context(), h)
					if change == "unchanged" {
						if err != nil {
							t.Fatalf("unchanged prefix refused: %v", err)
						}
					} else if !errors.Is(err, ErrJournalTampered) || !c.IsJournalVerificationFailure(err) {
						t.Fatalf("lost verified-prefix protection: %v", err)
					}
					if resumed || h.runs != 0 {
						t.Fatal("unexpected Run")
					}
				})
			}
		}
	}
}

func TestResumeJournalDetachesMutablePrivateFields(t *testing.T) {
	for _, boundary := range []string{"resume", "validate", "unverified append"} {
		for _, mutate := range []bool{false, true} {
			t.Run(fmt.Sprintf("%s/mutate=%t", boundary, mutate), func(t *testing.T) {
				value := big.NewInt(3)
				events := gateEvents()
				events[1].ToolCall.Args = map[string]any{"count": value}
				store := &changingResumeStore{Store: eventlog.AsStore(eventlog.New()), records: checkpointRecords(t, events...)}
				j := NewResumeJournal(store)
				if _, err := j.Read(); err != nil {
					t.Fatal(err)
				}
				if err := j.Validate(api.Descriptor{}); err != nil {
					t.Fatal(err)
				}
				if j.state.cacheable || j.verifiedWire == nil {
					t.Fatal("fixture did not exercise wire evidence fallback")
				}
				if boundary == "unverified append" {
					log := eventlog.NewFrom(store.records)
					if _, err := log.Append(log.Head(), log.NewFence(), api.Event{Kind: api.EventLifecycle, Lifecycle: &api.Lifecycle{Kind: api.LifecycleResume}}); err != nil {
						t.Fatal(err)
					}
					store.records = log.Read(1)
					if _, err := j.Approval(); err != nil {
						t.Fatal(err)
					}
				}
				if mutate {
					value.SetInt64(4)
				}
				var err error
				if boundary == "validate" {
					err = j.Validate(api.Descriptor{})
				} else {
					c, createErr := New(store, nil, WithResumeJournal(j))
					if createErr != nil {
						t.Fatal(createErr)
					}
					h := &resumeDescriptorHarness{}
					var resumed bool
					resumed, err = c.Resume(t.Context(), h)
					if resumed || h.runs != 0 {
						t.Fatal("unexpected Run")
					}
					if mutate && !c.IsJournalVerificationFailure(err) {
						t.Fatalf("missing trusted verification failure: %v", err)
					}
				}
				if mutate {
					if !errors.Is(err, ErrJournalTampered) {
						t.Fatalf("mutable private field accepted: %v", err)
					}
				} else if err != nil {
					t.Fatalf("unchanged custom value refused: %v", err)
				}
			})
		}
	}
}

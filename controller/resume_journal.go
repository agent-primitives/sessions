package controller

import (
	"bytes"
	"errors"
	"fmt"
	"reflect"

	"github.com/agent-primitives/sessions/api"
	v1 "github.com/agent-primitives/sessions/api/genpb"
	"github.com/agent-primitives/sessions/eventlog"
	"google.golang.org/protobuf/proto"
)

// ResumeJournal reuses verification and projections within one serialized recovery operation.
// Every Read still reads storage. Reuse requires equality of the entire record contents, not just
// a head/hash match, so peer writes, truncation, replacement, and aliased in-memory mutation are
// observed. It never caches read failures. Create a new instance for each Resume operation.
// Records returned by Read and Approval are read-only, as are records returned by the store.
// Like Controller, it is not safe for concurrent operations.
type ResumeJournal struct {
	log      eventlog.Store
	state    *resumeJournalState
	observed []eventlog.Record
	// Snapshot creation is deferred until memory preflight requests reuse. Stateless routing
	// retains fresh reads/projections without paying for a copy it cannot reuse.
	reuse bool
	// Once a round trip changes domain representation, stay on the uncached path for this
	// operation. Independent verified evidence still protects every later read.
	detachMiss bool
	// Verified evidence survives projection cache misses and reads of an unverified suffix.
	// Native records use the private domain snapshot; other values use detached wire evidence,
	// never a reflective copy that could retain private mutable storage from a custom Go value.
	verified     []eventlog.Record
	verifiedWire []*v1.LogRecord
}

type resumeJournalChanged struct {
	owner *ResumeJournal
	cause error
}

func (e *resumeJournalChanged) Error() string { return e.cause.Error() }
func (e *resumeJournalChanged) Unwrap() error { return e.cause }

// IsVerificationFailure identifies a changed verified prefix detected by this package, not an
// error returned by a store callback. Hosts use it to preserve trusted DATA_LOSS classification.
func (j *ResumeJournal) IsVerificationFailure(err error) bool {
	changed, ok := err.(*resumeJournalChanged)
	return ok && changed.owner == j
}

type resumeJournalState struct {
	records         []eventlog.Record
	snapshot        []eventlog.Record
	verified        bool
	cacheable       bool
	verifiedPrefix  int
	verifiedHash    string
	events          []api.Event
	executions      []recordedExecution
	executionErr    error
	executionsReady bool
	approval        *approvalScan
	approvalErr     error
	approvalReady   bool
}

// NewResumeJournal creates an empty operation-scoped view; it performs no I/O or verification.
func NewResumeJournal(log eventlog.Store) *ResumeJournal { return &ResumeJournal{log: log} }

// WithResumeJournal shares an operation's preflight work with the recovery controller. The
// controller still reads its own store and requires exact record equality before reusing anything;
// a view from another store or a zero-value view cannot bypass verification.
func WithResumeJournal(j *ResumeJournal) Option { return func(c *Controller) { c.resumeJournal = j } }

func (j *ResumeJournal) read(log eventlog.Store) (*resumeJournalState, error) {
	if log == nil {
		return nil, errors.New("controller: resume journal has no store")
	}
	records, err := log.Read(1)
	if err != nil {
		return nil, err
	}
	j.observed = records
	if s := j.state; s != nil && s.matches(records) {
		return s, nil
	}
	if !j.matchesVerified(records) {
		return nil, &resumeJournalChanged{owner: j, cause: fmt.Errorf("%w: %w: verified recovery prefix changed", ErrJournalTampered, eventlog.ErrTampered)}
	}
	s := &resumeJournalState{records: records}
	s.verifiedPrefix = j.verifiedLen()
	if s.verifiedPrefix > 0 {
		if j.verifiedWire != nil {
			s.verifiedHash = j.verifiedWire[s.verifiedPrefix-1].GetContentHash()
		} else {
			s.verifiedHash = j.verified[s.verifiedPrefix-1].Hash
		}
	}
	if j.reuse && !j.detachMiss {
		j.detach(s)
	}
	j.state = s
	return s, nil
}

func (j *ResumeJournal) detach(s *resumeJournalState) {
	s.detach()
	if !s.cacheable {
		j.detachMiss = true
		s.snapshot = nil // the normalized copy is neither a reusable projection nor evidence
	}
}

func (s *resumeJournalState) detach() {
	s.snapshot = make([]eventlog.Record, len(s.records))
	for i, record := range s.records {
		// Conversion alone can retain pointers (config, input counts, call IDs). Clone to keep
		// comparison evidence independent of both the store and the projections.
		s.snapshot[i] = cloneResumeRecord(record)
	}
	s.cacheable = reflect.DeepEqual(s.snapshot, s.records)
	if s.cacheable {
		// Projections use the private copy, never payload pointers owned by an in-memory store.
		s.records = s.snapshot
	}
}

func (s *resumeJournalState) matches(records []eventlog.Record) bool {
	// A wire round trip can normalize domain representations (for example typed numeric tool
	// arguments). Such records deliberately miss the cache rather than changing live semantics.
	return s.cacheable && reflect.DeepEqual(s.snapshot, records)
}

// Read refreshes the view from storage and returns the observed records. It does not verify them.
func (j *ResumeJournal) Read() ([]eventlog.Record, error) {
	_, err := j.read(j.log)
	if err != nil {
		return nil, err
	}
	return j.observed, nil
}

func (s *resumeJournalState) verify() error {
	if s.verified {
		return nil
	}
	if err := verifyRecords(s.verifiedHash, s.records[s.verifiedPrefix:]); err != nil {
		return err
	}
	s.verified = true
	return nil
}

func (s *resumeJournalState) projectExecutions() ([]api.Event, []recordedExecution, error) {
	if !s.executionsReady {
		s.events = make([]api.Event, 0, len(s.records))
		for _, r := range s.records {
			s.events = append(s.events, r.Event)
		}
		s.executions, s.executionErr = recordedExecutions(s.events)
		s.executionsReady = true
	}
	return s.events, s.executions, s.executionErr
}

func (s *resumeJournalState) projectApprovals() (*approvalScan, error) {
	if !s.approvalReady {
		s.approval, s.approvalErr = scanApprovalRecords(s.records, 0)
		s.approvalReady = true
	}
	return s.approval, s.approvalErr
}

// Approval refreshes and inspects approval evidence with InspectApproval's semantics.
func (j *ResumeJournal) Approval() (*ApprovalState, error) {
	s, err := j.read(j.log)
	if err != nil {
		return nil, err
	}
	scan, err := s.projectApprovals()
	if err != nil || scan.selected == nil {
		return nil, err
	}
	if !s.cacheable {
		// Preserve domain representations for custom stores. This projection cannot be reused.
		return scan.selected, nil
	}
	// Do not expose mutable projection fields to the caller, even on the in-process path.
	state := *scan.selected
	if state.Invocation != nil {
		invocation := *state.Invocation
		invocation.Config = bytes.Clone(invocation.Config)
		if invocation.InputCount != nil {
			count := *invocation.InputCount
			invocation.InputCount = &count
		}
		state.Invocation = &invocation
	}
	if state.Call != nil {
		event := cloneResumeRecord(eventlog.Record{Event: api.Event{ToolCall: state.Call}}).Event
		state.Call = event.ToolCall
	}
	for _, record := range []**eventlog.Record{&state.Request, &state.Decision, &state.Receipt} {
		if *record != nil {
			value := cloneResumeRecord(**record)
			*record = &value
		}
	}
	return &state, nil
}

// Invocation refreshes and selects the pending invocation with ResumeInvocation's semantics.
func (j *ResumeJournal) Invocation() (*api.ExecutionStart, error) {
	s, err := j.read(j.log)
	if err != nil {
		return nil, err
	}
	events, executions, err := s.projectExecutions()
	if err != nil {
		return nil, err
	}
	execution, err := pendingResumeExecution(events, executions)
	if err != nil || execution == nil {
		return nil, err
	}
	return execution.invocation(), nil
}

// Validate verifies and classifies the records last observed by Read. Callers compare any expected
// cursor against that same read before calling Validate. A new read invalidates changed evidence.
func (j *ResumeJournal) Validate(desc api.Descriptor) error {
	if j.state == nil {
		if _, err := j.Read(); err != nil {
			return err
		}
	}
	if !j.reuse {
		j.reuse = true
		// Earlier routing projections may point into an in-process store. Rebuild them from
		// the private snapshot before allowing the controller to reuse them.
		j.state = &resumeJournalState{records: j.state.records}
		j.detach(j.state)
	}
	if err := j.verify(j.state); err != nil {
		return err
	}
	return validateResumeState(j.state, desc)
}

func (j *ResumeJournal) verify(s *resumeJournalState) error {
	if !s.cacheable {
		// The uncached records may alias custom in-process values. Recheck their current wire
		// contents and hash the entire journal, even on a repeated Validate without another Read.
		if !j.matchesVerified(s.records) {
			return &resumeJournalChanged{owner: j, cause: fmt.Errorf("%w: %w: verified recovery prefix changed", ErrJournalTampered, eventlog.ErrTampered)}
		}
		s.verified, s.verifiedPrefix, s.verifiedHash = false, 0, ""
	}
	if err := s.verify(); err != nil {
		return err
	}
	if s.cacheable {
		j.verified = s.snapshot // private, lossless, and never exposed across Run
		j.verifiedWire = nil
	} else {
		j.verifiedWire = make([]*v1.LogRecord, len(s.records))
		for i, record := range s.records {
			j.verifiedWire[i] = proto.Clone(eventlog.RecordToProto(record)).(*v1.LogRecord)
		}
		j.verified = nil
	}
	return nil
}

func (j *ResumeJournal) verifiedLen() int {
	if j.verifiedWire != nil {
		return len(j.verifiedWire)
	}
	return len(j.verified)
}

func (j *ResumeJournal) matchesVerified(records []eventlog.Record) bool {
	n := j.verifiedLen()
	if len(records) < n {
		return false
	}
	if n == 0 {
		return true
	}
	if j.verifiedWire == nil {
		return reflect.DeepEqual(j.verified, records[:n])
	}
	for i, prior := range j.verifiedWire {
		if !proto.Equal(prior, eventlog.RecordToProto(records[i])) {
			return false
		}
	}
	return true
}

func cloneResumeRecord(record eventlog.Record) eventlog.Record {
	return eventlog.RecordFromProto(proto.Clone(eventlog.RecordToProto(record)).(*v1.LogRecord))
}

func (s *resumeJournalState) validate(desc api.Descriptor) error {
	if err := s.verify(); err != nil {
		return err
	}
	return validateResumeState(s, desc)
}

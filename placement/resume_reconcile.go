package placement

import (
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"slices"
	"sync/atomic"
	"time"

	"google.golang.org/protobuf/proto"

	"github.com/agent-primitives/sessions/api"
	v1 "github.com/agent-primitives/sessions/api/genpb"
	"github.com/agent-primitives/sessions/canon"
	"github.com/agent-primitives/sessions/controller"
	"github.com/agent-primitives/sessions/eventlog"
	"github.com/agent-primitives/sessions/observability"
)

const failedResumeReconcileTimeout = 30 * time.Second

type failedResumeSource struct {
	sourceHead            resumeSourceHead
	expectedHead          resumeSourceHead
	checkpoint            api.SnapshotRef
	requireCheckpointSafe bool
	currentCold           bool
	requirePhysicalID     bool
	// fences are those of the source records and of the records this recovery committed. The chain up
	// to expectedHead covers every other field of a record that this host reads.
	fences []int64
}

type resumeSourceHead struct {
	seq  int64
	hash string
}

type protoRecordReader interface {
	ReadProto(int64) ([]*v1.LogRecord, error)
}

// fenceClaimer is the optional half of a Store that lets a Resume avoid superseding a peer it should
// yield to. Failed-Resume reconciliation needs it: a peer that fenced but has written nothing shows
// only in the fence, and an unconditional mint would supersede it.
type fenceClaimer interface {
	// CurrentFence returns the session's latest fence and mints nothing.
	CurrentFence() (int64, error)
	// NewFenceIfCurrent atomically mints a fence if expectedLastSeq is still the head and fence the
	// current fence. Otherwise it returns eventlog.ErrConflict or ErrFenced and changes nothing.
	NewFenceIfCurrent(expectedLastSeq, fence int64) (int64, error)
}

// resumeFences is one Resume's use of its Store's fenceClaimer. It keeps what the latest call showed
// about other writers for the compute guard: the Resume can fail with an unrelated error, and the
// journal does not show a peer that has only fenced.
type resumeFences struct {
	store fenceClaimer
	// peer is nil while nothing shows another writer, eventlog.ErrFenced or ErrConflict once one was
	// seen, and any other error when a call failed and so left that unknown. A mint clears it, since
	// it supersedes whoever held the fence.
	peer error
}

func (f *resumeFences) current() (int64, error) {
	fence, err := f.store.CurrentFence()
	if err != nil {
		f.peer = err
	}
	return fence, err
}

// require returns eventlog.ErrFenced unless fence is still the session's current one.
func (f *resumeFences) require(fence int64) error {
	current, err := f.current()
	if err == nil && current != fence {
		err = eventlog.ErrFenced
		f.peer = err
	}
	return err
}

func (f *resumeFences) mintIfCurrent(expectedLastSeq, fence int64) (int64, error) {
	minted, err := f.store.NewFenceIfCurrent(expectedLastSeq, fence)
	f.peer = err
	return minted, err
}

// claimResumeFence mints the turn's fence for a Resume that will suspend the compute again if it
// fails. base and head are the session's fence and head before Restore. If either has moved, a peer
// may be using the compute, so it mints nothing and returns 0: the peer can still commit, and this
// Resume must not suspend the compute. A cursor-checked Resume fails on a moved head instead.
func (p *Placer) claimResumeFence(log eventlog.Store, fences *resumeFences, sessionUID string, base, head int64, expected *int64) (int64, error) {
	if expected != nil {
		// As in resumeFence: a Fork must not miss this mint.
		if err := p.sessions.markCheckpoint(sessionUID); err != nil {
			return 0, err
		}
		defer p.sessions.endCheckpoint(sessionUID)
	}
	fence, err := fences.mintIfCurrent(head, base)
	if errors.Is(err, eventlog.ErrConflict) || errors.Is(err, eventlog.ErrFenced) {
		return 0, checkResumeHead(log, expected)
	}
	return fence, err
}

// maxFenceAttempts bounds how often boundResumeFence chases peers that keep fencing: it holds the
// session guard, so it then fails with their retryable eventlog.ErrFenced.
const maxFenceAttempts = 3

// boundResumeFence mints the turn's fence for a Resume bound to source that claimed none after
// Restore. It supersedes a peer that has only fenced, as any Resume does. A journal that moved from
// source refuses this Resume anyway, so that is checked before the mint: the writer that moved it can
// then go on. A nil fences cannot compare and mint in one step, so a write in between still loses.
func (p *Placer) boundResumeFence(log eventlog.Store, fences *resumeFences, sessionUID string, source failedResumeSource, expected *int64) (int64, error) {
	if err := checkResumeHead(log, expected); err != nil {
		return 0, err
	}
	if err := source.requireUnchanged(log); err != nil {
		return 0, err
	}
	if fences == nil {
		return p.resumeFence(log, sessionUID, expected)
	}
	if expected != nil {
		// As in resumeFence: a Fork must not miss this mint.
		if err := p.sessions.markCheckpoint(sessionUID); err != nil {
			return 0, err
		}
		defer p.sessions.endCheckpoint(sessionUID)
	}
	for attempt := 1; ; attempt++ {
		current, err := fences.current()
		if err != nil {
			return 0, err
		}
		fence, err := fences.mintIfCurrent(source.head(), current)
		switch {
		case errors.Is(err, eventlog.ErrFenced) && attempt < maxFenceAttempts:
			continue // another peer fenced since the read; supersede that one too
		case errors.Is(err, eventlog.ErrConflict):
			if err := checkResumeHead(log, expected); err != nil {
				return 0, err
			}
			return 0, fmt.Errorf("%w: journal changed after Restore", eventlog.ErrConflict)
		}
		return fence, err
	}
}

func failedResumeReconcileSource(records []eventlog.Record, sessionUID string,
	capabilities api.RuntimeCapabilities,
) (failedResumeSource, bool) {
	checkpoint, ok := ownSuspendRef(records, sessionUID)
	if !ok {
		return failedResumeSource{}, false
	}
	current, currentCold := currentOwnedSuspend(records, sessionUID)
	currentCold = currentCold && current == checkpoint
	head := resumeSourceHead{}
	if len(records) > 0 {
		last := records[len(records)-1]
		head = resumeSourceHead{seq: last.Seq, hash: last.Hash}
	}
	fences := make([]int64, len(records))
	for i, record := range records {
		fences[i] = record.Fence
	}
	return failedResumeSource{
		sourceHead:            head,
		expectedHead:          head,
		checkpoint:            checkpoint,
		requireCheckpointSafe: capabilities.MemorySnapshot,
		currentCold:           currentCold,
		requirePhysicalID:     capabilities.MemorySnapshot,
		fences:                fences,
	}, true
}

func (s failedResumeSource) canReconcile() bool {
	return s.currentCold
}

func isReconcileContention(err error) bool {
	return errors.Is(err, eventlog.ErrConflict) || errors.Is(err, eventlog.ErrFenced) ||
		errors.Is(err, eventlog.ErrDeleted) || errors.Is(err, ErrCheckpointing) ||
		errors.Is(err, ErrSessionBusy)
}

func (s failedResumeSource) head() int64 {
	return s.expectedHead.seq
}

func (s *failedResumeSource) observe(record eventlog.Record) bool {
	if record.Seq != s.expectedHead.seq+1 || record.PrevHash != s.expectedHead.hash || record.Hash == "" {
		return false
	}
	s.expectedHead = resumeSourceHead{seq: record.Seq, hash: record.Hash}
	s.fences = append(s.fences, record.Fence)
	return true
}

func (s failedResumeSource) requireUnchanged(log eventlog.Store) error {
	if err := eventlog.CheckWritable(log); err != nil {
		return err
	}
	head, err := log.Head()
	if err != nil {
		return err
	}
	if head != s.expectedHead.seq {
		return fmt.Errorf("%w: journal changed after Restore", eventlog.ErrConflict)
	}
	if head == 0 {
		return nil
	}
	records, err := log.Read(head)
	if err != nil {
		return err
	}
	if len(records) == 1 && records[0].Seq == head && records[0].Hash != s.expectedHead.hash {
		return recoveryEvidenceChanged()
	}
	if len(records) != 1 || records[0].Seq != head {
		return fmt.Errorf("%w: journal source changed after Restore", eventlog.ErrConflict)
	}
	return nil
}

func (s failedResumeSource) bind(records []eventlog.Record) error {
	if len(records) > 0 && records[len(records)-1].Seq == s.expectedHead.seq && records[len(records)-1].Hash != s.expectedHead.hash {
		return recoveryEvidenceChanged()
	}
	if !sourceHeadsMatch(records, s.sourceHead, s.expectedHead) {
		return fmt.Errorf("%w: journal source changed during recovery", eventlog.ErrConflict)
	}
	return nil
}

// readUnchanged reads the journal after a failed Resume and refuses one that is not the source plus
// the records recovery committed: it must verify from genesis to the expected head hash and carry the
// same fences. wire is the evidence requireSameJournal compares again after the capture.
func (s failedResumeSource) readUnchanged(log eventlog.Store) (records []eventlog.Record, wire []byte, err error) {
	records, wire, err = readVerifiedJournal(log)
	if err != nil {
		return nil, nil, err
	}
	if err := s.bind(records); err != nil {
		return nil, nil, err
	}
	if !slices.EqualFunc(records, s.fences, func(r eventlog.Record, fence int64) bool { return r.Fence == fence }) {
		return nil, nil, recoveryEvidenceChanged()
	}
	return records, wire, nil
}

// readVerifiedJournal reads the whole journal and verifies its chain, from the stored protobuf records
// where the store exposes them. wire is a detached encoding of every record, including what the chain
// does not cover: the fence and, for stored records, unknown fields.
func readVerifiedJournal(log eventlog.Store) (records []eventlog.Record, wire []byte, err error) {
	if err := eventlog.CheckWritable(log); err != nil {
		return nil, nil, err
	}
	var stored []*v1.LogRecord
	var verifyErr error
	if reader, ok := log.(protoRecordReader); ok {
		if stored, err = reader.ReadProto(1); err != nil {
			return nil, nil, err
		}
		verifyErr = verifyProtoRecords(stored)
		records = make([]eventlog.Record, len(stored))
		for i, record := range stored {
			records[i] = eventlog.RecordFromProto(record)
		}
	} else {
		if records, err = log.Read(1); err != nil {
			return nil, nil, err
		}
		verifyErr = eventlog.VerifyChain("", records)
		stored = make([]*v1.LogRecord, len(records))
		for i, record := range records {
			stored[i] = eventlog.RecordToProto(record)
		}
	}
	if errors.Is(verifyErr, eventlog.ErrTampered) {
		return nil, nil, markJournalVerificationFailure(fmt.Errorf("%w: %w", controller.ErrJournalTampered, verifyErr))
	}
	if verifyErr != nil {
		return nil, nil, verifyErr
	}
	wire, err = marshalResumeEvidence(stored)
	return records, wire, err
}

// requireSameJournal refuses a journal that no longer encodes to wire.
func requireSameJournal(log eventlog.Store, wire []byte) error {
	_, current, err := readVerifiedJournal(log)
	switch {
	case err != nil:
		return err
	case bytes.Equal(current, wire):
		return nil
	case bytes.HasPrefix(current, wire):
		return fmt.Errorf("%w: journal advanced during reconciliation", eventlog.ErrConflict)
	default:
		return recoveryEvidenceChanged()
	}
}

// marshalResumeEvidence length-prefixes each record, so one journal's encoding is a prefix of
// another's only when its records are.
func marshalResumeEvidence(records []*v1.LogRecord) ([]byte, error) {
	size := len(records) * 8
	for _, record := range records {
		size += proto.Size(record)
	}
	wire := make([]byte, 0, size)
	for _, record := range records {
		wire = binary.BigEndian.AppendUint64(wire, uint64(proto.Size(record)))
		var err error
		if wire, err = (proto.MarshalOptions{Deterministic: true}).MarshalAppend(wire, record); err != nil {
			return nil, err
		}
	}
	return wire, nil
}

func recoveryEvidenceChanged() error {
	return markJournalVerificationFailure(fmt.Errorf("%w: %w: verified recovery evidence changed", controller.ErrJournalTampered, eventlog.ErrTampered))
}

// failedResumeStore binds Controller.Resume's read to the source selected before Restore and
// records append contention that the controller intentionally hides behind a harness error.
type failedResumeStore struct {
	eventlog.Store
	source    *failedResumeSource
	contended atomic.Bool
}

func (s *failedResumeStore) Read(from int64) ([]eventlog.Record, error) {
	if from != 1 || s.source == nil {
		return s.Store.Read(from)
	}
	records, err := s.Store.Read(from)
	if err != nil {
		return nil, err
	}
	if err := s.source.bind(records); err != nil {
		return nil, err
	}
	return records, nil
}

func (s *failedResumeStore) Append(expectedLastSeq, fence int64, event api.Event) (eventlog.Record, error) {
	record, err := s.Store.Append(expectedLastSeq, fence, event)
	if errors.Is(err, eventlog.ErrConflict) || errors.Is(err, eventlog.ErrFenced) || errors.Is(err, eventlog.ErrDeleted) {
		s.contended.Store(true)
	}
	return record, err
}

func (s *failedResumeStore) CheckWritable() error { return eventlog.CheckWritable(s.Store) }

func sourceHeadsMatch(records []eventlog.Record, source, expected resumeSourceHead) bool {
	if expected.seq == 0 {
		return len(records) == 0
	}
	if len(records) == 0 || records[len(records)-1].Seq != expected.seq || records[len(records)-1].Hash != expected.hash {
		return false
	}
	if source == expected {
		return true
	}
	if source.seq == 0 {
		return true
	}
	for _, record := range records {
		if record.Seq == source.seq {
			return record.Hash == source.hash
		}
	}
	return false
}

func verifyProtoRecords(records []*v1.LogRecord) error {
	previous := ""
	for _, record := range records {
		if record.GetPrevHash() != previous {
			return fmt.Errorf("%w: prev_hash mismatch at seq %d", eventlog.ErrTampered, record.GetSeq())
		}
		want, err := canon.HashRecordProto(previous, record.GetSeq(), record.GetEvent())
		if err != nil {
			return err
		}
		if record.GetContentHash() != want {
			return fmt.Errorf("%w: content_hash mismatch at seq %d", eventlog.ErrTampered, record.GetSeq())
		}
		previous = record.GetContentHash()
	}
	return nil
}

func currentOwnedSuspend(records []eventlog.Record, sessionUID string) (api.SnapshotRef, bool) {
	for i := len(records) - 1; i >= 0; i-- {
		event := records[i].Event
		state, moves := ownershipEvent(event)
		if !moves {
			continue
		}
		if state != api.ComputeCold || event.Kind != api.EventLifecycle || event.Lifecycle == nil ||
			event.Lifecycle.Kind != api.LifecycleSuspend || event.Lifecycle.Snapshot == nil ||
			event.Lifecycle.Snapshot.Local != sessionUID {
			return api.SnapshotRef{}, false
		}
		return *event.Lifecycle.Snapshot, true
	}
	return api.SnapshotRef{}, false
}

func (p *Placer) reconcileFailedResume(ctx context.Context, log eventlog.Store, sessionUID string,
	source failedResumeSource, observer controller.Observer, guard *computeGuard, fence int64,
) {
	ctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), failedResumeReconcileTimeout)
	defer cancel()
	ctx, finish := observability.BeginDebug(ctx, p.logger, "placement", "reconcile_failed_resume", "session_uid", sessionUID)
	if err := p.sessions.markCheckpoint(sessionUID); err != nil {
		finish(err, "error_kind", placementErrorKind(err), "reconciled", false, "reason", "checkpoint_busy")
		return
	}
	defer p.sessions.endCheckpoint(sessionUID)

	records, wire, err := source.readUnchanged(log)
	if err == nil {
		checkpoint := recordedCheckpoint(records, sessionUID)
		if checkpoint != source.checkpoint {
			finish(nil, "reconciled", false, "reason", "checkpoint_changed")
			return
		}
	}
	if err == nil && source.requireCheckpointSafe {
		err = controller.ValidateCheckpointState(records)
	}
	recordedInstance, _ := controller.LatestComputeInstance(records, p.ranHere)
	if err == nil && source.requirePhysicalID && guard.inc.ComputeInstance == "" {
		finish(nil, "reconciled", false, "reason", "compute_instance_unknown")
		return
	}
	if err == nil && recordedInstance != "" && guard.inc.ComputeInstance != recordedInstance {
		finish(nil, "reconciled", false, "reason", "compute_instance_changed")
		return
	}
	if err != nil {
		finish(err, "error_kind", placementErrorKind(err), "reconciled", false)
		return
	}
	if fence == 0 {
		finish(nil, "reconciled", false, "reason", "fence_unavailable")
		return
	}
	captured := false
	_, err = p.suspend(ctx, log, sessionUID, &suspendCursor{head: source.head(), fence: fence, observer: observer}, &suspendJournal{
		records:                records,
		incarnationID:          guard.inc.ID,
		computeInstance:        guard.inc.ComputeInstance,
		requireCheckpointSafe:  source.requireCheckpointSafe,
		captured:               &captured,
		expectedSnapshotLocal:  sessionUID,
		skipRecordedCheckpoint: true,
		// A newer Resume may hold this compute and have written nothing yet, so an unchanged head does
		// not show that the compute is still this operation's to suspend.
		beforeCapture: func() error { return guard.fences.require(fence) },
		afterCapture: func() error {
			if err := requireSameJournal(log, wire); err != nil {
				return err
			}
			// Append refuses a superseded fence itself, but a repeated ref appends nothing.
			return guard.fences.require(fence)
		},
	})
	finish(err, "error_kind", placementErrorKind(err), "captured", captured, "reconciled", err == nil)
	if err == nil || captured {
		guard.disarm()
	}
	if captured && err != nil {
		observability.Logger(ctx, p.logger).WarnContext(ctx,
			"failed Resume captured compute but could not record SUSPEND",
			"component", "placement",
			"operation", "reconcile_failed_resume",
			"session_uid", sessionUID,
			"incarnation_id", guard.inc.ID,
			"error_kind", placementErrorKind(err),
		)
	}
}

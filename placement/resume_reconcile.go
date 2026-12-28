package placement

import (
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"fmt"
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
	evidence              failedResumeEvidence
}

type resumeSourceHead struct {
	seq  int64
	hash string
}

type protoRecordReader interface {
	ReadProto(int64) ([]*v1.LogRecord, error)
}

type failedResumeEvidence struct {
	wire      []byte
	count     int
	exactWire bool
	captured  bool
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
	return failedResumeSource{
		sourceHead:            head,
		expectedHead:          head,
		checkpoint:            checkpoint,
		requireCheckpointSafe: capabilities.MemorySnapshot,
		currentCold:           currentCold,
		requirePhysicalID:     capabilities.MemorySnapshot,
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
	if !s.evidence.observe(record) {
		return false
	}
	s.expectedHead = resumeSourceHead{seq: record.Seq, hash: record.Hash}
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

func (s *failedResumeSource) capture(log eventlog.Store, sourceRecords []eventlog.Record) error {
	records := sourceRecords
	evidence := failedResumeEvidence{}
	var stored []*v1.LogRecord
	if reader, ok := log.(protoRecordReader); ok {
		var err error
		stored, err = reader.ReadProto(1)
		if err != nil {
			return err
		}
		evidence.exactWire = true
		records = make([]eventlog.Record, len(stored))
		for i, record := range stored {
			records[i] = eventlog.RecordFromProto(record)
		}
	} else {
		stored = make([]*v1.LogRecord, len(records))
		for i, record := range records {
			stored[i] = eventlog.RecordToProto(record)
		}
	}
	if err := s.bind(records); err != nil {
		return err
	}
	wire, err := marshalResumeEvidence(stored)
	if err != nil {
		return err
	}
	evidence.wire = wire
	evidence.count = len(stored)
	evidence.captured = true
	s.evidence = evidence
	return nil
}

func (e *failedResumeEvidence) observe(record eventlog.Record) bool {
	if !e.captured {
		return true
	}
	wire, err := appendResumeEvidence(e.wire, eventlog.RecordToProto(record))
	if err != nil {
		return false
	}
	e.wire = wire
	e.count++
	return true
}

func (e failedResumeEvidence) readUnchanged(log eventlog.Store, verify bool) ([]eventlog.Record, error) {
	if !e.captured {
		return nil, errors.New("placement: recovery journal evidence was not captured")
	}
	if err := eventlog.CheckWritable(log); err != nil {
		return nil, err
	}
	var records []*v1.LogRecord
	var domain []eventlog.Record
	if e.exactWire {
		reader, ok := log.(protoRecordReader)
		if !ok {
			return nil, errors.New("placement: exact recovery journal reader disappeared")
		}
		var err error
		records, err = reader.ReadProto(1)
		if err != nil {
			return nil, err
		}
		if verify {
			if err := verifyProtoRecords(records); err != nil {
				if errors.Is(err, eventlog.ErrTampered) {
					return nil, markJournalVerificationFailure(fmt.Errorf("%w: %w", controller.ErrJournalTampered, err))
				}
				return nil, err
			}
		}
		domain = make([]eventlog.Record, len(records))
		for i, record := range records {
			domain[i] = eventlog.RecordFromProto(record)
		}
	} else {
		var err error
		domain, err = log.Read(1)
		if err != nil {
			return nil, err
		}
		if verify {
			if err := eventlog.VerifyChain("", domain); err != nil {
				if errors.Is(err, eventlog.ErrTampered) {
					return nil, markJournalVerificationFailure(fmt.Errorf("%w: %w", controller.ErrJournalTampered, err))
				}
				return nil, err
			}
		}
		records = make([]*v1.LogRecord, len(domain))
		for i, record := range domain {
			records[i] = eventlog.RecordToProto(record)
		}
	}
	prefix := min(len(records), e.count)
	wire, err := marshalResumeEvidence(records[:prefix])
	if err != nil {
		return nil, err
	}
	if len(records) < e.count || !bytes.Equal(e.wire, wire) {
		return nil, recoveryEvidenceChanged()
	}
	if len(records) > e.count {
		return nil, fmt.Errorf("%w: journal advanced during recovery", eventlog.ErrConflict)
	}
	return domain, nil
}

func marshalResumeEvidence(records []*v1.LogRecord) ([]byte, error) {
	size := len(records) * 8
	for _, record := range records {
		size += proto.Size(record)
	}
	wire := make([]byte, 0, size)
	for _, record := range records {
		var err error
		wire, err = appendResumeEvidence(wire, record)
		if err != nil {
			return nil, err
		}
	}
	return wire, nil
}

func appendResumeEvidence(wire []byte, record *v1.LogRecord) ([]byte, error) {
	var size [8]byte
	binary.BigEndian.PutUint64(size[:], uint64(proto.Size(record)))
	wire = append(wire, size[:]...)
	return (proto.MarshalOptions{Deterministic: true}).MarshalAppend(wire, record)
}

func recoveryEvidenceChanged() error {
	return markJournalVerificationFailure(fmt.Errorf("%w: %w: verified recovery evidence changed", controller.ErrJournalTampered, eventlog.ErrTampered))
}

func (e failedResumeEvidence) requireUnchanged(log eventlog.Store) error {
	_, err := e.readUnchanged(log, true)
	return err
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

	records, err := source.evidence.readUnchanged(log, true)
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
		records:               records,
		incarnationID:         guard.inc.ID,
		computeInstance:       guard.inc.ComputeInstance,
		requireCheckpointSafe: source.requireCheckpointSafe,
		captured:              &captured,
		expectedSnapshotLocal: sessionUID,
		beforePublish:         func() error { return source.evidence.requireUnchanged(log) },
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

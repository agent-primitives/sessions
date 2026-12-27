package placement

import (
	"context"
	"errors"
	"fmt"
	"reflect"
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
	records               []*v1.LogRecord
	checkpoint            api.SnapshotRef
	requireCheckpointSafe bool
	exactWire             bool
	currentCold           bool
}

type protoRecordReader interface {
	ReadProto(int64) ([]*v1.LogRecord, error)
}

func failedResumeReconcileSource(log eventlog.Store, records []eventlog.Record, sessionUID string,
	capabilities api.RuntimeCapabilities,
) (failedResumeSource, bool, error) {
	checkpoint, ok := ownSuspendRef(records, sessionUID)
	if !ok {
		return failedResumeSource{}, false, nil
	}
	current, currentCold := currentOwnedSuspend(records, sessionUID)
	currentCold = currentCold && current == checkpoint
	detached := make([]*v1.LogRecord, len(records))
	for i, record := range records {
		detached[i] = proto.Clone(eventlog.RecordToProto(record)).(*v1.LogRecord)
	}
	exactWire := false
	if reader, ok := log.(protoRecordReader); ok {
		stored, err := reader.ReadProto(1)
		if err != nil {
			return failedResumeSource{}, false, err
		}
		if len(stored) != len(records) {
			return failedResumeSource{}, false, fmt.Errorf("%w: journal changed while Resume captured its source", eventlog.ErrConflict)
		}
		for i, record := range stored {
			if !reflect.DeepEqual(eventlog.RecordFromProto(record), records[i]) {
				return failedResumeSource{}, false, fmt.Errorf("%w: journal changed while Resume captured its source", eventlog.ErrConflict)
			}
			detached[i] = proto.Clone(record).(*v1.LogRecord)
		}
		exactWire = true
	}
	return failedResumeSource{
		records:               detached,
		checkpoint:            checkpoint,
		requireCheckpointSafe: capabilities.MemorySnapshot,
		exactWire:             exactWire,
		currentCold:           currentCold,
	}, true, nil
}

func (s failedResumeSource) canReconcile() bool {
	return s.currentCold && (s.checkpoint.ExternalURI != "" || s.requireCheckpointSafe)
}

func (s failedResumeSource) matches(records []eventlog.Record) bool {
	if len(records) != len(s.records) {
		return false
	}
	for i, record := range records {
		if !proto.Equal(s.records[i], eventlog.RecordToProto(record)) {
			return false
		}
	}
	return true
}

func (s failedResumeSource) head() int64 {
	if len(s.records) == 0 {
		return 0
	}
	return s.records[len(s.records)-1].GetSeq()
}

func (s failedResumeSource) withRecords(records []*v1.LogRecord) failedResumeSource {
	for _, record := range records {
		s.records = append(s.records, proto.Clone(record).(*v1.LogRecord))
	}
	return s
}

func (s failedResumeSource) requireUnchanged(log eventlog.Store) error {
	records, err := s.read(log)
	if err != nil {
		return err
	}
	if records == nil {
		return fmt.Errorf("%w: journal changed after Restore", eventlog.ErrConflict)
	}
	return nil
}

func (s failedResumeSource) read(log eventlog.Store) ([]eventlog.Record, error) {
	if s.exactWire {
		reader, ok := log.(protoRecordReader)
		if !ok {
			return nil, errors.New("placement: exact recovery journal reader disappeared")
		}
		stored, err := reader.ReadProto(1)
		if err != nil {
			return nil, err
		}
		if err := verifyProtoRecords(stored); err != nil {
			return nil, markJournalVerificationFailure(fmt.Errorf("%w: %w", controller.ErrJournalTampered, err))
		}
		if len(stored) != len(s.records) {
			return nil, nil
		}
		out := make([]eventlog.Record, len(stored))
		for i, record := range stored {
			if !proto.Equal(s.records[i], record) {
				return nil, nil
			}
			out[i] = eventlog.RecordFromProto(record)
		}
		return out, nil
	}
	records, err := log.Read(1)
	if err != nil {
		return nil, err
	}
	if err := eventlog.VerifyChain("", records); err != nil {
		if errors.Is(err, eventlog.ErrTampered) {
			return nil, markJournalVerificationFailure(fmt.Errorf("%w: %w", controller.ErrJournalTampered, err))
		}
		return nil, err
	}
	if !s.matches(records) {
		return nil, nil
	}
	return records, nil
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
	source failedResumeSource, observer controller.Observer, guard *computeGuard,
) {
	if err := p.sessions.markCheckpoint(sessionUID); err != nil {
		return
	}
	defer p.sessions.endCheckpoint(sessionUID)

	ctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), failedResumeReconcileTimeout)
	defer cancel()
	ctx, finish := observability.BeginDebug(ctx, p.logger, "placement", "reconcile_failed_resume", "session_uid", sessionUID)

	records, err := source.read(log)
	if err == nil && records == nil {
		finish(nil, "reconciled", false, "reason", "journal_changed")
		return
	}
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
	if err == nil && recordedInstance != "" && guard.inc.ComputeInstance != recordedInstance {
		finish(nil, "reconciled", false, "reason", "compute_instance_changed")
		return
	}
	if err != nil {
		finish(err, "error_kind", placementErrorKind(err), "reconciled", false)
		return
	}

	captured := false
	_, err = p.suspend(ctx, log, sessionUID, nil, &suspendJournal{
		records:               records,
		observer:              observer,
		computeInstance:       guard.inc.ComputeInstance,
		requireCheckpointSafe: source.requireCheckpointSafe,
		captured:              &captured,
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

---
category: Compatibility
---

- A `REQUIRES_MEMORY_SNAPSHOT` Fork of a locally active parent now returns `ABORTED` with
  `agentsessions/SESSION_BUSY` without ending or fencing the turn. Earlier hosts let Fork proceed:
  they fenced and ended the turn, which returned `ABORTED` with
  `agentsessions/CHECKPOINT_IN_PROGRESS`, before attempting the parent checkpoint. Pre-journal
  preparation is now refused the same way as an active turn.
- Memory-tier Suspend and Fork now return `FAILED_PRECONDITION` with
  `agentsessions/CHECKPOINT_INCOMPLETE_TURN` when the latest turn is incomplete and recovery may run
  it again. This includes a turn still running through another writer that shares the journal; a
  retry passes this check after it records `END`. Earlier hosts accepted and checkpointed that
  boundary.
- On a backend that advertises memory snapshots, Suspend now admits the harness before fencing or
  snapshotting. While the caller remains live, an unreachable harness returns `UNAVAILABLE` with
  `agentsessions/HARNESS_UNAVAILABLE`; a descriptor mismatch or invalid harness class returns
  `FAILED_PRECONDITION`.
- Fork failures wrapping `controller.ErrInvalidExecutionLog` or `controller.ErrReplayDiverged` now
  return `FAILED_PRECONDITION` instead of `INTERNAL`. Suspend failures wrapping
  `eventlog.ErrTampered` now return `DATA_LOSS` instead of `INTERNAL`.
- A custom memory `api.Runtime` serving `REQUIRES_MEMORY_SNAPSHOT` harnesses whose compute can
  retain captures must compare its held capture with `SessionSpec.RecordedCheckpoint`,
  `Incarnation.RecordedCheckpoint`, or the ref passed to `Restore`, and return
  `api.ErrMemoryStateLost` before attaching, resuming, or recapturing when they differ. It must also
  repeat the check on compute a resume reports before handing it out. This quarantine obligation
  does not apply to `STATELESS_REPLAY` checkpoints, whose required harness state recovery
  reconstructs from the journal. Each retained memory capture needs a stable, unique identity in its
  `SnapshotRef`; a mutable or reused handle cannot satisfy the comparison. A more specific busy
  refusal or proven permanent memory loss takes precedence. Otherwise, an otherwise-placeable
  suspended incarnation whose newest capture is still uploading is `api.ErrCheckpointPending` until
  it settles; it must then pass the exact identity check, and an unrecorded capture remains
  `api.ErrMemoryStateLost`.
  Upgrade every such Runtime before, or atomically with, Sessions hosts built with this change. On
  rollback, roll back Sessions hosts first; do not restore a non-enforcing Runtime while an
  unrecorded capture may remain.

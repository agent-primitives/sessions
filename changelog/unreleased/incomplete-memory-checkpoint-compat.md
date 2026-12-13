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
  `FAILED_PRECONDITION`. The Suspend RPC uses fixed host-owned text for unavailable admission and an
  unservable stored harness instead of exposing backend diagnostics; direct Go errors retain their
  cause.
- Fork failures wrapping `controller.ErrInvalidExecutionLog` or `controller.ErrReplayDiverged` now
  return `FAILED_PRECONDITION` instead of `INTERNAL`. Suspend now verifies the journal's hash chain
  before routing or snapshotting, on every backend and harness tier; a journal that fails
  verification returns `DATA_LOSS` where earlier hosts accepted the Suspend and appended `SUSPEND`.
  Exec, Resume, Fork and CloseApproval errors from a Runtime, harness or executor that only wrap
  `eventlog.ErrTampered` now return `INTERNAL` instead of `DATA_LOSS`. A genuine `DATA_LOSS`
  response now uses fixed host-owned text without the failing sequence detail.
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
  Before upgrading either component, drain memory checkpoint traffic, then stop every older Sessions
  host sharing the journal and Runtime. Upgrade externally deployed Runtimes before starting hosts
  from the release containing this change; where the Runtime is linked into the Sessions daemon,
  replace the stopped daemon atomically. A mixed host rollout can still let an older host publish an
  unsafe memory checkpoint. For rollback, drain memory checkpoint traffic and stop all upgraded
  Sessions hosts before starting older ones. Do not restore a non-enforcing Runtime while an
  unrecorded capture may remain.

---
category: Fixed
---

- A failed `Resume` after restoring a session's current checkpoint now best-effort snapshots the
  exact actor again and records a fresh `SUSPEND`, instead of leaving it running while the journal
  still reports `COLD`. Reconciliation keeps the original error, runs on a bounded context detached
  from caller cancellation, and refuses changed or checkpoint-unsafe journal evidence. A committed
  reconciliation advances the journal cursor; callers using `expected_last_seq` must read the new
  head before retrying. Custom Runtime implementations with durable or memory checkpoints can now
  receive `Snapshot` after a failed `Resume`; the normal compute-instance and recorded-checkpoint
  requirements apply.

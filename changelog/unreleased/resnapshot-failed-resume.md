---
category: Fixed
---

- An eligible failed `Resume` after restoring the session's current owned checkpoint now best-effort
  snapshots the exact actor again and records a fresh `SUSPEND`. Eligibility requires a non-override
  path and either a reported `ComputeInstance` or a non-memory-capable `api.CleanupRuntime`.
  Reconciliation keeps the original error, runs on a bounded context detached from caller
  cancellation, and refuses changed or checkpoint-unsafe journal evidence. It leaves the compute
  alone once another writer has fenced the session since the restore began, and does not fence that
  writer out unless its own harness connection succeeds, so another host that has just resumed the
  actor can finish. A committed reconciliation advances the journal cursor; callers using
  `expected_last_seq` must read the new head before retrying. Stateless Substrate and override
  recovery retain the compute guard's release/report behavior.

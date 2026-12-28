---
category: Fixed
---

- An eligible failed `Resume` after restoring the session's current owned checkpoint now best-effort
  snapshots the exact actor again and records a fresh `SUSPEND`. Eligibility requires a non-override
  path and either a reported `ComputeInstance` or a non-memory-capable `api.CleanupRuntime`.
  Reconciliation keeps the original error, runs on a bounded context detached from caller
  cancellation, and refuses changed or checkpoint-unsafe journal evidence. It leaves the compute
  alone once a newer writer has fenced the session, so it does not suspend an actor another host has
  just resumed. A committed reconciliation advances the journal cursor; callers using
  `expected_last_seq` must read the new head before retrying. Stateless Substrate and override
  recovery retain the compute guard's release/report behavior.

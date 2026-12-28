---
category: Compatibility
---

- An eligible failed `Resume` may now commit a compensating `SUSPEND` and advance `last_seq`; checked
  retries must refresh the cursor. A custom Runtime can receive this post-`Restore` `Snapshot` only
  on a non-override path when it reports `ComputeInstance`, or when it is a non-memory-capable
  `api.CleanupRuntime`. Stateless Substrate and override recovery remain on the compute-guard path.
  Resume from an owned checkpoint also returns `ABORTED` on peer journal
  movement after Restore even when `expected_last_seq` was omitted, instead of claiming the later
  head without restoring it.

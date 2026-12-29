---
category: Compatibility
---

- An eligible failed `Resume` may now commit a compensating `SUSPEND` and advance `last_seq`;
  checked retries must refresh the cursor. It appends nothing when the runtime returns the
  checkpoint at which the journal is still `COLD`. A custom Runtime can receive this post-`Restore`
  `Snapshot` only on a non-override path when it reports `ComputeInstance`, or when it is a
  non-memory-capable `api.CleanupRuntime`. Stateless Substrate and override recovery remain on the
  compute-guard path. A custom journal must implement the new optional `CurrentFence()` and
  `NewFenceIfCurrent(expectedLastSeq, fence)` for this `Snapshot` to run, and a wrapper around
  `*sqlitelog.Log` must forward them; without both, `Resume` keeps its previous fencing order and a
  failed one keeps the compute-guard behavior. Resume from an owned checkpoint also returns
  `ABORTED` on peer journal movement after Restore even when `expected_last_seq` was omitted,
  instead of claiming the later head without restoring it. On a journal with both methods, that
  refusal does not fence out the peer; without them, a peer that writes between the check and the
  fence mint still can be. On a journal with both methods, a failed `Resume` that has read or minted
  a fence also rereads the session's fence before it asks an `api.CleanupRuntime` to release the
  compute. If another writer has fenced the session, or the fence cannot be read, it releases
  nothing and returns `placement.ErrComputeLeftRunning` with the original error as its cause.

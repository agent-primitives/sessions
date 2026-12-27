---
category: Compatibility
---

- A failed `Resume` may now commit a compensating `SUSPEND` and advance `last_seq`. Clients using
  `expected_last_seq` must read the new cursor before retrying, and custom Runtime implementations
  that own durable or memory checkpoints must accept `Snapshot` after a successful `Restore` whose
  later Resume phase failed. Resume from an owned checkpoint also returns `ABORTED` on peer journal
  movement after Restore even when `expected_last_seq` was omitted, instead of claiming the later
  head without restoring it.

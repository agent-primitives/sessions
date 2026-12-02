---
category: Compatibility
---

- SQLite schema v11 is a stamp-only, one-way migration for hash-bound model-result correlation
  fields. Stop every older writer and embedded client and back up the database and WAL before the
  first v11 open; rollback requires restoring that backup. Existing records keep positional model
  result behavior and unchanged hashes. After recovery refuses an old positional call or its
  re-drive fails, immediate direct fallback output is refused as ambiguous; a fresh model-call retry
  remains supported. The stamp does not protect remote API clients: upgrade remote verification and
  export clients to this release before they audit or export records written in the new format. An
  older `agentctl --server` drops the new fields with its old protos, so `verify` falsely reports a
  `content_hash` mismatch and `replay --json` silently omits the fields. Offline audits must use this
  release's `hack/verify_chain.py`; rebuild any cached `--descriptor` from this release's protos
  before auditing v11 records, or intact records can be reported as `TAMPERED`.

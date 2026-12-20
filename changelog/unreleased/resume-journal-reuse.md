---
category: Changed
---

- Resume shares operation-scoped journal verification and execution/approval projections across
  registry routing, memory-tier preflight, and controller recovery. Storage is still read at each
  boundary. Reuse requires full record equality with an independent snapshot, not just matching
  sequence numbers or hashes; an appended suffix is verified and reprojected, while a changed or
  truncated verified prefix is refused as journal corruption. Memory-tier verification still
  precedes Restore, and checked-cursor and connected-harness checks remain in place.
- Snapshot copies are deferred until memory-tier preflight; stateless Resume uses the normal
  controller verification path without the snapshot-copy cost. View verification checks and
  advances the controller's remembered journal checkpoint so mixed Resume, Outputs, Exec, and
  Replay calls continue to detect truncation and replacement across operations.
- Embedded Go hosts can opt into the same reuse with `controller.NewResumeJournal` and
  `controller.WithResumeJournal`. The view is for one serialized recovery operation, has no
  caller-settable verification flag, and checks the controller's own store before reuse. Domain
  records whose representation changes in a protobuf round trip fall back to fresh verification
  and projection. Independent verified-prefix evidence survives that fallback and reads of an
  unverified suffix, so neither can disable truncation/replacement detection. Non-native values
  use detached protobuf evidence and full-chain verification, preserving live domain types without
  aliasing custom values' private mutable fields. No journal or
  protobuf format changes are required.
- After the first non-cacheable domain representation is observed during memory preflight, the
  view skips further snapshot-copy attempts for that operation. Fresh reads, full verification,
  and independent prefix evidence remain active on that fallback path.

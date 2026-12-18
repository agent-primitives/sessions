---
category: Compatibility
---

- Fork publishes all children together after every child is ready. Unpublished children are
  omitted from `ListSessions`; `Replay` returns no records, and `GetSession`, `Exec`, `Resume`,
  `Fork`, and `DeleteSession` treat their UIDs as unknown. Failed or interrupted forks stay hidden;
  the host attempts to stop children it provisioned before a synchronous failure. The daemon
  and embedded `agentctl` record deletion intent for abandoned children on startup without
  reclaiming compute. Admission refusals leave no child records. If the first runtime call certifies a busy refusal without child
  effects, the SQLite journal drops the reservation instead of adding tombstones.
- Custom `session.SessionStore` implementations must replace `ForkSessionLog` with
  `IsSessionPublished`, `ReserveFork`, `PublishFork`, and `AbortFork`. They can implement
  `DiscardFork` to discard a reservation after a verified no-effect refusal; otherwise the host
  uses `AbortFork`.
- `sqlitelog.Store.Close` can return `ErrForksInFlight` and leave the journal open. Drain active
  forks before retrying Close. Journal schema v12 requires stopping older writers before upgrading.
  New `JOURNAL.fork-lock.N` files copy the journal's permission bits regardless of umask. Creating
  them requires a filesystem that supports hard links. Every journal writer needs write access
  to the slots; existing slots keep their permissions. Do not remove, rename, or replace these
  files while any writer has the journal open.

---
category: Compatibility
---

- Fork publishes all children together after every child is ready. Unpublished children are
  omitted from `ListSessions`; `Replay` returns no records, and `GetSession`, `Exec`, `Resume`,
  `Fork`, and `DeleteSession` treat their UIDs as unknown. Failed or interrupted forks stay hidden;
  the daemon attempts to stop children it provisioned before a synchronous failure. It records
  deletion intent for abandoned children but does not guarantee resource cleanup. Admission
  refusals leave no child records. If the first runtime call certifies a busy refusal without child
  effects, the SQLite journal drops the reservation instead of adding tombstones.
- Custom `session.SessionStore` implementations must replace `ForkSessionLog` with
  `IsSessionPublished`, `ReserveFork`, `PublishFork`, and `AbortFork`. They can implement
  `DiscardFork` to discard a reservation after a verified no-effect refusal; otherwise the host
  uses `AbortFork`.
- `sqlitelog.Store.Close` can return `ErrForksInFlight` and leave the journal open. Drain active
  forks before retrying Close. Journal schema v12 requires stopping older writers before upgrading.
  Do not remove, rename, or replace `JOURNAL.fork-lock.N` files while any writer has the journal open.

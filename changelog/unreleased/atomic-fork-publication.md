---
category: Compatibility
---

- Fork publishes all children together after every child is ready. Unpublished children are
  omitted from `ListSessions`; `Replay` returns no records, and `GetSession`, `Exec`, `Resume`,
  `Fork`, and `DeleteSession` treat their UIDs as unknown. Failed or interrupted forks stay hidden.
  On synchronous failure, rollback attempts to release Substrate actors and fork tags by exact
  provider UID, without suspending actors or deleting replacements under the same name. Uncertain
  outcomes retain ownership evidence, and tags stay when their borrowers may remain. A verified
  pre-write clone refusal, such as a template UID mismatch, releases the tag by UID without an
  actor delete. The host no longer calls `Stop` for failed forks; custom runtimes can opt in to host-side rollback with
  `api.ResourceReleaseRuntime`.
  Host-side rollback requires a cleanup key (`WithCleanupKey` for Substrate library users).
  `DeleteSession` still records intent only. The daemon and embedded `agentctl` record deletion
  intent for abandoned children on startup without reclaiming compute. Admission refusals leave
  no child records. If the first runtime call certifies a busy refusal without child effects, the
  SQLite journal drops the reservation instead of adding tombstones.
- Custom `session.SessionStore` implementations must replace `ForkSessionLog` with
  `IsSessionPublished`, `ReserveFork`, `PublishFork`, and `AbortFork`. They can implement
  `DiscardFork` to discard a reservation after a verified no-effect refusal; otherwise the host
  uses `AbortFork`.
- `sqlitelog.Store.Close` can return `ErrForksInFlight` and leave the journal open. Drain active
  forks before retrying Close. Journal schema v12 requires stopping older writers before upgrading.
  Fork-owner slots debut with this unreleased v12. If a pre-fix v12 Windows build was deployed from
  source, drain its forks, disable its restart, and confirm it has exited before starting a fixed
  writer, even for an already-v12 journal. Do not restart or roll back to it while a fixed writer can
  access the journal; the shared v12 stamp cannot fence their different lock namespaces.
  New `JOURNAL.fork-lock.N` files copy the journal's permission bits regardless of umask. When that
  name leaves no room for SQLite's rollback journal, an ASCII journal name uses a bounded
  `.fork-lock.<sha256>` name derived from the journal's directory entry and owner number. A
  non-ASCII journal name is refused at that boundary because filesystem normalization can expose
  a shorter legacy alias; an already initialized legacy slot remains in use for mixed-version
  safety. Creating the files requires a filesystem that supports hard links. Writers using bounded
  slots, and every Windows writer, also need read access to the journal directory. Every writer
  needs write access to the slots; existing slots keep their permissions. Do not remove, rename, or
  replace these files while any writer has the journal open. Windows journal aliases whose resolved
  spelling differs at all are refused for fork ownership. This includes case-only paths and can
  include lowercase drive-letter spellings and 8.3 short names.

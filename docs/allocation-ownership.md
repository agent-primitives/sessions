# Durable allocation ownership

Placement records Create/Restore intent in SQLite before runtime I/O, then acknowledges the
returned session-scoped handle. An unresolved attempt survives failure and restart, including a
runtime refusal before allocation: the recorder cannot prove whether an error left resources behind.
Only the returned handle is retained, not addresses, tokens or worker metadata. Runtimes must return
a nonempty `Incarnation.ID` from Create/Restore regardless of the log implementation. SQLite-tracked
placement enforces this requirement: an empty ID fails confirmation with
`sqlitelog.ErrAllocationConflict` before dialing and leaves the attempt unresolved. The handle is
not the compute-instance identity used to detect replacement. Standalone logs without the optional
recorder retain their existing behavior.

Once the runtime returns a handle, confirmation uses a separate five-second timeout, independent
of client cancellation. A failed confirmation leaves the durable attempt unresolved. Successful
confirmation atomically retires prior confirmed, unreleased attempts with the same session, backend
key and handle, keeping the attempt being confirmed. Repeated Execs and Resumes that return the
same handle therefore retain one live row, not one per turn. A replaced compute instance can reuse
that handle; it does not identify an immutable resource. Unknown outcomes, distinct handles or
sessions, distinct nonempty backend keys and released history are preserved; repeated failures can
still grow the ledger. Backends without `api.CleanupRuntime` record an empty key: different key-less
configurations returning the same handle for the same session compact into one row. These rows have
no safe release route. This is an incomplete intent ledger, not an authoritative cleanup inventory
or a per-call audit log.

Repeating confirmation of a retained attempt with the same handle, or with UIDs it already
confirmed, is harmless, including after release. After release, a UID not yet confirmed is a
conflict, and the repeat retires no other attempt. Confirming or releasing a compacted attempt
returns `sqlitelog.ErrAllocationNotFound`. If a late confirmation retires a row already paged for
cleanup, reread the live inventory and retry its idempotent release; the surviving row remains
unreleased.

`api.CleanupRuntime` is an optional, non-destructive release contract. Local and remote backends
opt in using configuration keys; unsupported backends record an empty key instead of guessing a
safe release route. The ledger does not run cleanup. Separately, a failed `Exec` or `Resume`
releases the compute it allocated through
`ReleaseSession` when the journal records nothing that owns it (spec `RT-7`).

## Resource plans

A runtime with dedicated per-session resources can implement `api.ResourceCleanupRuntime` (spec
`RT-4j`). Substrate does when the daemon gives it a cleanup key. Placement then records the
operation's complete resource plan before I/O: provider-opaque references, and which resource
borrows which (a memory-tier fork child borrows its tag's snapshot). The runtime returns the UIDs it
proved it created in `Incarnation.Cleanup`, also with an error, and placement confirms them on the
same bounded context. A reference outside the plan, a changed UID or a changed borrower is a
conflict. A lost response leaves the resource unconfirmed. A success that proves no UID, such as an
Exec that re-attaches to an existing actor, drops its plan and is confirmed by its handle like any
other attempt, and a Restore that proves the same UIDs as an earlier attempt replaces it, so the
ledger does not grow by a row per turn. A Fork child's plan is recorded just before its runtime
Fork, without publishing the child. A journal records plans only through the optional
`BeginPlannedAllocation` and `BeginUnpublishedAllocation`. If the first runtime call certifies
it refused as busy without attempting a child resource mutation, the SQLite store drops the hidden
reservation and its speculative plan. Otherwise, a failed batch keeps its hidden children and
ownership evidence for a future worker. If the tombstone write fails, the rows stay `ACTIVE` and
recovery skips them until the reserving Store closes or its process exits. On synchronous failure the
host can use `api.ResourceReleaseRuntime` for children whose `Runtime.Fork` succeeded, using matching
plan and UID evidence even if confirmation fails. A borrower must be deleted or authoritatively
absent before its dependency is released. Unknown outcomes and backends without exact release stay unresolved;
there is no fallback to `Stop` and no durable release receipt.

## Compatibility

Version 7 adds the allocation ledger and inventory completeness/evidence columns. Version 12 adds
fork reservations, not a cleanup worker. Stop **all** old daemon and embedded writers before migration.
Fork-owner slots debut with this unreleased v12. If a pre-fix v12 Windows build was deployed from
source, drain its forks, disable its restart, and confirm every such writer has exited before
starting a fixed writer, even if the journal is already stamped v12. Do not restart or roll back to
that build while a fixed writer can access the journal: both accept v12, so the schema stamp cannot
fence their different lock namespaces. Back up first: there is no downgrade to v0.3.0 or older after
migration, and an already-open old writer cannot be fenced by a schema stamp.

All inventories, including fresh metadata rows and implicit logs, remain incomplete. Tracking
Create/Restore alone cannot cover a subsequent legacy Fork. Neither an empty ledger, a successful
fork nor a later tracked restore establishes completeness. A host embedding `sqlitelog` may call
`Store.CertifyInventory` only after reconciling every namespace, runtime override and failed-fork
allocation; its evidence is persisted. Resource confirmation/release never auto-certifies inventory.

Version 10 adds the resource plan tables. At startup the daemon and embedded `agentctl` call
`Store.RecoverForks`, which tombstones only abandoned reservations. A SQLite write lock on a
reusable `JOURNAL.fork-lock.N` slot distinguishes a live owner from abandonment without a timer.
When that name leaves no room for SQLite's rollback journal, the slot uses a bounded
`.fork-lock.<sha256>` name derived from an ASCII journal's directory entry and owner number. A
non-ASCII journal name is refused at that boundary because a filesystem-normalized alias may still
reach the legacy slot. An already initialized legacy slot remains in use for mixed-version safety.
Both patterns are reserved; do not use them for another journal. Writers using bounded slots need
read access to the directory in addition to the write and search access needed to create a slot;
every Windows writer needs that read access. On Windows, journal aliases whose resolved spelling
differs at all are refused for fork ownership. This includes case-only paths and can include
lowercase drive-letter spellings and 8.3 short names; use the canonical path.
A read-only slot causes recovery or reservation to fail rather than assume ownership. Treat
these files like SQLite's `-wal` and `-shm` files: never remove, rename, or replace them while any
host has the journal open. Do not open the journal through hard-link aliases; SQLite can use
different WAL files for the same database and corrupt it. `Store.Close` returns `ErrForksInFlight`
and leaves the lock held if any reservation is live. Stop admitting requests, let them publish or
abort, and retry Close. A plain open does not recover batches. Rollout steps are in
[spec §18](../spec.md#18-versioning-and-compatibility).

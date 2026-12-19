---
category: Compatibility
---

- These recovery compatibility changes require a v0 minor release under
  [spec §18](../../spec.md#18-versioning-and-compatibility): previously accepted memory-tier
  recovery is now refused, and unfinished identity-less legacy recovery gains a mandatory
  `Describe` dependency. They must not ship in a patch release.
- `Resume` refuses ordinary unfinished `REQUIRES_MEMORY_SNAPSHOT` turns before `Harness.Run`,
  with `FAILED_PRECONDITION` and ErrorInfo reason `MEMORY_RESUME_UNSAFE`. Direct Go callers match
  `controller.ErrUnsafeMemoryResume`. Re-entering retained RAM could repeat a mutation made
  before the previous failure, even with no checkpoint. Memory-tier placement checks before
  Restore, allocation tracking, or fencing; the controller repeats the check. The refusal writes
  no ERROR, END, or RESUME. Completed turns still permit compute restoration without Run.
- A checked memory-tier Resume reports a journal head that moved after initial cursor admission
  as `ABORTED` / `STALE_CURSOR` before classifying the newly read execution, without fencing or
  restoring compute. Tool-dedup retry advice now explicitly applies to stateless re-drive;
  durable tool dedup does not permit ordinary interrupted memory-tier recovery.
- Owned, decided, unreceipted approval gates retain APR-16 continuation. A receipted gate without
  END, including after `CloseApproval`, now refuses instead of attempting prefix recovery. This
  also applies to input-less Exec routed to approval recovery. A new Exec remains available but
  does not undo earlier RAM mutations or effects. Stateless recorded-effect replay after admission
  is unchanged.
- Recovery of an unfinished invocation with no recorded harness identity now requires successful
  `Describe` to determine resumability, including identity-less legacy journals and direct Go callers
  with an empty harness identity, even for stateless harnesses. Empty/completed recovery retains
  its no-op behavior. No journal migration or wire field is added. Drain recovery traffic and
  upgrade all hosts driving shared sessions to enforce this rule; older hosts, including after
  rollback, can still re-enter these turns.

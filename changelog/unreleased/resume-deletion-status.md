---
category: Fixed
---

- `Resume`, `Exec` and `Suspend` report a session that another host deletes during the call as
  `FAILED_PRECONDITION` (`SESSION_DELETED`). Such a deletion also moves the journal head, so it
  could be reported as `ABORTED` (`STALE_CURSOR`), which clients retry. For a `Resume` with
  `expected_last_seq` that included any deletion while the harness was being dialed.

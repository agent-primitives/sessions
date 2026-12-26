---
category: Compatibility
---

- `integrations/claudecode` declares harness version `3`, since it now reads an `mcp` member of
  `Start.Config`. Across an upgrade or rollback of the harness node, a `Controller.Resume` of an
  unfinished execution whose inputs all committed and a `Controller.Replay` of a finished one fail
  with `ErrHarnessVersionMismatch`. `Sessions.Resume` is unchanged: it refuses that unfinished
  Claude Code execution with `MEMORY_RESUME_UNSAFE` on any version. Resuming an execution whose
  inputs did not all commit still fails with `ErrIncompleteInvocation` on any version
  (`FAILED_PRECONDITION` from `Sessions.Resume`), and the fix is to call `Exec` again with all
  inputs. `Sessions.Replay` still streams the records, and new turns are unaffected. A node without
  `HARNESS_CLAUDE_ALLOW_TURN_MCP` now refuses a turn whose `Start.Config` has an `mcp` member, which
  earlier releases ignored. A `Start.Config` with no `mcp` member, one that is not a JSON object
  included, runs as before with the setting on or off. An older node ignores `mcp` and runs the turn
  with no MCP servers and no error; it does not report `turn_mcp`. A session restored from a memory
  snapshot taken before the upgrade runs that older release, and `GetHarness` with `observe` does
  not show it, so send `mcp` only when every instance serving the harness, restored ones included,
  applies it (spec §18).

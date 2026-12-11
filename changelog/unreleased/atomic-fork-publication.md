---
category: Compatibility
---

- `ListSessions` and `GetSession` no longer expose partially forked children. The whole batch
  appears after every child is ready. Failed or interrupted forks keep their children hidden;
  the daemon records deletion intent for unfinished children, without promising resource cleanup.
  Journal schema v12 requires stopping older writers before upgrading.

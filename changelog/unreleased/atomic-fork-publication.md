---
category: Compatibility
---

- Fork publishes all children together after every child is ready. Unpublished children are
  omitted from `ListSessions`; `Replay` returns no records, and `GetSession`, `Exec`, `Resume`,
  `Fork`, and `DeleteSession` treat their UIDs as unknown. Failed or interrupted forks stay hidden;
  the daemon records deletion intent for abandoned children without promising resource cleanup.
  Journal schema v12 requires stopping older writers before upgrading.

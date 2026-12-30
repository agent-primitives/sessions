---
category: Fixed
---

- `eventlog.NewFrom` continues from the highest fence in the records it is given. It restarted at 0,
  so a new writer could be handed a fence that a record already carries. `Append` to a seeded log
  now refuses a lower fence.

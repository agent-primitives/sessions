---
category: Changed
---

- `integrations/claudecode`: a turn that ends on an error result now records Claude Code's error
  text as `OUTPUT` before it fails, so the journal shows why the turn failed, such as
  `API Error: Request rejected (429) · rate limit exceeded` or a gateway's reason for refusing a
  model call. The turn still ends with the same `ERROR`. An error result without text records no
  `OUTPUT`.

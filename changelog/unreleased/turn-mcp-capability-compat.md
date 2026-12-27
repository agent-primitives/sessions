---
category: Compatibility
---

- `HarnessSpec.capabilities` accepts `turn_mcp`, as every `Capabilities` field. It declares
  nothing in a registration: placement and the turn read what the harness reports through
  `Describe`. Setting it changes the registration's `spec_digest`, and a host from an earlier
  release that shares the journal cannot decode that stored spec, so it fails closed on that
  registration; leave `turn_mcp` unset in a `HarnessSpec` until every host is upgraded.

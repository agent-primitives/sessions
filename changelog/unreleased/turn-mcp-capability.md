---
category: Added
---

- `Capabilities.turn_mcp` (`api.Capabilities.TurnMCP`): a harness that reports it applies a
  `Start.config` `mcp` member, remote MCP servers for one turn, or fails the `Start`
  ([spec §12.5](../../spec.md#125-per-turn-mcp-servers-in-startconfig), `WIRE-16`, `WIRE-17`). A
  harness that does not report it may ignore the member, so a producer sends `mcp` only to one
  that reports it. The host does not read `config`.

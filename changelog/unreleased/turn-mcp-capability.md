---
category: Added
---

- `Capabilities.turn_mcp` (`api.Capabilities.TurnMCP`): a harness that reports it applies a
  `Start.config` `mcp` member, remote MCP servers for one turn, or fails the `Start`
  ([spec §12.5](../../spec.md#125-per-turn-mcp-servers-in-startconfig), `WIRE-16`, `WIRE-17`).
  Applying it writes each server into the turn agent's configuration; a server the agent does not
  connect to, one a managed MCP policy on the node filters out included, is logged and does not
  fail the `Start`. A harness that does not report it may ignore the member, so a producer sends
  `mcp` only to one that reports it. The host does not read `config`.

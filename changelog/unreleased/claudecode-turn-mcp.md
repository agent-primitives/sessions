---
category: Added
---

- `integrations/claudecode`: a session can give one turn remote MCP servers through an `mcp` member
  of `Start.Config`, when the operator sets `Config.AllowTurnMCP` with a placeholder
  `Config.MCPAuthToken` (`HARNESS_CLAUDE_ALLOW_TURN_MCP`, `HARNESS_CLAUDE_MCP_AUTH_TOKEN`); the
  harness then reports `turn_mcp`. Off by default. Each turn's servers go to a 0600 file in
  `TMPDIR`, outside the work dir, passed as `--mcp-config` with `--allowedTools mcp__<id>` for each
  server and removed when the turn ends. Each server gets `Authorization: Bearer <placeholder>` for
  the runtime's egress to replace, so no credential needs to be in `Start.Config`, which is
  journaled. The harness refuses userinfo and a query in a `url` but cannot spot a token in the
  path, so keep credentials out of the whole `url`. An `id` Claude Code reserves as a server name,
  a `url` with a `$` and a `url` whose host has a percent-encoded octet are refused. A server Claude
  Code does not report as connected is logged.
  See the [harness README](../../integrations/claudecode/README.md#per-turn-mcp-servers).

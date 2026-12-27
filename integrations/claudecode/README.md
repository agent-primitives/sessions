# integrations/claudecode

An [unmediated](../../docs/harness-authoring.md#unmediated-harnesses) harness that runs Claude Code,
and the `harnessnode` that serves it over harnesswire. It is a separate Go module so the root module
names no model provider.

## Image

Releases after v0.4.0 publish the harness node as an image:

```
ghcr.io/agent-primitives/sessions/claudecode-harnessnode:<tag>
```

- It holds only the statically linked Go binary, at `/ko-app/harnessnode` (the entrypoint), on
  `gcr.io/distroless/static-debian13`, for linux/amd64 and linux/arm64. It runs as root, like the
  `harnessnode` image, because the default `HARNESS_ADDR` is port 80.
- **It does not include the `claude` CLI.** Install the CLI in your own image and copy the binary
  into it:

  ```dockerfile
  FROM ghcr.io/agent-primitives/sessions/claudecode-harnessnode:<tag> AS harnessnode

  FROM <a base image with the claude CLI on PATH>
  COPY --from=harnessnode /ko-app/harnessnode /usr/local/bin/harnessnode
  ENTRYPOINT ["/usr/local/bin/harnessnode"]
  ```

  Run on its own, the image exits with status 1 and
  `configure harness: claudecode: find claude binary`.
- `<tag>` is the root release tag (`vX.Y.Z`), the same as the other images. The root release builds
  this module from the tagged commit, and the module's
  `replace github.com/agent-primitives/sessions => ../..` builds it against the root module of that
  same commit. A release pull request sets the version this module's `go.mod` requires to the
  release tag, so the image SBOM, which names the required version rather than the replacement,
  describes the root module at `<tag>`. An `integrations/claudecode/vX.Y.Z` module tag publishes no
  image.

`go install github.com/agent-primitives/sessions/integrations/claudecode/cmd/harnessnode@<version>`
does not work: `go install` refuses a module whose `go.mod` has a `replace` directive. To build
from source, run `go build ./cmd/harnessnode` in this directory of a checkout.

## Configuration

The harness node reads only its environment, and refuses to start on a configuration error. The
package documentation of [`cmd/harnessnode`](cmd/harnessnode/main.go) is the reference.

Server:

- `HARNESS_KIND`: unset or `claudecode`; any other value is refused.
- `HARNESS_ADDR`: the harnesswire gRPC address, default `:80`; `unix:///path` serves on a unix
  socket.
- `HARNESS_READYZ`: the HTTP readiness address, default `:8081`.
- `HARNESS_MAX_RECV_MSG_SIZE`: the largest harnesswire message in bytes, default gRPC's 4 MiB. It
  also sizes the harness's tool receipts against History.
- `OTEL_EXPORTER_OTLP_ENDPOINT` and the other `OTEL_*` variables: tracing, off when unset.

Harness:

- `HARNESS_CLAUDE_BIN`: the `claude` executable, default `claude` looked up in `PATH`. A relative
  path is resolved against the working directory.
- `HARNESS_CLAUDE_WORKDIR`: the directory Claude Code runs in. Required.
- `HARNESS_CLAUDE_PERMISSION_MODE`: passed as `--permission-mode`. Required.
- `HARNESS_CLAUDE_ALLOW_BYPASS_PERMISSIONS`: a boolean, default false. It must be true when the
  permission mode is `bypassPermissions`, and must not be otherwise.
- `HARNESS_CLAUDE_ENV_ALLOWLIST`: optional comma-separated names of further variables `claude`
  receives from this process's environment. By default it gets only `PATH`, `HOME`, `USER`,
  `SHELL`, `TMPDIR`, `LANG`, `LC_ALL`, `LC_CTYPE`, `ANTHROPIC_API_KEY`, `ANTHROPIC_AUTH_TOKEN`,
  `ANTHROPIC_BASE_URL` and `CLAUDE_CONFIG_DIR`.
- `HARNESS_CLAUDE_TURN_ENV_ALLOWLIST`: optional comma-separated names, or name prefixes ending in
  `*`, that a session may set for one turn through `Start.Config`; see
  [per-turn environment](#per-turn-environment). Empty by default, which turns the feature off.
- `HARNESS_CLAUDE_ALLOW_TURN_MCP`: a boolean, default false. When true, a session can give one
  turn remote MCP servers through `Start.Config`, and the harness reports the `turn_mcp`
  capability; see [per-turn MCP servers](#per-turn-mcp-servers).
- `HARNESS_CLAUDE_MCP_AUTH_TOKEN`: the placeholder sent to every per-turn MCP server as
  `Authorization: Bearer <value>`, for the runtime's egress to replace. Required when
  `HARNESS_CLAUDE_ALLOW_TURN_MCP` is true and refused otherwise. Printable ASCII with no space and
  no `$`, at most 4096 bytes.
- `HARNESS_MODEL`: optional; pins `--model` and the harness's declared model.
- `HARNESS_CLAUDE_MAX_TURNS`, `HARNESS_CLAUDE_MAX_BUDGET_USD`: optional per-turn limits.

No model credential is configured here. `claude` reads `ANTHROPIC_API_KEY` or
`ANTHROPIC_AUTH_TOKEN` from the environment, which must hold only a placeholder that the runtime's
egress replaces; see [security](../../docs/security.md#provider-credentials-and-harness-classes).

## Per-turn environment

When `HARNESS_CLAUDE_TURN_ENV_ALLOWLIST` is set, a session can set variables for one turn by
sending a JSON object with an `env` member of string values as `Start.Config`:

```json
{"env": {"GIT_CONFIG_COUNT": "1", "GIT_CONFIG_KEY_0": "user.name", "GIT_CONFIG_VALUE_0": "bot"}}
```

- Each name must match the allowlist. The entries are added to the turn's `claude` process
  environment, replacing a variable of the same name, and the next turn starts again from the
  harness's base environment. Other members of `Start.Config` are ignored, except `mcp`
  ([per-turn MCP servers](#per-turn-mcp-servers)).
- The node refuses the turn, without starting `claude`, if `Start.Config` is not a JSON object,
  `env` is not valid UTF-8 (an escaped unpaired surrogate such as `\ud800` included) or not an
  object of strings (a `null` value included), a name is invalid, reserved or not allowlisted, a
  value holds NUL, or `env` has more than 256 variables, a name longer than 256 bytes, or more
  than 64 KiB of names and values. An error from a check on one name or its value (an invalid,
  reserved or not allowlisted name, a `null` value, NUL in a value) names the variable, except a
  name longer than 256 bytes. An error while reading `Start.Config` or `env` (a number, boolean,
  array or object value included) or for the 256-variable or 64 KiB limit names none. No error
  holds a value. The harness does not log `env` values; if `claude` exits before it starts a
  session, its first stderr line is logged, as for any turn.
- With a duplicate name in `env`, the last value is used, but a duplicate whose earlier value is a
  number, boolean, array or object refuses the turn even when a later one is a string.
- Reserved names cannot be allowlisted or set: `PATH`, `HOME`, `USER`, `SHELL`, `TMPDIR`, `LANG`,
  `LC_ALL`, `LC_CTYPE`, `ANTHROPIC_API_KEY`, `ANTHROPIC_AUTH_TOKEN`, `CLAUDE_CONFIG_DIR`,
  `NODE_OPTIONS`, `BASH_ENV`, `ENV`, `PS4`, `PROMPT_COMMAND`, `ZDOTDIR` and any name starting with
  `LD_`, `DYLD_`, `BASH_FUNC_` or `CLAUDE_CODE_OAUTH_` (Claude Code's OAuth token, refresh token and
  token file descriptor). An allowlist prefix that covers one of them, such as `ANTHROPIC_*` or
  `CLAUDE_CODE_*`, is refused at startup, so allowlist Claude Code settings by exact name. The
  reserved list covers the credentials known when this was written; checking that an exact name
  is not a credential is the operator's responsibility.
- Do not put credentials in `env`: `Start.Config` is durable journal content that `Replay` returns.
- Allowlist only what the sessions you serve may control. `GIT_CONFIG_*` lets a session set any
  git option, including ones that run commands (`core.sshCommand`, `core.fsmonitor`), and
  `ANTHROPIC_BASE_URL` changes where prompts are sent. Send `GIT_CONFIG_COUNT` in the same `env`
  as the `GIT_CONFIG_KEY_n` and `GIT_CONFIG_VALUE_n` entries it counts.
- A node without the allowlist, or a release before this one, ignores `env` and runs the turn with
  its own environment.

## Per-turn MCP servers

When `HARNESS_CLAUDE_ALLOW_TURN_MCP` is true, the harness reports the `turn_mcp` capability and a
session can give one turn remote MCP servers in an `mcp` member of `Start.Config`
([spec §12.5](../../spec.md#125-per-turn-mcp-servers-in-startconfig)):

```json
{"mcp": {"servers": [{"id": "github", "url": "https://gateway.example/mcp/github"}]}}
```

- `servers` holds 1 to 32 entries, each with exactly `id` and `url`, and no name is repeated in an
  entry or in `mcp`. `id` is a DNS-1123 label (lowercase letters, digits and `-`) of at most 32
  bytes, unique in the list. It becomes the Claude Code server name, so the server's tools show as
  `mcp__<id>__<tool>`. `url` starts with `https://`, is on port 443, is at most 1024 bytes, and has
  no userinfo, query or fragment. Servers are remote streamable HTTP; an entry names no command and
  no headers.
- The node refuses the turn, without starting `claude`, for an `mcp` member of any other shape. It
  also refuses an `id` that Claude Code reserves as a server name, such as `webagent` or
  `workspace`, since Claude Code would start without that server, a `url` with a `$`, since Claude
  Code expands `${NAME}` in it from its own environment, and a `url` whose host has a
  percent-encoded octet (`https://%65xample.com`). Claude Code decodes the host, and some escapes,
  such as `%25`, `%2F` and `%FF`, give it an invalid URL; the node refuses every escape in a host,
  one rule rather than a list of those that decode to a valid host. The list of reserved names is
  Claude Code 2.1.306's, including those it reserves only when it runs hosted and those it matches
  ignoring case and punctuation (`claude-pages`, `claude-docs`). The error names no id, URL or
  token. Without `HARNESS_CLAUDE_ALLOW_TURN_MCP`, a turn with an `mcp` member is refused. A
  `Start.Config` with no `mcp` member, one that is not a JSON object included, runs the turn as
  before with the setting on or off.
- For each such turn the harness writes the servers to a new file in `TMPDIR`, mode 0600, and passes
  it as `--mcp-config`, with `--allowedTools mcp__<id>` for each server, since `acceptEdits` denies
  every MCP call without it. `--strict-mcp-config` stays, so the work dir adds no server. The file
  is removed when the turn ends, a failed or cancelled turn included. `TMPDIR` must be a directory
  outside `HARNESS_CLAUDE_WORKDIR` that the node can read as well as write and search, since it
  opens the directory at startup and refuses to start if it cannot. The node also refuses to start
  when `TMPDIR` or a directory above it is the work dir, however either is spelled (a symlink,
  another case, a bind mount of the work dir itself). It cannot tell when `TMPDIR` is a separate
  mount of a directory inside the work dir, so do not set it to one. The node resolves the symlinks
  in `TMPDIR` once, at startup, and writes every file to the directory it checked, so retargeting a
  symlink later does not move them. It keeps that directory open and creates and removes each file
  through it, so a file is removed even when the directory was renamed while the turn ran. `claude`
  reads the file by its path, so once `TMPDIR` no longer names that directory (renamed with another
  put in its place, or removed), the node refuses every turn with an `mcp` member, before `claude`
  starts and with the error for a file it cannot write, until the directory is put back or the node
  restarts. Before each file it also checks again, as at startup, that the directory is outside the
  work dir, and refuses those turns the same way once it is not: the directory, or one above it,
  moved into the work dir with a symlink left at its path. A directory replaced or moved after that
  check, while `claude` starts, is not caught; the file is still removed. It resolves the symlinks
  in `HARNESS_CLAUDE_WORKDIR` the same way and runs each turn with an `mcp` member in the directory
  it checked, so retargeting a symlink on the way to the work dir does not move those turns; that
  takes a restart. Once that directory is replaced or removed (renamed, a symlink put in its place),
  the node refuses every turn with an `mcp` member, before `claude` starts, until the directory is
  put back or the node restarts. A turn with no `mcp` member runs as before, in
  `HARNESS_CLAUDE_WORKDIR` as given, so it follows a retargeted symlink. A file a crashed node
  leaves behind is not cleaned up later.
- Each server gets `Authorization: Bearer <HARNESS_CLAUDE_MCP_AUTH_TOKEN>`, as `claude` gets
  `ANTHROPIC_AUTH_TOKEN`: it must be a placeholder the runtime's egress replaces with the session's
  credential, since a tool in the turn can read the file. With the header set, Claude Code does no
  OAuth discovery. `Start.Config` is journaled, so keep credentials out of it, the whole `url`
  included: the node refuses userinfo, a query and a fragment, but cannot tell a token in the path
  (`https://gateway.example/mcp/<token>`) from any other path.
- The harness logs a warning for each server that Claude Code's `system/init` does not report as
  `connected`, with the status it gives (`failed`, `pending`) or `not_reported`. Claude Code gives
  no reason, and the turn goes on without that server's tools. `not_reported` can mean a later
  Claude Code reserves the name. A managed MCP policy on the node (`allowedMcpServers`,
  `deniedMcpServers`) can also drop a requested server, which the harness logs as `not_reported`.
- The harness does not set `ENABLE_TOOL_SEARCH`, so Claude Code's default applies. To change it,
  add the variable to `HARNESS_CLAUDE_ENV_ALLOWLIST`.
- Each later turn resumes the same Claude Code session (`--resume`), so the model can go on using
  what an earlier turn showed it of a server's tools. Treat an `id` as a stable tool contract within
  a session: keep the tool names and input schemas behind a reused `id` compatible with earlier
  turns, and use a new `id` when a schema changes. In one report with Claude Code 2.1.345, a turn
  reused an `id` after the server renamed a tool's required argument: Claude Code fetched the new
  tool list, but the model was still given the earlier schema, so its call failed. A new `id`
  avoided it. The harness does not check how a producer reuses an `id`.
- A release before this one, or a node without `HARNESS_CLAUDE_ALLOW_TURN_MCP`, does not report
  `turn_mcp`. A release before this one ignores `mcp` and runs the turn with no MCP servers, so a
  producer sends `mcp` only to a harness that reports `turn_mcp`. The harness is memory-tier, so a
  session restored from a memory snapshot taken before an upgrade runs the release the snapshot
  captured, and Sessions cannot tell a producer which release that is
  ([spec §18](../../spec.md#18-versioning-and-compatibility)). Send `mcp` only when the operator
  guarantees that every instance serving the harness, restored ones included, applies it.

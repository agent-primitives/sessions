package main

import (
	"os"
	"reflect"
	"strconv"
	"strings"
	"testing"

	"github.com/agent-primitives/sessions/api"
	"github.com/agent-primitives/sessions/internal/harnessnode"
)

func TestNewHarness(t *testing.T) {
	exe, err := os.Executable()
	if err != nil {
		t.Fatal(err)
	}
	valid := map[string]string{
		"HARNESS_CLAUDE_BIN":             exe,
		"HARNESS_CLAUDE_WORKDIR":         t.TempDir(),
		"HARNESS_CLAUDE_PERMISSION_MODE": "dontAsk",
		"HARNESS_MODEL":                  "test-model",
		"HARNESS_CLAUDE_MAX_TURNS":       "8",
		"HARNESS_CLAUDE_MAX_BUDGET_USD":  "2.5",
	}
	for _, tt := range []struct {
		name     string
		set      map[string]string
		settings harnessnode.Settings
		want     string // error substring; empty for a valid configuration
	}{
		{name: "valid"},
		{name: "optional values unset", set: map[string]string{"HARNESS_MODEL": "", "HARNESS_CLAUDE_MAX_TURNS": "", "HARNESS_CLAUDE_MAX_BUDGET_USD": ""}},
		{name: "receive limit", settings: harnessnode.Settings{MaxRecvMsgSize: 16 << 20}},
		{name: "missing binary", set: map[string]string{"HARNESS_CLAUDE_BIN": "claudecode-test-no-such-binary"}, want: "find claude binary"},
		{name: "missing workdir", set: map[string]string{"HARNESS_CLAUDE_WORKDIR": ""}, want: "WorkDir is required"},
		{name: "missing permission mode", set: map[string]string{"HARNESS_CLAUDE_PERMISSION_MODE": ""}, want: "PermissionMode is required"},
		{name: "max turns not a number", set: map[string]string{"HARNESS_CLAUDE_MAX_TURNS": "many"}, want: "HARNESS_CLAUDE_MAX_TURNS"},
		{name: "negative max turns", set: map[string]string{"HARNESS_CLAUDE_MAX_TURNS": "-1"}, want: "HARNESS_CLAUDE_MAX_TURNS"},
		{name: "budget not a number", set: map[string]string{"HARNESS_CLAUDE_MAX_BUDGET_USD": "lots"}, want: "HARNESS_CLAUDE_MAX_BUDGET_USD"},
		{name: "negative budget", set: map[string]string{"HARNESS_CLAUDE_MAX_BUDGET_USD": "-1"}, want: "HARNESS_CLAUDE_MAX_BUDGET_USD"},
		{name: "NaN budget", set: map[string]string{"HARNESS_CLAUDE_MAX_BUDGET_USD": "NaN"}, want: "HARNESS_CLAUDE_MAX_BUDGET_USD"},
		{name: "infinite budget", set: map[string]string{"HARNESS_CLAUDE_MAX_BUDGET_USD": "Inf"}, want: "HARNESS_CLAUDE_MAX_BUDGET_USD"},
		{name: "bypass with both opt-ins", set: map[string]string{"HARNESS_CLAUDE_PERMISSION_MODE": "bypassPermissions", "HARNESS_CLAUDE_ALLOW_BYPASS_PERMISSIONS": "true"}},
		{name: "bypass opt-in false", set: map[string]string{"HARNESS_CLAUDE_ALLOW_BYPASS_PERMISSIONS": "false"}},
		{name: "bypass mode alone", set: map[string]string{"HARNESS_CLAUDE_PERMISSION_MODE": "bypassPermissions"}, want: "requires AllowBypassPermissions"},
		{name: "bypass mode with opt-in false", set: map[string]string{"HARNESS_CLAUDE_PERMISSION_MODE": "bypassPermissions", "HARNESS_CLAUDE_ALLOW_BYPASS_PERMISSIONS": "0"}, want: "requires AllowBypassPermissions"},
		{name: "bypass opt-in alone", set: map[string]string{"HARNESS_CLAUDE_ALLOW_BYPASS_PERMISSIONS": "true"}, want: "AllowBypassPermissions is set"},
		{name: "bypass opt-in not a boolean", set: map[string]string{"HARNESS_CLAUDE_ALLOW_BYPASS_PERMISSIONS": "yes"}, want: "HARNESS_CLAUDE_ALLOW_BYPASS_PERMISSIONS"},
		{name: "env allowlist", set: map[string]string{"HARNESS_CLAUDE_ENV_ALLOWLIST": " HTTPS_PROXY, NO_PROXY ,,"}},
		{name: "env allowlist invalid name", set: map[string]string{"HARNESS_CLAUDE_ENV_ALLOWLIST": "HTTPS_PROXY,A=B"}, want: "invalid EnvAllowlist name"},
		{name: "turn env allowlist", set: map[string]string{"HARNESS_CLAUDE_TURN_ENV_ALLOWLIST": " ANTHROPIC_BASE_URL, GIT_CONFIG_* ,,"}},
		{name: "turn env allowlist reserved", set: map[string]string{"HARNESS_CLAUDE_TURN_ENV_ALLOWLIST": "GIT_CONFIG_*,PATH"}, want: `TurnEnvAllowlist entry "PATH" is a reserved variable`},
		{name: "turn env allowlist covers reserved", set: map[string]string{"HARNESS_CLAUDE_TURN_ENV_ALLOWLIST": "ANTHROPIC_*"}, want: "covers a reserved variable"},
		{name: "turn env allowlist covers OAuth credential", set: map[string]string{"HARNESS_CLAUDE_TURN_ENV_ALLOWLIST": "CLAUDE_CODE_*"}, want: `"CLAUDE_CODE_*" covers a reserved variable`},
		{name: "turn env allowlist OAuth token", set: map[string]string{"HARNESS_CLAUDE_TURN_ENV_ALLOWLIST": "CLAUDE_CODE_OAUTH_TOKEN"}, want: `"CLAUDE_CODE_OAUTH_TOKEN" is a reserved variable`},
		{name: "turn MCP", set: map[string]string{"HARNESS_CLAUDE_ALLOW_TURN_MCP": "true", "HARNESS_CLAUDE_MCP_AUTH_TOKEN": "placeholder"}},
		{name: "turn MCP off", set: map[string]string{"HARNESS_CLAUDE_ALLOW_TURN_MCP": "false"}},
		{name: "turn MCP without token", set: map[string]string{"HARNESS_CLAUDE_ALLOW_TURN_MCP": "1"}, want: "AllowTurnMCP also requires MCPAuthToken"},
		{name: "turn MCP token alone", set: map[string]string{"HARNESS_CLAUDE_MCP_AUTH_TOKEN": "placeholder"}, want: "MCPAuthToken is set but AllowTurnMCP is not"},
		{name: "turn MCP not a boolean", set: map[string]string{"HARNESS_CLAUDE_ALLOW_TURN_MCP": "yes"}, want: "HARNESS_CLAUDE_ALLOW_TURN_MCP"},
		{name: "turn MCP token with space", set: map[string]string{"HARNESS_CLAUDE_ALLOW_TURN_MCP": "true", "HARNESS_CLAUDE_MCP_AUTH_TOKEN": "a b"}, want: "invalid MCPAuthToken"},
		{name: "turn env allowlist invalid entry", set: map[string]string{"HARNESS_CLAUDE_TURN_ENV_ALLOWLIST": "*"}, want: "invalid TurnEnvAllowlist entry"},
	} {
		t.Run(tt.name, func(t *testing.T) {
			for k, v := range valid {
				t.Setenv(k, v)
			}
			for k, v := range tt.set {
				t.Setenv(k, v)
			}
			harness, err := newHarness(tt.settings)
			if tt.want != "" {
				if err == nil || !strings.Contains(err.Error(), tt.want) {
					t.Fatalf("error = %v, want one containing %q", err, tt.want)
				}
				if harness != nil {
					t.Fatalf("invalid configuration returned harness %T", harness)
				}
				return
			}
			if err != nil {
				t.Fatal(err)
			}
			desc, err := harness.Describe(t.Context())
			if err != nil {
				t.Fatal(err)
			}
			var models []string
			if m := os.Getenv("HARNESS_MODEL"); m != "" {
				models = []string{m}
			}
			turnMCP, _ := strconv.ParseBool(os.Getenv("HARNESS_CLAUDE_ALLOW_TURN_MCP"))
			if desc.ID != "claudecode" || desc.Capabilities.Resumability != api.ResumabilityRequiresMemorySnapshot ||
				desc.Capabilities.ForkSafe || desc.Capabilities.TurnMCP != turnMCP || !reflect.DeepEqual(desc.Models, models) {
				t.Fatalf("descriptor = %+v", desc)
			}
		})
	}
}

package claudecode

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io/fs"
	"log/slog"
	"math/rand/v2"
	"os"
	"path/filepath"
	"reflect"
	"runtime"
	"slices"
	"strings"
	"testing"
	"time"
)

// mcpToken is the placeholder the MCP tests configure; no error or log may carry it.
const mcpToken = "mcp-placeholder-token"

// newMCPHarness returns a test harness with AllowTurnMCP and a private directory for MCP config
// files, so a test can check that it is left empty.
func newMCPHarness(t *testing.T, cfg Config) *Harness {
	t.Helper()
	cfg.AllowTurnMCP, cfg.MCPAuthToken = true, mcpToken
	h := newTestHarness(t, cfg)
	setMCPDir(t, h, t.TempDir())
	return h
}

// setMCPDir points h's MCP config files at dir, as New would have had TMPDIR been dir.
func setMCPDir(t *testing.T, h *Harness, dir string) {
	t.Helper()
	fi, err := os.Stat(dir)
	if err != nil {
		t.Fatal(err)
	}
	root, err := openMCPDir(dir, fi)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { root.Close() })
	h.mcpRoot.Close()
	h.mcpDir, h.mcpRoot, h.mcpDirInfo = dir, root, fi
}

// mcpConfigJSON builds a Start.Config whose "mcp" member lists servers as id, url pairs.
func mcpConfigJSON(t *testing.T, pairs ...string) []byte {
	t.Helper()
	servers := make([]map[string]string, 0, len(pairs)/2)
	for i := 0; i+1 < len(pairs); i += 2 {
		servers = append(servers, map[string]string{"id": pairs[i], "url": pairs[i+1]})
	}
	b, err := json.Marshal(map[string]any{"mcp": map[string]any{"servers": servers}})
	if err != nil {
		t.Fatal(err)
	}
	return b
}

// dirEntries lists dir, failing the test on error.
func dirEntries(t *testing.T, dir string) []string {
	t.Helper()
	entries, err := os.ReadDir(dir)
	if err != nil {
		t.Fatal(err)
	}
	var names []string
	for _, e := range entries {
		names = append(names, e.Name())
	}
	return names
}

// mcpFlag returns the path after --mcp-config in args, or "".
func mcpFlag(args []string) string {
	if i := slices.Index(args, "--mcp-config"); i >= 0 && i+1 < len(args) {
		return args[i+1]
	}
	return ""
}

func TestTurnMCPNewValidation(t *testing.T) {
	t.Parallel()
	exe, err := os.Executable()
	if err != nil {
		t.Fatal(err)
	}
	valid := Config{Binary: exe, WorkDir: t.TempDir(), PermissionMode: "dontAsk"}
	for _, test := range []struct {
		name  string
		allow bool
		token string
		want  string // error substring; empty when New must accept the config
	}{
		{name: "off"},
		{name: "on", allow: true, token: mcpToken},
		{name: "longest token", allow: true, token: strings.Repeat("t", maxMCPAuthToken)},
		{name: "on without token", allow: true, want: "AllowTurnMCP also requires MCPAuthToken"},
		{name: "token without opt-in", token: mcpToken, want: "MCPAuthToken is set but AllowTurnMCP is not"},
		{name: "token with space", allow: true, token: mcpToken + " x", want: "invalid MCPAuthToken"},
		{name: "token with newline", allow: true, token: mcpToken + "\r\nX-Other: 1", want: "invalid MCPAuthToken"},
		{name: "token with NUL", allow: true, token: mcpToken + "\x00", want: "invalid MCPAuthToken"},
		{name: "token not ASCII", allow: true, token: mcpToken + "é", want: "invalid MCPAuthToken"},
		{name: "token too long", allow: true, token: mcpToken + strings.Repeat("t", maxMCPAuthToken), want: "invalid MCPAuthToken"},
		// Claude Code would expand ${HOME} in the header value from its own environment.
		{name: "token with variable", allow: true, token: mcpToken + "${HOME}", want: "invalid MCPAuthToken"},
		{name: "token with dollar", allow: true, token: mcpToken + "$", want: "invalid MCPAuthToken"},
	} {
		t.Run(test.name, func(t *testing.T) {
			t.Parallel()
			cfg := valid
			cfg.AllowTurnMCP, cfg.MCPAuthToken = test.allow, test.token
			h, err := New(cfg)
			if test.want == "" {
				if err != nil {
					t.Fatal(err)
				}
				if (h.mcpDir != "") != test.allow {
					t.Fatalf("mcpDir = %q with AllowTurnMCP %v", h.mcpDir, test.allow)
				}
				return
			}
			if err == nil || !strings.Contains(err.Error(), test.want) || h != nil {
				t.Fatalf("New = %v, %v; want an error containing %q", h, err, test.want)
			}
			if strings.Contains(err.Error(), mcpToken) {
				t.Fatal("error carries the token")
			}
		})
	}
}

// TestTurnMCPConfigDir: config files go to the temp directory with its symlinks resolved, which
// New refuses when it or a directory above it is WorkDir, however spelled, or when it is not a
// directory. Not parallel: it sets TMPDIR.
func TestTurnMCPConfigDir(t *testing.T) {
	exe, err := os.Executable()
	if err != nil {
		t.Fatal(err)
	}
	work, outside := t.TempDir(), t.TempDir()
	inside := filepath.Join(work, "tmp")
	link := filepath.Join(outside, "link")
	workLink := filepath.Join(work, "out") // in the work dir, so a turn can retarget it
	if err := os.Mkdir(inside, 0o700); err != nil {
		t.Fatal(err)
	}
	if err := os.Symlink(inside, link); err != nil {
		t.Fatal(err)
	}
	if err := os.Symlink(outside, workLink); err != nil {
		t.Fatal(err)
	}
	realOutside, err := filepath.EvalSymlinks(outside)
	if err != nil {
		t.Fatal(err)
	}
	file := filepath.Join(outside, "file")
	if err := os.WriteFile(file, nil, 0o600); err != nil {
		t.Fatal(err)
	}
	cfg := Config{Binary: exe, WorkDir: work, PermissionMode: "dontAsk", AllowTurnMCP: true, MCPAuthToken: mcpToken}
	for _, test := range []struct {
		name, tmpdir, want string
	}{
		{name: "outside", tmpdir: outside},
		{name: "symlink in work dir to outside", tmpdir: workLink},
		{name: "work dir", tmpdir: work, want: "is inside WorkDir"},
		{name: "inside", tmpdir: inside, want: "is inside WorkDir"},
		{name: "symlink to inside", tmpdir: link, want: "is inside WorkDir"},
		{name: "missing", tmpdir: filepath.Join(outside, "missing"), want: "temp directory"},
		{name: "not a directory", tmpdir: file, want: "is not a directory"},
	} {
		t.Run(test.name, func(t *testing.T) {
			t.Setenv("TMPDIR", test.tmpdir)
			h, err := New(cfg)
			if test.want != "" {
				if err == nil || !strings.Contains(err.Error(), test.want) {
					t.Fatalf("New = %v, want an error containing %q", err, test.want)
				}
				return
			}
			if err != nil {
				t.Fatal(err)
			}
			if h.mcpDir != realOutside {
				t.Fatalf("mcpDir = %q, want %q", h.mcpDir, realOutside)
			}
		})
	}

	// Retargeting the work dir's symlink after New does not move the files: they go to the
	// directory New checked.
	t.Setenv("TMPDIR", workLink)
	h, err := New(cfg)
	if err != nil {
		t.Fatal(err)
	}
	if err := os.Remove(workLink); err != nil {
		t.Fatal(err)
	}
	if err := os.Symlink(inside, workLink); err != nil {
		t.Fatal(err)
	}
	path, err := h.writeMCPConfig([]mcpServer{{id: "github", url: "https://gw.example/github"}})
	if err != nil {
		t.Fatal(err)
	}
	defer h.removeMCPConfig(path)
	if filepath.Dir(path) != realOutside {
		t.Fatalf("config file %q is not in %q", path, realOutside)
	}
	if left := dirEntries(t, inside); len(left) != 0 {
		t.Fatalf("config files in the work dir: %q", left)
	}

	// On a case-insensitive file system, another case of the work dir names the work dir.
	t.Run("work dir in another case", func(t *testing.T) {
		parent := t.TempDir()
		work := filepath.Join(parent, "work")
		if err := os.MkdirAll(filepath.Join(work, "tmp"), 0o700); err != nil {
			t.Fatal(err)
		}
		if _, err := os.Stat(filepath.Join(parent, "WORK")); err != nil {
			t.Skip("the file system is case-sensitive")
		}
		t.Setenv("TMPDIR", filepath.Join(parent, "WORK", "tmp"))
		cfg := cfg
		cfg.WorkDir = work
		if _, err := New(cfg); err == nil || !strings.Contains(err.Error(), "is inside WorkDir") {
			t.Fatalf("New = %v, want an error containing %q", err, "is inside WorkDir")
		}
	})
}

// TestTurnMCPWorkDirSymlink: with AllowTurnMCP, New resolves WorkDir's symlinks, so a turn that
// retargets a symlink WorkDir names, even one inside the work dir, cannot move the next turn with
// MCP servers into the temp directory New checked: that turn runs in the work dir and its config
// file stays outside it. Not parallel: it sets TMPDIR.
func TestTurnMCPWorkDirSymlink(t *testing.T) {
	work, outside := t.TempDir(), t.TempDir()
	current := filepath.Join(work, "current") // in the work dir, so a turn can retarget it
	if err := os.Symlink(work, current); err != nil {
		t.Fatal(err)
	}
	realWork, err := filepath.EvalSymlinks(work)
	if err != nil {
		t.Fatal(err)
	}
	realOutside, err := filepath.EvalSymlinks(outside)
	if err != nil {
		t.Fatal(err)
	}
	t.Setenv("TMPDIR", outside)
	h := newTestHarness(t, Config{WorkDir: current, AllowTurnMCP: true, MCPAuthToken: mcpToken})
	if h.cfg.WorkDir != current {
		t.Fatalf("WorkDir = %q, want %q", h.cfg.WorkDir, current)
	}
	if h.mcpWorkDir != realWork {
		t.Fatalf("mcpWorkDir = %q, want %q", h.mcpWorkDir, realWork)
	}
	if h.mcpDir != realOutside {
		t.Fatalf("mcpDir = %q, want %q", h.mcpDir, realOutside)
	}
	if err := os.Remove(current); err != nil {
		t.Fatal(err)
	}
	if err := os.Symlink(outside, current); err != nil {
		t.Fatal(err)
	}
	setScenarioIn(t, realWork, scenario{Fixture: "text_turn.jsonl"})
	s := startFor("uid", "e1", nil, "go")
	s.Config = mcpConfigJSON(t, "github", "https://gw.example/mcp/github")
	if err := h.Run(context.Background(), s, &recordingSink{t: t}); err != nil {
		t.Fatal(err)
	}
	// The fake records into its working directory, so a start in the work dir's record file shows
	// the turn ran there.
	got := startsIn(t, realWork)
	if len(got) != 1 {
		t.Fatalf("spawned %d processes in %q, want 1", len(got), realWork)
	}
	if path := mcpFlag(got[0].Args); filepath.Dir(path) != realOutside {
		t.Fatalf("config file %q is not in %q", path, realOutside)
	}
	if left := dirEntries(t, outside); len(left) != 0 {
		t.Fatalf("files left in the temp directory: %q", left)
	}
}

// TestTurnMCPWorkDirRetargeted: with AllowTurnMCP, retargeting a symlink WorkDir names from one
// usable directory to another moves a turn with no "mcp" member, which runs in WorkDir as given, as
// before the feature. A turn with MCP servers stays in the directory New resolved and checked.
func TestTurnMCPWorkDirRetargeted(t *testing.T) {
	t.Parallel()
	first, second := t.TempDir(), t.TempDir()
	link := filepath.Join(t.TempDir(), "current")
	if err := os.Symlink(first, link); err != nil {
		t.Fatal(err)
	}
	realFirst, err := filepath.EvalSymlinks(first)
	if err != nil {
		t.Fatal(err)
	}
	h := newMCPHarness(t, Config{WorkDir: link})
	if h.cfg.WorkDir != link {
		t.Fatalf("WorkDir = %q, want %q", h.cfg.WorkDir, link)
	}
	if h.mcpWorkDir != realFirst {
		t.Fatalf("mcpWorkDir = %q, want %q", h.mcpWorkDir, realFirst)
	}
	if err := os.Remove(link); err != nil {
		t.Fatal(err)
	}
	if err := os.Symlink(second, link); err != nil {
		t.Fatal(err)
	}
	setScenarioIn(t, first, scenario{Fixture: "text_turn.jsonl"})
	setScenarioIn(t, second, scenario{Fixture: "text_turn.jsonl"})
	n := 0
	run := func(config []byte) {
		t.Helper()
		n++
		s := startFor("uid", fmt.Sprintf("e%d", n), nil, "go")
		s.Config = config
		if err := h.Run(context.Background(), s, &recordingSink{t: t}); err != nil {
			t.Fatalf("Run with Config %q: %v", config, err)
		}
	}

	for i, config := range [][]byte{nil, []byte(`{}`)} {
		run(config)
		got := startsIn(t, second)
		if len(got) != i+1 {
			t.Fatalf("Config %q: spawned %d processes in the new target, want %d", config, len(got), i+1)
		}
		if f := mcpFlag(got[i].Args); f != "" {
			t.Fatalf("Run with Config %q passed --mcp-config %q", config, f)
		}
	}
	if got := startsIn(t, first); len(got) != 0 {
		t.Fatalf("spawned %d processes in the old target, want 0", len(got))
	}

	run(mcpConfigJSON(t, "github", "https://gw.example/mcp/github"))
	got := startsIn(t, first)
	if len(got) != 1 {
		t.Fatalf("spawned %d processes in the directory New checked, want 1", len(got))
	}
	if f := mcpFlag(got[0].Args); filepath.Dir(f) != h.mcpDir {
		t.Fatalf("config file %q is not in %q", f, h.mcpDir)
	}
	if got := startsIn(t, second); len(got) != 2 {
		t.Fatalf("spawned %d processes in the new target, want 2", len(got))
	}
}

// TestTurnMCPWorkDirReplaced: with AllowTurnMCP, a turn with MCP servers is refused, before its
// config file is written or claude starts, once the work dir New checked was renamed and a symlink
// to the temp directory put in its place, removed, or replaced with another directory. A turn with
// no "mcp" member writes no file and runs as before, in whatever directory the path names. Put
// back, turns with servers run again.
func TestTurnMCPWorkDirReplaced(t *testing.T) {
	t.Parallel()
	work := filepath.Join(t.TempDir(), "work")
	if err := os.Mkdir(work, 0o700); err != nil {
		t.Fatal(err)
	}
	h := newMCPHarness(t, Config{WorkDir: work})
	setScenario(t, h, scenario{Fixture: "text_turn.jsonl"})
	withMCP := mcpConfigJSON(t, "github", "https://gw.example/mcp/github")
	n := 0
	run := func(config []byte) error {
		t.Helper()
		n++
		s := startFor("uid", fmt.Sprintf("e%d", n), nil, "go")
		s.Config = config
		return h.Run(context.Background(), s, &recordingSink{t: t})
	}
	refused := func(what string) {
		t.Helper()
		err := run(withMCP)
		// The error is fixed: the host journals it, so it names no directory.
		if !errors.Is(err, errWorkDirReplaced) || err.Error() != errWorkDirReplaced.Error() {
			t.Fatalf("Run with mcp, work dir %s = %v, want %v", what, err, errWorkDirReplaced)
		}
		if left := dirEntries(t, h.mcpDir); len(left) != 0 {
			t.Fatalf("work dir %s: files in the temp directory: %q", what, left)
		}
	}

	moved := work + ".old"
	if err := os.Rename(h.cfg.WorkDir, moved); err != nil {
		t.Fatal(err)
	}
	if err := os.Symlink(h.mcpDir, h.cfg.WorkDir); err != nil {
		t.Fatal(err)
	}
	refused("a symlink to the temp directory")
	if err := os.Remove(h.cfg.WorkDir); err != nil {
		t.Fatal(err)
	}
	refused("removed")

	// Another directory at the path: a turn with no "mcp" member runs there, as before the
	// feature, and one with servers is still refused.
	if err := os.Mkdir(h.cfg.WorkDir, 0o700); err != nil {
		t.Fatal(err)
	}
	setScenario(t, h, scenario{Fixture: "text_turn.jsonl"})
	for i, config := range [][]byte{nil, []byte(`{}`)} {
		if err := run(config); err != nil {
			t.Fatalf("Run with Config %q: %v", config, err)
		}
		got := starts(t, h)
		if len(got) != i+1 {
			t.Fatalf("spawned %d processes in the new directory, want %d", len(got), i+1)
		}
		if f := mcpFlag(got[i].Args); f != "" {
			t.Fatalf("Run with Config %q passed --mcp-config %q", config, f)
		}
	}
	refused("another directory")
	if got := starts(t, h); len(got) != 2 {
		t.Fatalf("spawned %d processes in the new directory, want 2", len(got))
	}

	if err := os.RemoveAll(h.cfg.WorkDir); err != nil {
		t.Fatal(err)
	}
	if err := os.Rename(moved, h.cfg.WorkDir); err != nil {
		t.Fatal(err)
	}
	if err := run(withMCP); err != nil {
		t.Fatal(err)
	}
	if got := starts(t, h); len(got) != 1 {
		t.Fatalf("spawned %d processes in the work dir, want 1", len(got))
	}
}

// TestTurnMCPTempDirReplaced: with AllowTurnMCP, a turn with MCP servers is refused, with the fixed
// write error and before claude starts, once the temp directory New checked was renamed and another
// directory put at its path, or removed: claude reads the config file by that path, so it would not
// read the file the harness wrote. Nothing is written to either directory. A turn with no "mcp"
// member runs as before. Put back, turns with servers run again.
func TestTurnMCPTempDirReplaced(t *testing.T) {
	t.Parallel()
	h := newMCPHarness(t, Config{})
	withMCP := mcpConfigJSON(t, "github", "https://gw.example/mcp/github")
	n := 0
	run := func(config []byte) error {
		t.Helper()
		n++
		setScenario(t, h, scenario{Fixture: "text_turn.jsonl"})
		s := startFor("uid", fmt.Sprintf("e%d", n), nil, "go")
		s.Config = config
		return h.Run(context.Background(), s, &recordingSink{t: t})
	}
	dir, moved := h.mcpDir, h.mcpDir+".old"
	refused := func(what string) {
		t.Helper()
		before := len(starts(t, h))
		err := run(withMCP)
		// The error is fixed: the host journals it, so it names no directory.
		if !errors.Is(err, errMCPConfigWrite) || err.Error() != errMCPConfigWrite.Error() {
			t.Fatalf("Run with mcp, temp directory %s = %v, want %v", what, err, errMCPConfigWrite)
		}
		if got := starts(t, h); len(got) != before {
			t.Fatalf("temp directory %s: spawned %d processes, want %d", what, len(got), before)
		}
		if left := dirEntries(t, moved); len(left) != 0 {
			t.Fatalf("temp directory %s: files in the directory New checked: %q", what, left)
		}
	}

	if err := os.Rename(dir, moved); err != nil {
		t.Fatal(err)
	}
	if err := os.Mkdir(dir, 0o700); err != nil {
		t.Fatal(err)
	}
	refused("replaced")
	if left := dirEntries(t, dir); len(left) != 0 {
		t.Fatalf("files in the directory now at the temp directory's path: %q", left)
	}
	if err := run([]byte(`{}`)); err != nil {
		t.Fatalf("Run without mcp, temp directory replaced: %v", err)
	}
	if err := os.Remove(dir); err != nil {
		t.Fatal(err)
	}
	refused("removed")

	if err := os.Rename(moved, dir); err != nil {
		t.Fatal(err)
	}
	if err := run(withMCP); err != nil {
		t.Fatalf("Run with mcp, temp directory put back: %v", err)
	}
	got := starts(t, h)
	if f := mcpFlag(got[len(got)-1].Args); filepath.Dir(f) != dir {
		t.Fatalf("config file %q is not in %q", f, dir)
	}
	if left := dirEntries(t, dir); len(left) != 0 {
		t.Fatalf("config files left after the turn: %q", left)
	}
}

// TestTurnMCPTempDirMovedIntoWorkDir: with AllowTurnMCP, a turn with MCP servers is refused, with
// the fixed write error and before claude starts, once the temp directory New checked, or a
// directory above it, was moved into the work dir with a symlink left at its path. The path still
// names the same directory, but the file would be written inside the work dir. Nothing is written
// there, and a turn with no "mcp" member runs as before. Moved back, turns with servers run again.
func TestTurnMCPTempDirMovedIntoWorkDir(t *testing.T) {
	t.Parallel()
	base, err := filepath.EvalSymlinks(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	work, parent := filepath.Join(base, "work"), filepath.Join(base, "parent")
	tmp := filepath.Join(parent, "tmp")
	for _, dir := range []string{work, tmp} {
		if err := os.MkdirAll(dir, 0o700); err != nil {
			t.Fatal(err)
		}
	}
	h := newMCPHarness(t, Config{WorkDir: work})
	setMCPDir(t, h, tmp)
	setScenario(t, h, scenario{Fixture: "text_turn.jsonl"})
	withMCP := mcpConfigJSON(t, "github", "https://gw.example/mcp/github")
	n := 0
	run := func(config []byte) error {
		t.Helper()
		n++
		s := startFor("uid", fmt.Sprintf("e%d", n), nil, "go")
		s.Config = config
		return h.Run(context.Background(), s, &recordingSink{t: t})
	}
	move := func(from, to string) {
		t.Helper()
		if err := os.Rename(from, to); err != nil {
			t.Fatal(err)
		}
	}
	for _, test := range []struct {
		name  string
		moved string // the directory moved into the work dir
	}{
		{name: "temp directory", moved: tmp},
		{name: "directory above it", moved: parent},
	} {
		inWork := filepath.Join(work, filepath.Base(test.moved))
		movedTmp := filepath.Join(inWork, strings.TrimPrefix(tmp, test.moved))
		move(test.moved, inWork)
		if err := os.Symlink(inWork, test.moved); err != nil {
			t.Fatal(err)
		}
		before := len(starts(t, h))
		err := run(withMCP)
		// The error is fixed: the host journals it, so it names no directory.
		if !errors.Is(err, errMCPConfigWrite) || err.Error() != errMCPConfigWrite.Error() {
			t.Fatalf("%s moved into the work dir: Run with mcp = %v, want %v",
				test.name, err, errMCPConfigWrite)
		}
		if got := starts(t, h); len(got) != before {
			t.Fatalf("%s moved into the work dir: spawned %d processes, want %d",
				test.name, len(got), before)
		}
		if left := dirEntries(t, movedTmp); len(left) != 0 {
			t.Fatalf("%s moved into the work dir: files in it: %q", test.name, left)
		}
		if err := run([]byte(`{}`)); err != nil {
			t.Fatalf("%s moved into the work dir: Run without mcp: %v", test.name, err)
		}

		if err := os.Remove(test.moved); err != nil {
			t.Fatal(err)
		}
		move(inWork, test.moved)
		if err := run(withMCP); err != nil {
			t.Fatalf("%s moved back: Run with mcp: %v", test.name, err)
		}
		got := starts(t, h)
		if f := mcpFlag(got[len(got)-1].Args); filepath.Dir(f) != tmp {
			t.Fatalf("%s moved back: config file %q is not in %q", test.name, f, tmp)
		}
		if left := dirEntries(t, tmp); len(left) != 0 {
			t.Fatalf("%s moved back: config files left after the turn: %q", test.name, left)
		}
	}
}

// TestTurnMCPFileRemovedAfterTempDirRenamed: a config file is removed from the directory it was
// written to when the turn ends, even when that directory was renamed, and another put at its
// path, while the turn ran.
func TestTurnMCPFileRemovedAfterTempDirRenamed(t *testing.T) {
	t.Parallel()
	h := newMCPHarness(t, Config{})
	setScenario(t, h, scenario{Fixture: "init_only.jsonl", Block: true})
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	s := startFor("uid", "e1", nil, "go")
	s.Config = mcpConfigJSON(t, "github", "https://gw.example/mcp/github")
	done := make(chan error, 1)
	go func() { done <- h.Run(ctx, s, &recordingSink{t: t}) }()
	waitRecord(t, h, "blocking")

	dir, moved := h.mcpDir, h.mcpDir+".old"
	if err := os.Rename(dir, moved); err != nil {
		t.Fatal(err)
	}
	if err := os.Mkdir(dir, 0o700); err != nil {
		t.Fatal(err)
	}
	if left := dirEntries(t, moved); len(left) != 1 {
		t.Fatalf("config files in the renamed directory while the turn runs: %q, want one", left)
	}
	cancel()
	select {
	case err := <-done:
		if !errors.Is(err, context.Canceled) {
			t.Fatalf("Run = %v, want %v", err, context.Canceled)
		}
	case <-time.After(30 * time.Second):
		t.Fatal("Run did not return")
	}
	if left := dirEntries(t, moved); len(left) != 0 {
		t.Fatalf("config files left in the renamed directory: %q", left)
	}
	if left := dirEntries(t, dir); len(left) != 0 {
		t.Fatalf("files in the directory now at the temp directory's path: %q", left)
	}
}

// TestOpenMCPDirReplaced: New refuses a temp directory whose path names another directory by the
// time it opens it than the one it checked.
func TestOpenMCPDirReplaced(t *testing.T) {
	t.Parallel()
	checked, other := t.TempDir(), t.TempDir()
	fi, err := os.Stat(checked)
	if err != nil {
		t.Fatal(err)
	}
	const want = "another directory took its path"
	if _, err := openMCPDir(other, fi); err == nil || !strings.Contains(err.Error(), want) {
		t.Fatalf("openMCPDir = %v, want an error containing %q", err, want)
	}
	root, err := openMCPDir(checked, fi)
	if err != nil {
		t.Fatal(err)
	}
	root.Close()
}

// TestOpenMCPDirUnreadable: os.OpenRoot opens the temp directory for reading, so a temp directory
// the harness can write and search but not read (mode 0300) is refused at startup, as the README
// says. Root can read it anyway, so the test is skipped as root.
func TestOpenMCPDirUnreadable(t *testing.T) {
	t.Parallel()
	if os.Geteuid() == 0 {
		t.Skip("root can read a mode 0300 directory")
	}
	dir := t.TempDir()
	fi, err := os.Stat(dir)
	if err != nil {
		t.Fatal(err)
	}
	if err := os.Chmod(dir, 0o300); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { os.Chmod(dir, 0o700) })
	if _, err := openMCPDir(dir, fi); !errors.Is(err, fs.ErrPermission) {
		t.Fatalf("openMCPDir = %v, want a permission error", err)
	}
}

// TestWorkDirSymlinkWithoutTurnMCP: without AllowTurnMCP, New keeps the symlinks in WorkDir, so
// retargeting one still moves later turns, as before the feature.
func TestWorkDirSymlinkWithoutTurnMCP(t *testing.T) {
	t.Parallel()
	first, second := t.TempDir(), t.TempDir()
	link := filepath.Join(t.TempDir(), "work")
	if err := os.Symlink(first, link); err != nil {
		t.Fatal(err)
	}
	h := newTestHarness(t, Config{WorkDir: link})
	if h.cfg.WorkDir != link {
		t.Fatalf("WorkDir = %q, want %q", h.cfg.WorkDir, link)
	}
	if err := os.Remove(link); err != nil {
		t.Fatal(err)
	}
	if err := os.Symlink(second, link); err != nil {
		t.Fatal(err)
	}
	setScenario(t, h, scenario{Fixture: "text_turn.jsonl"})
	s := startFor("uid", "e1", nil, "go")
	if err := h.Run(context.Background(), s, &recordingSink{t: t}); err != nil {
		t.Fatal(err)
	}
	if got := starts(t, h); len(got) != 1 {
		t.Fatalf("spawned %d processes in %q, want 1", len(got), second)
	}
	if left := dirEntries(t, first); len(left) != 0 {
		t.Fatalf("files in the first work dir: %q", left)
	}
}

func TestTurnMCPArgs(t *testing.T) {
	t.Parallel()
	h := newMCPHarness(t, Config{Model: "m", MaxTurns: 3})
	servers := []mcpServer{{id: "github", url: "https://gw.example/github"}, {id: "docs-2", url: "https://gw.example/docs"}}
	for _, test := range []struct {
		name     string
		forkFrom string
		want     []string
	}{
		{
			name: "first turn",
			want: []string{
				"-p", "--output-format", "stream-json", "--verbose", "--include-partial-messages",
				"--permission-mode", "dontAsk", "--setting-sources", "user",
				"--mcp-config", "/tmp/mcp.json", "--allowedTools", "mcp__github", "mcp__docs-2",
				"--strict-mcp-config", "--session-id", "id", "--model", "m", "--max-turns", "3",
			},
		},
		{
			name:     "fork",
			forkFrom: "parent",
			want: []string{
				"-p", "--output-format", "stream-json", "--verbose", "--include-partial-messages",
				"--permission-mode", "dontAsk", "--setting-sources", "user",
				"--mcp-config", "/tmp/mcp.json", "--allowedTools", "mcp__github", "mcp__docs-2",
				"--strict-mcp-config", "--resume", "parent", "--fork-session", "--session-id", "id",
				"--model", "m", "--max-turns", "3",
			},
		},
	} {
		t.Run(test.name, func(t *testing.T) {
			t.Parallel()
			got := h.args("--session-id", "id", test.forkFrom, "m", "/tmp/mcp.json", servers)
			if !slices.Equal(got, test.want) {
				t.Fatalf("args = %q, want %q", got, test.want)
			}
			// Each list flag is followed by another flag, which ends its list.
			for _, flag := range []string{"--mcp-config", "--allowedTools"} {
				i := slices.Index(got, flag)
				n := 1
				if flag == "--allowedTools" {
					n = len(servers)
				}
				if next := got[i+1+n]; !strings.HasPrefix(next, "--") {
					t.Fatalf("%s list is followed by %q, not a flag", flag, next)
				}
			}
		})
	}
}

// TestTurnMCPApplied: a turn's servers reach claude in a 0600 file outside WorkDir, with the
// placeholder header and an allowed-tools entry each; the file is gone when Run returns, and a
// turn without "mcp" runs with today's argv.
func TestTurnMCPApplied(t *testing.T) {
	t.Parallel()
	h := newMCPHarness(t, Config{})
	setScenario(t, h, scenario{Fixture: "text_turn.jsonl"})
	ctx := context.Background()
	s := startFor("uid", "e1", nil, "go")
	s.Config = mcpConfigJSON(t, "github", "https://gw.example/mcp/github", "docs", "https://gw.example:443/mcp/docs")
	if err := h.Run(ctx, s, &recordingSink{t: t}); err != nil {
		t.Fatal(err)
	}
	got := starts(t, h)
	if len(got) != 1 {
		t.Fatalf("spawned %d processes, want 1", len(got))
	}
	path := mcpFlag(got[0].Args)
	wantArgs := []string{
		"-p", "--output-format", "stream-json", "--verbose", "--include-partial-messages",
		"--permission-mode", "dontAsk", "--setting-sources", "user",
		"--mcp-config", path, "--allowedTools", "mcp__github", "mcp__docs",
		"--strict-mcp-config", "--session-id", sessionID("uid", 0),
	}
	if !slices.Equal(got[0].Args, wantArgs) {
		t.Fatalf("args = %q, want %q", got[0].Args, wantArgs)
	}
	if filepath.Dir(path) != h.mcpDir || !filepath.IsAbs(path) {
		t.Fatalf("config file %q is not in %q", path, h.mcpDir)
	}
	if rel, err := filepath.Rel(h.cfg.WorkDir, path); err != nil || !strings.HasPrefix(rel, "..") {
		t.Fatalf("config file %q is inside WorkDir %q", path, h.cfg.WorkDir)
	}
	if got[0].MCPMode != 0o600 {
		t.Fatalf("config file mode = %o, want 600", got[0].MCPMode)
	}
	var file map[string]any
	if err := json.Unmarshal([]byte(got[0].MCPConfig), &file); err != nil {
		t.Fatalf("config file %q: %v", got[0].MCPConfig, err)
	}
	auth := map[string]any{"Authorization": "Bearer " + mcpToken}
	wantFile := map[string]any{"mcpServers": map[string]any{
		"github": map[string]any{"type": "http", "url": "https://gw.example/mcp/github", "headers": auth},
		"docs":   map[string]any{"type": "http", "url": "https://gw.example:443/mcp/docs", "headers": auth},
	}}
	if !reflect.DeepEqual(file, wantFile) {
		t.Fatalf("config file = %v, want %v", file, wantFile)
	}
	if left := dirEntries(t, h.mcpDir); len(left) != 0 {
		t.Fatalf("config files left after the turn: %q", left)
	}
	// The placeholder reaches claude only in the file, not its environment or argv.
	if slices.ContainsFunc(got[0].Args, func(a string) bool { return strings.Contains(a, mcpToken) }) {
		t.Fatal("argv carries the placeholder")
	}

	// Turns without "mcp" run as before: no config file and no allowed tools.
	for i, config := range []string{``, `{"other":true}`, `{"MCP":{"servers":[{"id":"x","url":"https://gw.example/x"}]}}`} {
		exec := fmt.Sprintf("e%d", i+2)
		s := startFor("uid", exec, priorTurn("e1"), "go")
		s.Config = []byte(config)
		if err := h.Run(ctx, s, &recordingSink{t: t}); err != nil {
			t.Fatalf("turn %s: %v", exec, err)
		}
		all := starts(t, h)
		want := []string{
			"-p", "--output-format", "stream-json", "--verbose", "--include-partial-messages",
			"--permission-mode", "dontAsk", "--setting-sources", "user", "--strict-mcp-config",
			"--resume", sessionID("uid", 0),
		}
		if args := all[len(all)-1].Args; !slices.Equal(args, want) {
			t.Fatalf("turn %s args = %q, want %q", exec, args, want)
		}
	}
	if left := dirEntries(t, h.mcpDir); len(left) != 0 {
		t.Fatalf("config files written for turns without mcp: %q", left)
	}
}

// TestTurnMCPFileRemoved: the config file exists while claude runs and is removed when the turn
// ends, whatever the outcome; a failed write leaves nothing and starts nothing.
func TestTurnMCPFileRemoved(t *testing.T) {
	t.Parallel()
	for _, test := range []struct {
		name    string
		sc      scenario
		cancel  bool // cancel once the fake blocks
		wantErr bool
	}{
		{name: "success", sc: scenario{Fixture: "text_turn.jsonl"}},
		{name: "error result", sc: scenario{Fixture: "error_result.jsonl"}, wantErr: true},
		{name: "exit before init", sc: scenario{Stderr: "boom", Exit: 1}, wantErr: true},
		{name: "malformed stream", sc: scenario{Fixture: "malformed.jsonl"}, wantErr: true},
		{name: "cancelled", sc: scenario{Fixture: "init_only.jsonl", Block: true}, cancel: true, wantErr: true},
	} {
		t.Run(test.name, func(t *testing.T) {
			t.Parallel()
			h := newMCPHarness(t, Config{})
			setScenario(t, h, test.sc)
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			s := startFor("uid", "e1", nil, "go")
			s.Config = mcpConfigJSON(t, "github", "https://gw.example/mcp/github")
			done := make(chan error, 1)
			go func() { done <- h.Run(ctx, s, &recordingSink{t: t}) }()
			if test.cancel {
				waitRecord(t, h, "blocking")
				if left := dirEntries(t, h.mcpDir); len(left) != 1 {
					t.Fatalf("config files while the turn runs: %q, want one", left)
				}
				cancel()
			}
			var err error
			select {
			case err = <-done:
			case <-time.After(30 * time.Second):
				t.Fatal("Run did not return")
			}
			if (err != nil) != test.wantErr {
				t.Fatalf("Run = %v, want error %v", err, test.wantErr)
			}
			if test.cancel && !errors.Is(err, context.Canceled) {
				t.Fatalf("Run = %v, want %v", err, context.Canceled)
			}
			got := starts(t, h)
			if len(got) != 1 || got[0].MCPConfig == "" || got[0].MCPConfig == "<missing>" {
				t.Fatalf("claude did not see the config file: %+v", got)
			}
			if left := dirEntries(t, h.mcpDir); len(left) != 0 {
				t.Fatalf("config files left after the turn: %q", left)
			}
		})
	}

	t.Run("write fails", func(t *testing.T) {
		t.Parallel()
		h := newMCPHarness(t, Config{})
		setScenario(t, h, scenario{Fixture: "text_turn.jsonl"})
		// The directory is still there, but nothing can be created through a closed Root.
		if err := h.mcpRoot.Close(); err != nil {
			t.Fatal(err)
		}
		s := startFor("uid", "e1", nil, "go")
		s.Config = mcpConfigJSON(t, "github", "https://gw.example/mcp/github")
		err := h.Run(context.Background(), s, &recordingSink{t: t})
		// The error is fixed: the host journals it, so it names neither the directory nor the file.
		if !errors.Is(err, errMCPConfigWrite) || err.Error() != errMCPConfigWrite.Error() {
			t.Fatalf("Run = %v, want %v", err, errMCPConfigWrite)
		}
		if got := starts(t, h); len(got) != 0 {
			t.Fatalf("spawned %d processes", len(got))
		}
	})
}

// TestTurnMCPRefused: an invalid "mcp" member refuses the turn before claude starts, with a fixed
// error that holds no id, url or token.
func TestTurnMCPRefused(t *testing.T) {
	t.Parallel()
	const sentinel = "sentinel"
	server := func(id, url string) string { return fmt.Sprintf(`{"id":%q,"url":%q}`, id, url) }
	ok := server("ok", "https://gw.example/ok")
	servers := func(entries ...string) string { return `{"mcp":{"servers":[` + strings.Join(entries, ",") + `]}}` }
	many := make([]string, 0, maxTurnMCPServers+1)
	for i := range maxTurnMCPServers + 1 {
		many = append(many, server(fmt.Sprintf("s%d", i), "https://gw.example/"+sentinel))
	}
	for _, test := range []struct {
		name, config, want string
		turnEnv            []string
	}{
		{name: "mcp null", config: `{"mcp":null}`, want: "mcp is not an object"},
		{name: "mcp array", config: `{"mcp":[` + ok + `]}`, want: "mcp is not an object"},
		{name: "mcp unknown member", config: `{"mcp":{"servers":[` + ok + `],"headers":{"a":"` + sentinel + `"}}}`, want: "mcp has a member other than servers"},
		{name: "mcp wrong case member", config: `{"mcp":{"Servers":[` + ok + `]}}`, want: "mcp has a member other than servers"},
		{name: "no servers", config: `{"mcp":{}}`, want: "mcp has no servers member"},
		{name: "servers null", config: `{"mcp":{"servers":null}}`, want: "mcp servers is not an array of objects"},
		{name: "servers object", config: `{"mcp":{"servers":{"id":"ok"}}}`, want: "mcp servers is not an array of objects"},
		{name: "server string", config: servers(`"` + sentinel + `"`), want: "mcp servers is not an array of objects"},
		{name: "no server", config: servers(), want: "mcp servers is empty"},
		{name: "too many servers", config: servers(many...), want: "mcp has more than 32 servers"},
		// Entries past the 33rd are not decoded.
		{name: "too many servers then a string", config: servers(append(many, `"`+sentinel+`"`)...), want: "mcp has more than 32 servers"},
		{name: "server string before too many", config: servers(append([]string{`"` + sentinel + `"`}, many...)...), want: "mcp servers is not an array of objects"},
		{name: "server null", config: servers(ok, `null`), want: "an mcp server is not an object"},
		// WIRE-17 gives an entry exactly id and url, and mcp only servers: a repeated name is not
		// read last-wins, as the top-level mcp member is.
		{name: "mcp repeated servers", config: `{"mcp":{"servers":[` + ok + `],"servers":[` + server(sentinel, "https://gw.example/ok") + `]}}`, want: "mcp has a repeated member"},
		{name: "repeated id", config: servers(`{"id":"ok","id":"` + sentinel + `","url":"https://gw.example/ok"}`), want: "an mcp server has a repeated member"},
		{name: "repeated url", config: servers(ok, `{"id":"b","url":"https://gw.example/ok","url":"https://gw.example/`+sentinel+`"}`), want: "an mcp server has a repeated member"},
		{name: "repeated escaped id", config: servers(`{"id":"ok","\u0069d":"` + sentinel + `","url":"https://gw.example/ok"}`), want: "an mcp server has a repeated member"},
		{name: "stdio command", config: servers(`{"id":"ok","command":"` + sentinel + `"}`), want: "a member other than id and url"},
		{name: "headers", config: servers(`{"id":"ok","url":"https://gw.example/ok","headers":{"Authorization":"` + sentinel + `"}}`), want: "a member other than id and url"},
		{name: "type", config: servers(`{"id":"ok","url":"https://gw.example/ok","type":"stdio"}`), want: "a member other than id and url"},
		{name: "wrong case id", config: servers(`{"ID":"ok","url":"https://gw.example/ok"}`), want: "a member other than id and url"},
		{name: "id missing", config: servers(`{"url":"https://gw.example/ok"}`), want: "id is missing or not a string"},
		{name: "id null", config: servers(`{"id":null,"url":"https://gw.example/ok"}`), want: "id is missing or not a string"},
		{name: "id number", config: servers(`{"id":1,"url":"https://gw.example/ok"}`), want: "id is missing or not a string"},
		{name: "id empty", config: servers(server("", "https://gw.example/ok")), want: "not a DNS-1123 label"},
		{name: "id uppercase", config: servers(server("Sentinel", "https://gw.example/ok")), want: "not a DNS-1123 label"},
		{name: "id underscore", config: servers(server(sentinel+"_x", "https://gw.example/ok")), want: "not a DNS-1123 label"},
		{name: "id dot", config: servers(server(sentinel+".x", "https://gw.example/ok")), want: "not a DNS-1123 label"},
		{name: "id slash", config: servers(server(sentinel+"/x", "https://gw.example/ok")), want: "not a DNS-1123 label"},
		{name: "id space", config: servers(server(sentinel+" x", "https://gw.example/ok")), want: "not a DNS-1123 label"},
		{name: "id leading hyphen", config: servers(server("-"+sentinel, "https://gw.example/ok")), want: "not a DNS-1123 label"},
		{name: "id trailing hyphen", config: servers(server(sentinel+"-", "https://gw.example/ok")), want: "not a DNS-1123 label"},
		{name: "id not ASCII", config: servers(server(sentinel+"é", "https://gw.example/ok")), want: "not a DNS-1123 label"},
		{name: "id 33 bytes", config: servers(server(sentinel+strings.Repeat("x", maxTurnMCPID+1-len(sentinel)), "https://gw.example/ok")), want: "id is longer than 32 bytes"},
		{name: "duplicate id", config: servers(server(sentinel, "https://gw.example/a"), ok, server(sentinel, "https://gw.example/b")), want: "two mcp servers have the same id"},
		{name: "url missing", config: servers(`{"id":"ok"}`), want: "url is missing or not a string"},
		{name: "url null", config: servers(`{"id":"ok","url":null}`), want: "url is missing or not a string"},
		{name: "url http", config: servers(server("ok", "http://"+sentinel+".example/mcp")), want: "not an https URL"},
		{name: "url uppercase scheme", config: servers(server("ok", "HTTPS://"+sentinel+".example/mcp")), want: "not an https URL"},
		{name: "url no host", config: servers(server("ok", "https:///"+sentinel)), want: "not an https URL"},
		{name: "url port only", config: servers(server("ok", "https://:443/"+sentinel)), want: "not an https URL"},
		{name: "url other port", config: servers(server("ok", "https://"+sentinel+".example:8443/mcp")), want: "not an https URL"},
		{name: "url bad port", config: servers(server("ok", "https://"+sentinel+".example:44x/mcp")), want: "not an https URL"},
		{name: "url port zero", config: servers(server("ok", "https://"+sentinel+".example:0/mcp")), want: "not an https URL"},
		{name: "url port 4430", config: servers(server("ok", "https://"+sentinel+".example:4430/mcp")), want: "not an https URL"},
		// net/url accepts these hosts; no URL has them.
		{name: "url host closing bracket", config: servers(server("ok", "https://"+sentinel+".example]/mcp")), want: "not an https URL"},
		{name: "url host closing bracket and port", config: servers(server("ok", "https://a]"+sentinel+":443/mcp")), want: "not an https URL"},
		{name: "url host opening bracket", config: servers(server("ok", "https://a["+sentinel+"/mcp")), want: "not an https URL"},
		{name: "url host colon", config: servers(server("ok", "https://a:"+sentinel+":443/mcp")), want: "not an https URL"},
		{name: "url host angle bracket", config: servers(server("ok", "https://a<"+sentinel+".example/mcp")), want: "not an https URL"},
		{name: "url host IPv4 in brackets", config: servers(server("ok", "https://[192.0.2.1]/"+sentinel)), want: "not an https URL"},
		{name: "url host IPv6 zone", config: servers(server("ok", "https://[fe80::1%25en0]/"+sentinel)), want: "not an https URL"},
		{name: "url host IPv6 unclosed", config: servers(server("ok", "https://[::1/"+sentinel)), want: "not an https URL"},
		{name: "url host IPv6 then text", config: servers(server("ok", "https://[::1]x/"+sentinel)), want: "not an https URL"},
		{name: "url host IPv6 other port", config: servers(server("ok", "https://[::1]:8443/"+sentinel)), want: "not an https URL"},
		{name: "url bad path escape", config: servers(server("ok", "https://gw.example/mcp/%z"+sentinel)), want: "not an https URL"},
		// WIRE-17 allows a percent-encoded reg-name, but Claude Code decodes the host, and some
		// escapes give it an invalid URL (%25 is '%', %2F is '/', %FF is not UTF-8): every escape
		// in a host is refused, %65 (e) included.
		{name: "url host percent-encoded letter", config: servers(server("ok", "https://%65xample.com/"+sentinel)), want: "url host has a percent-encoded octet"},
		{name: "url host percent-encoded UTF-8", config: servers(server("ok", "https://%C3%A9"+sentinel+".example/mcp")), want: "url host has a percent-encoded octet"},
		{name: "url host percent-encoded percent", config: servers(server("ok", "https://%25"+sentinel+".example/mcp")), want: "url host has a percent-encoded octet"},
		{name: "url host percent-encoded slash", config: servers(server("ok", "https://a%2F"+sentinel+".example/mcp")), want: "url host has a percent-encoded octet"},
		{name: "url host percent-encoded invalid UTF-8", config: servers(server("ok", "https://%FF"+sentinel+".example:443/mcp")), want: "url host has a percent-encoded octet"},
		{name: "url host bad escape", config: servers(server("ok", "https://%6"+sentinel+".example/mcp")), want: "not an https URL"},
		{name: "url userinfo", config: servers(server("ok", "https://user:"+sentinel+"@gw.example/mcp")), want: "not an https URL"},
		{name: "url query", config: servers(server("ok", "https://gw.example/mcp?token="+sentinel)), want: "not an https URL"},
		{name: "url empty query", config: servers(server("ok", "https://gw.example/"+sentinel+"?")), want: "not an https URL"},
		{name: "url fragment", config: servers(server("ok", "https://gw.example/mcp#"+sentinel)), want: "not an https URL"},
		{name: "url empty fragment", config: servers(server("ok", "https://gw.example/"+sentinel+"#")), want: "not an https URL"},
		{name: "url space", config: servers(server("ok", "https://gw.example/"+sentinel+" x")), want: "not an https URL"},
		{name: "url not ASCII", config: servers(server("ok", "https://gw.example/"+sentinel+"é")), want: "not an https URL"},
		{name: "url too long", config: servers(server("ok", "https://gw.example/"+sentinel+strings.Repeat("x", maxTurnMCPURL))), want: "url is longer than 1024 bytes"},
		// Claude Code expands ${NAME} and ${NAME:-default} in a url from its own environment.
		{name: "url variable", config: servers(server("ok", "https://gw.example/mcp/${HOME}/"+sentinel)), want: "url has a '$'"},
		{name: "url variable default", config: servers(server("ok", "https://gw.example/mcp/${UNSET:-../"+sentinel+"}")), want: "url has a '$'"},
		{name: "url variable in host", config: servers(server("ok", "https://${HOST}.example/"+sentinel)), want: "url has a '$'"},
		{name: "url dollar", config: servers(server("ok", "https://gw.example/mcp/$"+sentinel)), want: "url has a '$'"},
		{name: "id reserved", config: servers(ok, server("webagent", "https://gw.example/"+sentinel)), want: "id is a name Claude Code reserves"},
		{name: "id reserved loosely", config: servers(ok, server("claude-pages", "https://gw.example/"+sentinel)), want: "id is a name Claude Code reserves"},
		// The mcp refusal comes before an env one.
		{name: "mcp before env", config: `{"env":{"PATH":"/x"},"mcp":{"servers":[]}}`, want: "mcp servers is empty", turnEnv: []string{"GIT_CONFIG_*"}},
	} {
		t.Run(test.name, func(t *testing.T) {
			t.Parallel()
			h := newMCPHarness(t, Config{TurnEnvAllowlist: test.turnEnv})
			setScenario(t, h, scenario{Fixture: "text_turn.jsonl"})
			s := startFor("uid", "e1", nil, "go")
			s.Config = []byte(test.config)
			err := h.Run(context.Background(), s, &recordingSink{t: t})
			if !errors.Is(err, errTurnMCP) || !strings.Contains(err.Error(), test.want) {
				t.Fatalf("Run = %v, want %v containing %q", err, errTurnMCP, test.want)
			}
			if strings.Contains(err.Error(), sentinel) || strings.Contains(err.Error(), "gw.example") || strings.Contains(err.Error(), mcpToken) {
				t.Fatalf("error %q carries an id, url or token", err)
			}
			if got := starts(t, h); len(got) != 0 {
				t.Fatalf("spawned %d processes", len(got))
			}
			if left := dirEntries(t, h.mcpDir); len(left) != 0 {
				t.Fatalf("config files written for a refused turn: %q", left)
			}
		})
	}
}

// TestTurnMCPLargeMember: an "mcp" member with too many servers, entry members or mcp members is
// refused after decoding at most one more than allowed, and one with a repeated name at the
// repeat, so a 4 MiB one costs a few hundred allocations, not one per entry or member. Not
// parallel: AllocsPerRun counts every goroutine's.
func TestTurnMCPLargeMember(t *testing.T) {
	const size = 4 << 20
	repeat := func(prefix, item, suffix string) []byte {
		b := []byte(prefix)
		for i := 0; len(b) < size; i++ {
			if i > 0 {
				b = append(b, ',')
			}
			b = append(b, strings.ReplaceAll(item, "%d", fmt.Sprint(i))...)
		}
		return append(b, suffix...)
	}
	ok := `{"id":"ok","url":"https://gw.example/ok"}`
	for _, test := range []struct {
		name string
		raw  []byte
		want string
	}{
		{name: "servers", raw: repeat(`{"servers":[`, `{}`, `]}`), want: "mcp has more than 32 servers"},
		{name: "entry members", raw: repeat(`{"servers":[{"id":"ok","url":"https://gw.example/ok",`, `"x%d":0`, `}]}`), want: "a member other than id and url"},
		{name: "mcp members", raw: repeat(`{"servers":[`+ok+`],`, `"x%d":0`, `}`), want: "mcp has a member other than servers"},
		// A repeated name is refused, not decoded again.
		{name: "repeated entry member", raw: repeat(`{"servers":[{"url":"https://gw.example/ok",`, `"id":"ok"`, `}]}`), want: "an mcp server has a repeated member"},
		{name: "repeated mcp member", raw: repeat(`{`, `"servers":[`+ok+`]`, `}`), want: "mcp has a repeated member"},
	} {
		t.Run(test.name, func(t *testing.T) {
			if !json.Valid(test.raw) {
				t.Fatal("test input is not valid JSON")
			}
			var err error
			allocs := testing.AllocsPerRun(1, func() { _, err = turnMCPFrom(test.raw) })
			if !errors.Is(err, errTurnMCP) || !strings.Contains(err.Error(), test.want) {
				t.Fatalf("turnMCPFrom = %v, want %v containing %q", err, errTurnMCP, test.want)
			}
			if allocs > 1000 {
				t.Fatalf("turnMCPFrom made %.0f allocations, want at most 1000", allocs)
			}
		})
	}
}

// TestJSONHead: under its bound, jsonObjectHead and jsonArrayHead decode as json.Unmarshal does,
// except that jsonObjectHead refuses a repeated name; past it, they return one more name or
// element than the bound.
func TestJSONHead(t *testing.T) {
	t.Parallel()
	for _, raw := range []string{
		`null`, ` null `, `{}`, `[]`, `{"a":1}`, ` { "a" : [1, {"b":2}] , "b" : null } `,
		`{"\u0061":"x"}`, `{"a":"\u00e9"}`, `{"a":{"b":1,"b":2}}`,
		`[1]`, `[null, {}, "s", [1,2], {"a":{"b":[]}}]`, `"s"`, `1`, `true`,
	} {
		var wantObj map[string]json.RawMessage
		objErr := json.Unmarshal([]byte(raw), &wantObj)
		gotObj, err := jsonObjectHead([]byte(raw), 2)
		if (err != nil) != (objErr != nil) ||
			!reflect.DeepEqual(compactRaw(t, gotObj), compactRaw(t, wantObj)) {
			t.Errorf("jsonObjectHead(%s) = %q, %v; want %q, %v", raw, gotObj, err, wantObj, objErr)
		}
		var wantArr []json.RawMessage
		arrErr := json.Unmarshal([]byte(raw), &wantArr)
		gotArr, err := jsonArrayHead([]byte(raw), 5)
		if (err != nil) != (arrErr != nil) || (gotArr == nil) != (wantArr == nil) ||
			len(gotArr) != len(wantArr) {
			t.Errorf("jsonArrayHead(%s) = %q, %v; want %q, %v", raw, gotArr, err, wantArr, arrErr)
		}
		for i := range min(len(gotArr), len(wantArr)) {
			if !bytes.Equal(compact(t, gotArr[i]), compact(t, wantArr[i])) {
				t.Errorf("jsonArrayHead(%s)[%d] = %s, want %s", raw, i, gotArr[i], wantArr[i])
			}
		}
	}
	for _, raw := range []string{
		`{"a":1,"a":2}`, `{"a":1,"b":2,"a":3}`, `{"a":1,"\u0061":2}`, `{"a":1,"a":{"b":`,
	} {
		if obj, err := jsonObjectHead([]byte(raw), 2); !errors.Is(err, errJSONRepeatedName) {
			t.Errorf("jsonObjectHead(%s) = %q, %v; want %v", raw, obj, err, errJSONRepeatedName)
		}
	}
	obj, err := jsonObjectHead([]byte(`{"a":1,"b":3,"c":4,"d":5}`), 2)
	if err != nil || len(obj) != 3 || string(obj["a"]) != "1" || string(obj["b"]) != "3" ||
		obj["c"] != nil {
		t.Errorf("jsonObjectHead past the bound = %q, %v; want a, b and c with no value", obj, err)
	}
	arr, err := jsonArrayHead([]byte(`[1,2,3,4]`), 2)
	if err != nil || len(arr) != 3 || string(arr[2]) != "3" {
		t.Errorf("jsonArrayHead past the bound = %q, %v; want 1, 2, 3", arr, err)
	}

	// A value or element nests as deep as a json.Decoder reading it alone allows, counting the
	// value itself, an empty array or object included, and no deeper.
	nest := func(n int, inner string) string {
		return strings.Repeat("[", n-1) + inner + strings.Repeat("]", n-1)
	}
	for _, inner := range []string{"[]", "{}", "[1]", `{"a":1}`} {
		for _, depth := range []int{maxJSONDepth, maxJSONDepth + 1} {
			v := nest(depth, inner)
			wantErr := json.Unmarshal([]byte(v), new(json.RawMessage)) != nil
			if wantErr != (depth > maxJSONDepth) {
				t.Fatalf("json.Unmarshal of %s nested %d deep: error %v", inner, depth, wantErr)
			}
			if _, err := jsonObjectHead([]byte(`{"a":`+v+`}`), 2); (err != nil) != wantErr {
				t.Errorf("jsonObjectHead of a member %s nested %d deep: %v, want error %v",
					inner, depth, err, wantErr)
			}
			if _, err := jsonArrayHead([]byte(`[`+v+`]`), 2); (err != nil) != wantErr {
				t.Errorf("jsonArrayHead of an element %s nested %d deep: %v, want error %v",
					inner, depth, err, wantErr)
			}
		}
	}

	// Values are slices of raw, not copies.
	raw := []byte(`{"a" : "xyz" , "b":[1]}`)
	obj, err = jsonObjectHead(raw, 2)
	if err != nil || string(obj["a"]) != `"xyz"` || &obj["a"][0] != &raw[7] || cap(obj["a"]) != 5 {
		t.Errorf("jsonObjectHead(%s)[a] = %q, %v; want raw[7:12]", raw, obj["a"], err)
	}
	raw = []byte(`[ "xyz" , 1]`)
	arr, err = jsonArrayHead(raw, 2)
	if err != nil || len(arr) != 2 || &arr[0][0] != &raw[2] || cap(arr[0]) != 5 {
		t.Errorf("jsonArrayHead(%s)[0] = %q, %v; want raw[2:7]", raw, arr, err)
	}
}

// TestJSONString: jsonString decodes a string as json.Unmarshal does and reports one longer than
// max as long, without decoding it when its text is longer than any string of max bytes takes.
func TestJSONString(t *testing.T) {
	t.Parallel()
	const max = 4
	for _, raw := range []string{
		``, `null`, `1`, `true`, `[]`, `{}`, `["a"]`, `""`, `"abcd"`, ` "abcd"`, `"abcde"`,
		`"\u0061\u0062\u0063\u0064"`, `"\u0061\u0062\u0063\u0064\u0065"`, `"\u0061\u0062\u0063\u0064e"`,
		`"\n\n\n\n"`, `"é"`, `"éé"`, `"ééa"`, `"\ud800"`, `"\ud800a"`, `"\ud83d\ude00"`, "\"\xff\"",
		"\"\xff\xffa\"", `"\u00e9\u00e9"`, `"\u00e9\u00e9a"`,
	} {
		wantS, wantOK, wantLong := "", false, false
		var p *string
		if raw != "" && json.Unmarshal([]byte(raw), &p) == nil && p != nil {
			wantOK = true
			if wantLong = len(*p) > max; !wantLong {
				wantS = *p
			}
		}
		var in json.RawMessage
		if raw != "" {
			in = json.RawMessage(raw)
		}
		s, ok, long := jsonString(in, max)
		if s != wantS || ok != wantOK || long != wantLong {
			t.Errorf("jsonString(%s, %d) = %q, %v, %v; want %q, %v, %v",
				raw, max, s, ok, long, wantS, wantOK, wantLong)
		}
	}
	// Past 2+6*max bytes, a string is long however it is escaped, and is not decoded: text with no
	// closing quote, which would not decode, is reported long all the same.
	for _, raw := range []string{
		`"` + strings.Repeat("a", 6*max+2), `"` + strings.Repeat(`\u0061`, max) + `aa`,
	} {
		if s, ok, long := jsonString(json.RawMessage(raw), max); s != "" || !ok || !long {
			t.Errorf("jsonString(%s, %d) = %q, %v, %v; want long, not decoded", raw, max, s, ok, long)
		}
	}
}

// TestTurnMCPLongValue: a long id, url or member name in a turn's "mcp" member is refused with no
// copy of it per level: each level slices its value out of Config, and an id or url too long to
// be valid is not decoded at all. Not parallel: MemStats counts every goroutine's.
func TestTurnMCPLongValue(t *testing.T) {
	const size = 3 << 20
	long := strings.Repeat("a", size)
	server := func(entry string) string { return `{"mcp":{"servers":[{` + entry + `}]}}` }
	for _, test := range []struct {
		name     string
		config   string
		want     string
		maxBytes uint64
	}{
		{
			name:   "url",
			config: server(`"id":"ok","url":"https://gw.example/` + long + `"`),
			want:   "url is longer than", maxBytes: 64 << 10,
		},
		{
			name:   "id",
			config: server(`"id":"` + long + `","url":"https://gw.example/ok"`),
			want:   "id is longer than", maxBytes: 64 << 10,
		},
		{
			name:   "escaped url",
			config: server(`"id":"ok","url":"` + strings.Repeat(`\u0061`, size/6) + `"`),
			want:   "url is longer than", maxBytes: 64 << 10,
		},
		// A name is decoded once, at its own level, to compare with the others.
		{
			name:   "entry member name",
			config: server(`"id":"ok","` + long + `":0`),
			want:   "a member other than id and url", maxBytes: size + 1<<20,
		},
		{
			name:   "mcp member name",
			config: `{"mcp":{"` + long + `":0}}`,
			want:   "mcp has a member other than servers", maxBytes: size + 1<<20,
		},
	} {
		t.Run(test.name, func(t *testing.T) {
			if !json.Valid([]byte(test.config)) {
				t.Fatal("test input is not valid JSON")
			}
			h := newMCPHarness(t, Config{})
			config := []byte(test.config)
			var before, after runtime.MemStats
			runtime.ReadMemStats(&before)
			_, _, err := h.turnConfig(config)
			runtime.ReadMemStats(&after)
			if !errors.Is(err, errTurnMCP) || !strings.Contains(err.Error(), test.want) {
				t.Fatalf("turnConfig = %v, want %v containing %q", err, errTurnMCP, test.want)
			}
			if n := after.TotalAlloc - before.TotalAlloc; n > test.maxBytes {
				t.Fatalf("turnConfig allocated %d bytes, want at most %d", n, test.maxBytes)
			}
		})
	}
}

// TestJSONMemberDeep: jsonMemberDeep finds a member as json.Unmarshal into a
// map[string]json.RawMessage does, on fixed and random inputs json.Unmarshal can read, and also
// past json.Unmarshal's depth limit.
func TestJSONMemberDeep(t *testing.T) {
	t.Parallel()
	// want is what json.Unmarshal finds: the member's value, compacted, whether it is there and
	// whether raw is a JSON object.
	want := func(raw string) (string, bool, bool) {
		var m map[string]json.RawMessage
		if json.Unmarshal([]byte(raw), &m) != nil || m == nil {
			return "", false, false
		}
		v, ok := m["mcp"]
		if !ok {
			return "", false, true
		}
		return string(compact(t, v)), true, true
	}
	check := func(raw string) {
		t.Helper()
		wantV, wantOK, wantObject := want(raw)
		v, ok, object := jsonMemberDeep([]byte(raw), "mcp")
		if object != wantObject {
			t.Errorf("jsonMemberDeep(%q) object = %v, want %v", raw, object, wantObject)
		}
		var gotV string
		if ok {
			gotV = string(compact(t, v))
			if !bytes.Equal(v, bytes.TrimSpace(v)) {
				t.Errorf("jsonMemberDeep(%q) = %q, with whitespace around it", raw, v)
			}
		}
		if ok != wantOK || gotV != wantV {
			t.Errorf("jsonMemberDeep(%q) = %q, %v; json.Unmarshal finds %q, %v", raw, gotV, ok, wantV, wantOK)
		}
	}
	for _, raw := range []string{
		``, ` `, `null`, `"mcp"`, `1`, `[{"mcp":1}]`, `{}`, ` { } `, `{"mcp":1}`, ` { "mcp" : [ 1 , 2 ] } `,
		`{"a":[1,{"b":null}],"mcp":"x"}`, `{"mcp":1,"mcp":2}`, `{"m\u0063p":true}`, `{"MCP":1}`,
		`{"mcp\u0000":1}`, `{"a":"]}\"","mcp":2}`, `{"a":{},"b":[],"mcp":{}}`, `{"mcp":[[[]]],"b":{"c":{}}}`,
		`{"mcp":[{"a":[]}]}`, "{\t\"mcp\"\n:\r1 }\n", `{"mcp":null}`, `{"mcp":"a\"b"}`, `{"mcp":"\ud800"}`,
		"{\"mcp\":\"\xff\"}", `{"mcp":-1.5e+3}`,
		`{`, `}`, `{"mcp":1`, `{"mcp":1}}`, `{"mcp":1} x`, `{"mcp":1}{}`, `{"mcp":}`, `{"mcp" 1}`,
		`{"mcp":1,}`, `{,"mcp":1}`, `{"mcp":[1,]}`, `{"mcp":[,1]}`, `{"mcp":[1 2]}`, `{"mcp":{"a" 1}}`,
		`{"mcp":{"a":1,}}`, `{"mcp":{1:2}}`, `{"mcp":[1}`, `{"mcp":{"a":1]}`, `{"mcp":tru}`,
		`{"mcp":truex}`, `{"mcp":01}`, `{"mcp":-}`, `{"mcp":1.}`, `{"mcp":1e}`, `{"mcp":"a\\"}`,
		`{"mcp":"a\q"}`, `{"mcp":"\u12"}`, "{\"mcp\":\"a\x01\"}", `{"mcp":"open}`, `{"mcp":nul}`,
		"{\f\"mcp\":1}", `{"mcp":[1]]}`, `{"mcp":{}}}`, `{"mcp":"a"` + "\x00" + `}`, "\ufeff{\"mcp\":1}",
	} {
		check(raw)
	}
	// Random strings of JSON tokens and their pieces.
	tokens := []string{
		`{`, `}`, `[`, `]`, `"mcp"`, `"a"`, `:`, `,`, `1`, ` `, "\n", `"`, `\`, `true`, `t`, `null`, `-`, `+`,
		`.`, `e`, `E`, `0`, `u`, `00a`, `/`, "\x01", "\xc3\xa9", `\u0061`,
	}
	rng := rand.New(rand.NewPCG(1, 2))
	for range 50000 {
		var b strings.Builder
		b.WriteString(`{`)
		for range rng.IntN(10) {
			b.WriteString(tokens[rng.IntN(len(tokens))])
		}
		check(b.String())
	}

	// Past json.Unmarshal's depth limit, 10000.
	deep := strings.Repeat("[", maxJSONDepth) + strings.Repeat("]", maxJSONDepth)
	for _, test := range []struct {
		raw, want  string
		ok, object bool
	}{
		{raw: `{"meta":` + deep + `,"mcp":{"servers":[]}}`, want: `{"servers":[]}`, ok: true, object: true},
		{raw: `{"mcp":1,"meta":{"a":` + deep + `}}`, want: `1`, ok: true, object: true},
		{raw: `{"meta":` + deep + `}`, object: true},
		{raw: deep},
		{raw: `{"meta":` + deep + `,"mcp":1` + `}x`},
		{raw: `{"meta":` + strings.Replace(deep, "]", "}", 1) + `,"mcp":1}`},
		{raw: `{"meta":` + deep[:len(deep)-1] + `,"mcp":1}`},
	} {
		var m map[string]json.RawMessage
		if json.Unmarshal([]byte(test.raw), &m) == nil {
			t.Fatal("json.Unmarshal reads a test input; it is not past its depth limit")
		}
		v, ok, object := jsonMemberDeep([]byte(test.raw), "mcp")
		if ok != test.ok || string(v) != test.want || object != test.object {
			t.Errorf("jsonMemberDeep(%.40s...) = %q, %v, %v; want %q, %v, %v", test.raw, v, ok, object, test.want, test.ok, test.object)
		}
	}
}

// TestJSONMemberDeepAllocs: reading a 4 MiB Config past json.Unmarshal's depth limit allocates
// for the nesting, not per value. Not parallel: AllocsPerRun counts every goroutine's.
func TestJSONMemberDeepAllocs(t *testing.T) {
	const size = 4 << 20
	values := strings.Repeat(`1,"s",{"a":null},`, (size-2*maxJSONDepth)/17)
	raw := []byte(`{"meta":` + strings.Repeat("[", maxJSONDepth) + values + `0` + strings.Repeat("]", maxJSONDepth) + `,"mcp":2}`)
	var v json.RawMessage
	var ok bool
	allocs := testing.AllocsPerRun(1, func() { v, ok, _ = jsonMemberDeep(raw, "mcp") })
	if !ok || string(v) != "2" {
		t.Fatalf("jsonMemberDeep = %q, %v; want 2, true", v, ok)
	}
	if allocs > 1000 {
		t.Fatalf("jsonMemberDeep made %.0f allocations, want at most 1000", allocs)
	}
}

// TestJSONNameIs: jsonNameIs compares a member name, escapes included, as json.Unmarshal decodes
// it, for ASCII names.
func TestJSONNameIs(t *testing.T) {
	t.Parallel()
	keys := []string{
		`""`, `"mcp"`, `"mc"`, `"mcpp"`, `"MCP"`, `"\u006dcp"`, `"m\u0063p"`, `"\u006D\u0063\u0070"`,
		`"\u004dcp"`, `"mc\u0070x"`, `"\u006dc"`, `"\u00e9"`, `"\ud800"`, `"\udc00cp"`, `"\ud83d\ude00"`,
		`"é"`, "\"\xff\"", "\"m\xffcp\"", `"a\"b"`, `"a\\b"`, `"a\/b"`, `"a/b"`, `"\b\f\n\r\t"`,
		`"\u0000"`, `"\u007f"`, `"\u0080"`, `"\u0061\u0022b"`,
	}
	names := []string{"mcp", "", "mc", "a\"b", "a\\b", "a/b", "\b\f\n\r\t", "\x00", "\x7f", "MCP"}
	for _, key := range keys {
		var decoded string
		if err := json.Unmarshal([]byte(key), &decoded); err != nil {
			t.Fatalf("test key %s is not a JSON string: %v", key, err)
		}
		for _, name := range names {
			if got, want := jsonNameIs([]byte(key), name), decoded == name; got != want {
				t.Errorf("jsonNameIs(%s, %q) = %v, want %v", key, name, got, want)
			}
		}
	}
}

// TestTurnConfigLargeIgnored: a 4 MiB Start.Config of members the harness ignores costs a turn a
// few allocations when TurnEnvAllowlist is unset, not a map entry per member, whether AllowTurnMCP
// is set or not. Not parallel: AllocsPerRun and MemStats count every goroutine's.
func TestTurnConfigLargeIgnored(t *testing.T) {
	const size = 4 << 20
	repeat := func(item string) []byte {
		b := []byte(`{`)
		for i := 0; len(b) < size; i++ {
			if i > 0 {
				b = append(b, ',')
			}
			b = append(b, strings.ReplaceAll(item, "%d", fmt.Sprint(i))...)
		}
		return append(b, '}')
	}
	for _, test := range []struct {
		name   string
		config []byte
	}{
		{name: "members", config: repeat(`"x%d":0`)},
		{name: "repeated member", config: repeat(`"x":0`)},
		{name: "escaped names", config: repeat(`"\u006d\u0063x%d":0`)},
		{name: "near mcp", config: repeat(`"m\u0063p%d":"mcp"`)},
		{name: "nested values", config: repeat(`"x%d":{"a":[1,"s",null,{"b":true}],"mcp":{}}`)},
	} {
		if !json.Valid(test.config) {
			t.Fatalf("%s: test input is not valid JSON", test.name)
		}
		for _, mcpOn := range []bool{false, true} {
			t.Run(fmt.Sprintf("%s/mcp=%t", test.name, mcpOn), func(t *testing.T) {
				var h *Harness
				if mcpOn {
					h = newMCPHarness(t, Config{})
				} else {
					h = newTestHarness(t, Config{})
				}
				var env []string
				var servers []mcpServer
				var err error
				allocs := testing.AllocsPerRun(1, func() { env, servers, err = h.turnConfig(test.config) })
				if err != nil || servers != nil || !slices.Equal(env, h.env) {
					t.Fatalf("turnConfig = %d vars, %v, %v; want h.env, no servers", len(env), servers, err)
				}
				if allocs > 100 {
					t.Fatalf("turnConfig made %.0f allocations, want at most 100", allocs)
				}
				var before, after runtime.MemStats
				runtime.ReadMemStats(&before)
				_, _, _ = h.turnConfig(test.config)
				runtime.ReadMemStats(&after)
				if n := after.TotalAlloc - before.TotalAlloc; n > 1<<20 {
					t.Fatalf("turnConfig allocated %d bytes, want at most 1 MiB", n)
				}
			})
		}
	}
}

// TestTurnMCPDeepConfig: a Start.Config nested past json.Unmarshal's depth limit is read for its
// "mcp" member like any other Config, and still refused by TurnEnvAllowlist, as nested too deeply
// to read rather than as not a JSON object.
func TestTurnMCPDeepConfig(t *testing.T) {
	t.Parallel()
	meta := `"meta":` + strings.Repeat("[", maxJSONDepth) + strings.Repeat("]", maxJSONDepth)
	valid := `"mcp":{"servers":[{"id":"github","url":"https://gw.example/mcp/github"}]}`
	for _, test := range []struct {
		name    string
		config  string
		mcpOff  bool
		turnEnv []string
		want    error  // nil when the turn runs
		wantMsg string // text the error ends with, if any
		wantMCP string // the server the turn gets, if any
	}{
		{name: "mcp", config: `{` + meta + `,` + valid + `}`, wantMCP: "github"},
		{name: "invalid mcp", config: `{` + meta + `,"mcp":{"servers":[]}}`, want: errTurnMCP},
		{name: "mcp off", config: `{` + meta + `,` + valid + `}`, mcpOff: true, want: errTurnMCPOff},
		{name: "no mcp", config: `{` + meta + `}`},
		{name: "no mcp off", config: `{` + meta + `}`, mcpOff: true},
		{name: "not json", config: `{` + meta + `,` + valid + `,}`},
		{
			name: "env on", config: `{` + meta + `}`, turnEnv: []string{"GIT_CONFIG_*"},
			want: errTurnEnv, wantMsg: ": Config is a JSON object nested too deeply to read",
		},
		{
			name: "env on not json", config: `{` + meta + `,}`, turnEnv: []string{"GIT_CONFIG_*"},
			want: errTurnEnv, wantMsg: ": Config is not a JSON object",
		},
		{name: "invalid mcp before env", config: `{` + meta + `,"mcp":{}}`, turnEnv: []string{"GIT_CONFIG_*"}, want: errTurnMCP},
	} {
		t.Run(test.name, func(t *testing.T) {
			t.Parallel()
			cfg := Config{TurnEnvAllowlist: test.turnEnv}
			var h *Harness
			if test.mcpOff {
				h = newTestHarness(t, cfg)
			} else {
				h = newMCPHarness(t, cfg)
			}
			setScenario(t, h, scenario{Fixture: "text_turn.jsonl"})
			s := startFor("uid", "e1", nil, "go")
			s.Config = []byte(test.config)
			err := h.Run(context.Background(), s, &recordingSink{t: t})
			got := starts(t, h)
			if test.want != nil {
				if !errors.Is(err, test.want) || !strings.HasSuffix(err.Error(), test.wantMsg) {
					t.Fatalf("Run = %v, want %v ending %q", err, test.want, test.wantMsg)
				}
				if len(got) != 0 {
					t.Fatalf("spawned %d processes", len(got))
				}
				return
			}
			if err != nil {
				t.Fatal(err)
			}
			if len(got) != 1 {
				t.Fatalf("spawned %d processes, want 1", len(got))
			}
			hasTool := slices.Contains(got[0].Args, "mcp__"+test.wantMCP)
			if (test.wantMCP != "") != hasTool || (test.wantMCP != "") != (mcpFlag(got[0].Args) != "") {
				t.Fatalf("args = %q, want MCP server %q", got[0].Args, test.wantMCP)
			}
		})
	}
}

// compact returns raw with its insignificant whitespace removed.
func compact(t *testing.T, raw json.RawMessage) []byte {
	t.Helper()
	var b bytes.Buffer
	if err := json.Compact(&b, raw); err != nil {
		t.Fatal(err)
	}
	return b.Bytes()
}

// compactRaw returns m with every value compacted, nil for a nil m.
func compactRaw(t *testing.T, m map[string]json.RawMessage) map[string]string {
	t.Helper()
	if m == nil {
		return nil
	}
	out := make(map[string]string, len(m))
	for k, v := range m {
		out[k] = string(compact(t, v))
	}
	return out
}

// TestTurnMCPReservedIDs: every id Claude Code 2.1.306 reserves as a server name is refused before
// claude starts, and the error does not name it. The ids are written out, not taken from
// claudeReservedIDs, so a name the check misses fails here.
func TestTurnMCPReservedIDs(t *testing.T) {
	t.Parallel()
	reserved := []string{
		// Compared as is.
		"ccr-email", "claude-code-remote", "claude-device", "claude-in-chrome", "computer-use",
		"constructor", "hearthbot", "prototype", "remote-browser", "remote-devices", "webagent",
		"widgets", "workspace",
		// Compared with Claude_Pages and Claude_Docs after lowercasing and dropping all but letters
		// and digits.
		"claude-pages", "claudepages", "claude-docs", "claudedocs", "c-l-a-u-d-e-p-a-g-e-s",
		"claude--docs",
	}
	for id := range claudeReservedIDs {
		if !slices.Contains(reserved, id) {
			t.Errorf("claudeReservedIDs has %q, which this test does not cover", id)
		}
	}
	for _, id := range reserved {
		t.Run(id, func(t *testing.T) {
			t.Parallel()
			if !dnsLabel(id) {
				t.Fatalf("reserved id %q is not a DNS-1123 label: nothing reaches the check", id)
			}
			h := newMCPHarness(t, Config{})
			setScenario(t, h, scenario{Fixture: "text_turn.jsonl"})
			s := startFor("uid", "e1", nil, "go")
			s.Config = mcpConfigJSON(t, id, "https://gw.example/mcp")
			err := h.Run(context.Background(), s, &recordingSink{t: t})
			if !errors.Is(err, errTurnMCP) || !strings.Contains(err.Error(), "id is a name Claude Code reserves") {
				t.Fatalf("Run = %v, want %v for a reserved id", err, errTurnMCP)
			}
			if strings.Contains(err.Error(), id) {
				t.Fatalf("error %q names the id", err)
			}
			if got := starts(t, h); len(got) != 0 {
				t.Fatalf("spawned %d processes", len(got))
			}
		})
	}
}

// TestLooseName: looseName lowercases and drops everything but a-z and 0-9, as Claude Code 2.1.306
// does before comparing a name with Claude_Pages and Claude_Docs, whose forms are the loose names.
func TestLooseName(t *testing.T) {
	t.Parallel()
	for in, want := range map[string]string{
		"Claude_Pages":    "claudepages",
		"Claude_Docs":     "claudedocs",
		"claude-pages":    "claudepages",
		"C.l a-u_D!e9":    "claude9",
		"":                "",
		"---":             "",
		"web-agent-01":    "webagent01",
		"ZZ-top_0-9-a-z.": "zztop09az",
	} {
		if got := looseName(in); got != want {
			t.Errorf("looseName(%q) = %q, want %q", in, got, want)
		}
	}
}

// TestTurnMCPAccepted: the boundary values WIRE-17 allows.
func TestTurnMCPAccepted(t *testing.T) {
	t.Parallel()
	many := make([]string, 0, 2*maxTurnMCPServers)
	for i := range maxTurnMCPServers {
		many = append(many, fmt.Sprintf("s%d", i), "https://gw.example/mcp")
	}
	long := "https://gw.example/" + strings.Repeat("x", maxTurnMCPURL-len("https://gw.example/"))
	for _, test := range []struct {
		name   string
		config []byte
		ids    []string
	}{
		{name: "32 servers", config: mcpConfigJSON(t, many...), ids: func() []string {
			var ids []string
			for i := 0; i < len(many); i += 2 {
				ids = append(ids, many[i])
			}
			return ids
		}()},
		{name: "32-byte id", config: mcpConfigJSON(t, strings.Repeat("a", 31)+"9", "https://gw.example/mcp"), ids: []string{strings.Repeat("a", 31) + "9"}},
		{name: "digits and hyphens", config: mcpConfigJSON(t, "0-a-1", "https://gw.example/mcp"), ids: []string{"0-a-1"}},
		// Only the exact reserved names are refused.
		{name: "near reserved ids", config: mcpConfigJSON(t, "webagent-1", "https://gw.example/mcp", "my-workspace", "https://gw.example/mcp"), ids: []string{"webagent-1", "my-workspace"}},
		// The names compared as is are not compared loosely, and a loose name matches only whole.
		{name: "loose forms of exact reserved ids", config: mcpConfigJSON(t, "web-agent", "https://gw.example/mcp", "work-space", "https://gw.example/mcp", "claudeinchrome", "https://gw.example/mcp"), ids: []string{"web-agent", "work-space", "claudeinchrome"}},
		{name: "near loose reserved ids", config: mcpConfigJSON(t, "claude-page", "https://gw.example/mcp", "claude-pages-1", "https://gw.example/mcp", "my-claude-docs", "https://gw.example/mcp", "claude", "https://gw.example/mcp"), ids: []string{"claude-page", "claude-pages-1", "my-claude-docs", "claude"}},
		{name: "braces without dollar", config: mcpConfigJSON(t, "a", "https://gw.example/mcp/{x}"), ids: []string{"a"}},
		{name: "1024-byte url", config: mcpConfigJSON(t, "a", long), ids: []string{"a"}},
		{name: "explicit port and empty port", config: mcpConfigJSON(t, "a", "https://gw.example:443/mcp", "b", "https://gw.example:/mcp", "c", "https://[::1]/mcp"), ids: []string{"a", "b", "c"}},
		{name: "port with leading zero", config: mcpConfigJSON(t, "a", "https://gw.example:0443/mcp", "b", "https://[2001:db8::1]:443/mcp"), ids: []string{"a", "b"}},
		{name: "reg-name characters", config: mcpConfigJSON(t, "a", "https://GW_x~1.example/mcp"), ids: []string{"a"}},
		// Only the host's escapes are refused.
		{name: "path escapes", config: mcpConfigJSON(t, "a", "https://gw.example/mcp/%41%2F%25%C3%A9%FF"), ids: []string{"a"}},
		{name: "last duplicate mcp member", config: []byte(`{"mcp":{"servers":[]},"mcp":{"servers":[{"id":"a","url":"https://gw.example/mcp"}]}}`), ids: []string{"a"}},
	} {
		t.Run(test.name, func(t *testing.T) {
			t.Parallel()
			h := newMCPHarness(t, Config{})
			setScenario(t, h, scenario{Fixture: "text_turn.jsonl"})
			s := startFor("uid", "e1", nil, "go")
			s.Config = test.config
			if err := h.Run(context.Background(), s, &recordingSink{t: t}); err != nil {
				t.Fatal(err)
			}
			args := starts(t, h)[0].Args
			i := slices.Index(args, "--allowedTools")
			var tools []string
			for _, id := range test.ids {
				tools = append(tools, "mcp__"+id)
			}
			if i < 0 || !slices.Equal(args[i+1:i+1+len(tools)], tools) || args[i+1+len(tools)] != "--strict-mcp-config" {
				t.Fatalf("args = %q, want --allowedTools %q then --strict-mcp-config", args, tools)
			}
		})
	}
}

// TestTurnMCPOff: without AllowTurnMCP a turn with an "mcp" member is refused with a fixed error
// before claude starts. TestTurnMCPAbsent covers every other Start.Config.
func TestTurnMCPOff(t *testing.T) {
	t.Parallel()
	valid := string(mcpConfigJSON(t, "github", "https://gw.example/mcp/github"))
	for _, test := range []struct {
		name    string
		turnEnv []string
		config  string
	}{
		{name: "mcp", config: valid},
		{name: "invalid mcp", config: `{"mcp":null}`},
		{name: "mcp with env on", turnEnv: []string{"GIT_CONFIG_*"}, config: valid},
		{name: "mcp before env refusal", turnEnv: []string{"GIT_CONFIG_*"}, config: `{"env":{"PATH":"/x"},"mcp":{}}`},
	} {
		t.Run(test.name, func(t *testing.T) {
			t.Parallel()
			h := newTestHarness(t, Config{TurnEnvAllowlist: test.turnEnv})
			setScenario(t, h, scenario{Fixture: "text_turn.jsonl"})
			s := startFor("uid", "e1", nil, "go")
			s.Config = []byte(test.config)
			err := h.Run(context.Background(), s, &recordingSink{t: t})
			if !errors.Is(err, errTurnMCPOff) || err.Error() != errTurnMCPOff.Error() {
				t.Fatalf("Run = %v, want %v", err, errTurnMCPOff)
			}
			if got := starts(t, h); len(got) != 0 {
				t.Fatalf("spawned %d processes", len(got))
			}
		})
	}
}

// TestTurnMCPAbsent: a Start.Config with no "mcp" member runs the turn as before, with
// AllowTurnMCP set or not. A Config that is not a JSON object has no "mcp" member: only
// TurnEnvAllowlist refuses it, as before.
func TestTurnMCPAbsent(t *testing.T) {
	t.Parallel()
	for _, test := range []struct {
		name    string
		turnEnv []string
		config  string
		envErr  bool // refused by the per-turn environment, as before
	}{
		{name: "empty", config: ``},
		{name: "null", config: `null`},
		{name: "string", config: `"x"`},
		{name: "number", config: `1`},
		{name: "array", config: `[{"mcp":{"servers":[]}}]`},
		{name: "not json", config: `not json`},
		{name: "truncated", config: `{"mcp":{"servers":[`},
		{name: "other member", config: `{"other":1}`},
		{name: "other case", config: `{"MCP":{"servers":[]}}`},
		{name: "env only", config: `{"env":{"PATH":"/x"}}`},
		{name: "null with env on", turnEnv: []string{"GIT_CONFIG_*"}, config: `null`, envErr: true},
		{name: "env with env on", turnEnv: []string{"GIT_CONFIG_*"}, config: `{"env":{"GIT_CONFIG_COUNT":"0"}}`},
	} {
		for _, mcpOn := range []bool{false, true} {
			t.Run(fmt.Sprintf("%s/mcp=%t", test.name, mcpOn), func(t *testing.T) {
				t.Parallel()
				cfg := Config{TurnEnvAllowlist: test.turnEnv}
				var h *Harness
				if mcpOn {
					h = newMCPHarness(t, cfg)
				} else {
					h = newTestHarness(t, cfg)
				}
				setScenario(t, h, scenario{Fixture: "text_turn.jsonl"})
				s := startFor("uid", "e1", nil, "go")
				s.Config = []byte(test.config)
				err := h.Run(context.Background(), s, &recordingSink{t: t})
				got := starts(t, h)
				if test.envErr {
					if !errors.Is(err, errTurnEnv) || !strings.Contains(err.Error(), "not a JSON object") {
						t.Fatalf("Run = %v, want %v", err, errTurnEnv)
					}
					if len(got) != 0 {
						t.Fatalf("spawned %d processes", len(got))
					}
					return
				}
				if err != nil {
					t.Fatal(err)
				}
				want := []string{
					"-p", "--output-format", "stream-json", "--verbose", "--include-partial-messages",
					"--permission-mode", "dontAsk", "--setting-sources", "user", "--strict-mcp-config",
					"--session-id", sessionID("uid", 0),
				}
				if len(got) != 1 || !slices.Equal(got[0].Args, want) {
					t.Fatalf("starts = %+v, want one with args %q", got, want)
				}
				if mcpOn {
					if left := dirEntries(t, h.mcpDir); len(left) != 0 {
						t.Fatalf("config files written for a turn without mcp: %q", left)
					}
				}
			})
		}
	}
}

// TestTurnMCPNotConnectedLog: each requested server that system/init does not report connected is
// logged with its status, and the turn goes on; the log holds no url or token.
func TestTurnMCPNotConnectedLog(t *testing.T) {
	t.Parallel()
	initWith := func(servers string) string {
		return `{"type":"system","subtype":"init","session_id":"{{SESSION_ID}}","model":"claude-test-model-1","mcp_servers":` + servers + `}`
	}
	for _, test := range []struct {
		name    string
		allow   bool
		servers string // system/init's mcp_servers
		want    []string
	}{
		{
			name:  "statuses",
			allow: true,
			servers: `[{"name":"github","status":"connected"},{"name":"docs","status":"failed"},` +
				`{"name":"slow","status":"pending"},{"name":"odd","status":"Bad\u001b[31m"},{"name":"extra","status":"failed"}]`,
			want: []string{"server=docs status=failed", "server=slow status=pending", "server=odd status=unknown", "server=wiki status=not_reported"},
		},
		{name: "malformed list", allow: true, servers: `"oops"`, want: []string{
			"server=github status=not_reported", "server=docs status=not_reported", "server=slow status=not_reported",
			"server=odd status=not_reported", "server=wiki status=not_reported",
		}},
		{name: "all connected", allow: true, servers: `[{"name":"github","status":"connected"},{"name":"docs","status":"connected"},` +
			`{"name":"slow","status":"connected"},{"name":"odd","status":"connected"},{"name":"wiki","status":"connected"}]`},
		{name: "no servers requested", servers: `[{"name":"docs","status":"failed"}]`},
	} {
		t.Run(test.name, func(t *testing.T) {
			t.Parallel()
			var h *Harness
			s := startFor("uid", "e1", nil, "go")
			if test.allow {
				h = newMCPHarness(t, Config{})
				s.Config = mcpConfigJSON(t, "github", "https://gw.example/github", "docs", "https://gw.example/docs",
					"slow", "https://gw.example/slow", "odd", "https://gw.example/odd", "wiki", "https://gw.example/wiki")
			} else {
				h = newTestHarness(t, Config{})
			}
			var logs bytes.Buffer
			h.logger = slog.New(slog.NewTextHandler(&logs, nil))
			setScenario(t, h, scenario{Lines: []string{initWith(test.servers), successLine}})
			if err := h.Run(context.Background(), s, &recordingSink{t: t}); err != nil {
				t.Fatal(err)
			}
			var got []string
			for line := range strings.Lines(logs.String()) {
				if !strings.Contains(line, `msg="claudecode: MCP server not connected"`) {
					continue
				}
				if !strings.Contains(line, "session_uid=uid") {
					t.Errorf("log line %q has no session", line)
				}
				_, rest, _ := strings.Cut(line, " server=")
				got = append(got, "server="+strings.TrimSpace(rest))
			}
			if !slices.Equal(got, test.want) {
				t.Fatalf("logged %q, want %q\n%s", got, test.want, logs.String())
			}
			if strings.Contains(logs.String(), "gw.example") || strings.Contains(logs.String(), mcpToken) {
				t.Fatalf("log carries a url or the token:\n%s", logs.String())
			}
		})
	}
}

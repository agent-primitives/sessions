package claudecode

import (
	"bufio"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"os/exec"
	"os/signal"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"syscall"
	"testing"
	"time"

	"github.com/agent-primitives/sessions/api"
)

// The test binary doubles as a fake claude: the harness runs it with "-p" first, which no go test
// invocation passes. The fake reads its scenario from fake-claude.json in its working directory,
// records what it saw in fake-claude-record.jsonl there, and replays stream-json lines with
// {{SESSION_ID}} replaced by the id from --session-id, else --resume. It never touches the network.

const (
	scenarioFile = "fake-claude.json"
	recordFile   = "fake-claude-record.jsonl"
)

func TestMain(m *testing.M) {
	if len(os.Args) > 1 && os.Args[1] == "-p" {
		os.Exit(fakeClaude(os.Args[1:]))
	}
	os.Exit(m.Run())
}

// scenario is one fake claude run.
type scenario struct {
	Fixture       string   `json:"fixture,omitempty"`        // absolute path of a testdata .jsonl file
	Lines         []string `json:"lines,omitempty"`          // lines emitted after Fixture
	Partial       string   `json:"partial,omitempty"`        // written last, without a newline
	Stderr        string   `json:"stderr,omitempty"`         // written to stderr first, with a newline
	Exit          int      `json:"exit,omitempty"`           // exit status when not blocking
	SelfSIGINT    bool     `json:"self_sigint,omitempty"`    // when not blocking: die of SIGINT unsent
	SelfSIGKILL   bool     `json:"self_sigkill,omitempty"`   // when not blocking: die of SIGKILL unsent
	CloseStdout   bool     `json:"close_stdout,omitempty"`   // after emitting, close stdout
	Block         bool     `json:"block,omitempty"`          // after emitting, wait for SIGINT
	OnInterrupt   string   `json:"on_interrupt,omitempty"`   // with Block: "ignore" keeps running; "die" dies of SIGINT, "sigkill"/"sigterm" of that
	InterruptExit int      `json:"interrupt_exit,omitempty"` // else exit with this (Claude Code 2.1.311: 0)
	Grandchild    bool     `json:"grandchild,omitempty"`     // leave a sleeping child holding stdout
	Detached      bool     `json:"detached,omitempty"`       // leave a sleeping child on /dev/null stdio
	Trickle       bool     `json:"trickle,omitempty"`        // leave a child writing a blank line every 20ms
	EnvValues     []string `json:"env_values,omitempty"`     // variables whose values the start record keeps
}

// record is one fake claude observation.
type record struct {
	Event string   `json:"event"` // start | blocking | interrupt | grandchild | detached | trickle
	Args  []string `json:"args,omitempty"`
	Env   []string `json:"env,omitempty"` // names only
	Stdin string   `json:"stdin,omitempty"`
	PID   int      `json:"pid,omitempty"`
	// Values holds the scenario's EnvValues variables that are set, with their values.
	Values map[string]string `json:"values,omitempty"`
	// MCPConfig and MCPMode are the content and permission bits of the file after --mcp-config, as
	// the fake read it while the turn ran; MCPConfig is "<missing>" when it could not.
	MCPConfig string `json:"mcp_config,omitempty"`
	MCPMode   uint32 `json:"mcp_mode,omitempty"`
}

func fakeClaude(args []string) int {
	sigs := make(chan os.Signal, 1)
	signal.Notify(sigs, os.Interrupt)

	var sc scenario
	b, err := os.ReadFile(scenarioFile)
	if err != nil {
		fmt.Fprintln(os.Stderr, "fake claude: no scenario:", err)
		return 97
	}
	if err := json.Unmarshal(b, &sc); err != nil {
		fmt.Fprintln(os.Stderr, "fake claude: bad scenario:", err)
		return 97
	}
	stdin, _ := io.ReadAll(os.Stdin)
	var env []string
	var values map[string]string
	for _, kv := range os.Environ() {
		name, v, _ := strings.Cut(kv, "=")
		env = append(env, name)
		if slices.Contains(sc.EnvValues, name) {
			if values == nil {
				values = make(map[string]string)
			}
			values[name] = v
		}
	}
	start := record{Event: "start", Args: args, Env: env, Values: values, Stdin: string(stdin)}
	if i := slices.Index(args, "--mcp-config"); i >= 0 && i+1 < len(args) {
		start.MCPConfig = "<missing>"
		if fi, err := os.Stat(args[i+1]); err == nil {
			start.MCPMode = uint32(fi.Mode().Perm())
		}
		if b, err := os.ReadFile(args[i+1]); err == nil {
			start.MCPConfig = string(b)
		}
	}
	writeRecord(start)
	if sc.Stderr != "" {
		fmt.Fprintln(os.Stderr, sc.Stderr)
	}

	// The session the turn runs under: --session-id names it, also when --resume names the session
	// a --fork-session copies. Claude Code 2.1.311 refuses --session-id with --resume unless
	// --fork-session is also given, and so does the fake.
	flags := make(map[string]string)
	for i, a := range args {
		if a == "--fork-session" {
			flags[a] = ""
		} else if (a == "--session-id" || a == "--resume") && i+1 < len(args) {
			flags[a] = args[i+1]
		}
	}
	_, resume := flags["--resume"]
	id, sessionID := flags["--session-id"]
	if _, fork := flags["--fork-session"]; resume && sessionID && !fork {
		fmt.Fprintln(os.Stderr, "Error: --session-id can only be used with --continue or --resume if --fork-session is also specified.")
		return 1
	}
	if !sessionID {
		id = flags["--resume"]
	}
	out := bufio.NewWriter(os.Stdout)
	emit := func(line string) {
		out.WriteString(strings.ReplaceAll(line, "{{SESSION_ID}}", id))
		out.WriteByte('\n')
	}
	if sc.Fixture != "" {
		f, err := os.ReadFile(sc.Fixture)
		if err != nil {
			fmt.Fprintln(os.Stderr, "fake claude: fixture:", err)
			return 97
		}
		for _, line := range strings.Split(strings.TrimRight(string(f), "\n"), "\n") {
			emit(line)
		}
	}
	for _, line := range sc.Lines {
		emit(line)
	}
	if sc.Partial != "" {
		out.WriteString(sc.Partial)
	}
	out.Flush()

	if sc.Grandchild {
		gc := exec.Command("sleep", "30")
		gc.Stdout = os.Stdout
		if err := gc.Start(); err != nil {
			return 97
		}
		writeRecord(record{Event: "grandchild", PID: gc.Process.Pid})
	}
	if sc.Trickle {
		gc := exec.Command("sh", "-c", "while :; do echo; sleep 0.02; done")
		gc.Stdout = os.Stdout
		if err := gc.Start(); err != nil {
			return 97
		}
		writeRecord(record{Event: "trickle", PID: gc.Process.Pid})
	}
	if sc.Detached {
		// exec.Command leaves Stdin, Stdout and Stderr nil: the child gets /dev/null for each and
		// stays in this process's group.
		gc := exec.Command("sleep", "60")
		if err := gc.Start(); err != nil {
			return 97
		}
		writeRecord(record{Event: "detached", PID: gc.Process.Pid})
	}
	if sc.CloseStdout {
		os.Stdout.Close()
	}
	if !sc.Block {
		if sc.SelfSIGINT {
			dieOf(syscall.SIGINT)
		}
		if sc.SelfSIGKILL {
			dieOf(syscall.SIGKILL)
		}
		return sc.Exit
	}
	writeRecord(record{Event: "blocking"})
	for range sigs {
		writeRecord(record{Event: "interrupt"})
		switch sc.OnInterrupt {
		case "ignore":
		case "die":
			dieOf(syscall.SIGINT)
		case "sigkill":
			dieOf(syscall.SIGKILL) // as if killed from outside, before the harness's kill
		case "sigterm":
			dieOf(syscall.SIGTERM)
		default:
			return sc.InterruptExit
		}
	}
	return 0
}

// dieOf restores sig's default action and sends it to this process, which ends it.
func dieOf(sig syscall.Signal) {
	signal.Reset(sig)
	p, _ := os.FindProcess(os.Getpid())
	_ = p.Signal(sig)
	time.Sleep(time.Minute)
	os.Exit(98) // not reached
}

func writeRecord(r record) {
	f, err := os.OpenFile(recordFile, os.O_APPEND|os.O_CREATE|os.O_WRONLY, 0o600)
	if err != nil {
		return
	}
	defer f.Close()
	b, _ := json.Marshal(r)
	f.Write(append(b, '\n'))
}

// newTestHarness returns a harness that runs the fake claude in a fresh WorkDir.
func newTestHarness(t *testing.T, cfg Config) *Harness {
	t.Helper()
	exe, err := os.Executable()
	if err != nil {
		t.Fatal(err)
	}
	if cfg.Binary == "" {
		cfg.Binary = exe
	}
	if cfg.WorkDir == "" {
		cfg.WorkDir = t.TempDir()
	}
	if cfg.PermissionMode == "" {
		cfg.PermissionMode = "dontAsk"
	}
	if cfg.InterruptGrace == 0 {
		cfg.InterruptGrace = 5 * time.Second
	}
	h, err := New(cfg)
	if err != nil {
		t.Fatal(err)
	}
	// Generous, so a loaded machine does not turn an exit into an interrupt; tests of the graces
	// shorten them.
	h.postResultGrace = 10 * time.Second
	h.drainGrace = 5 * time.Second
	return h
}

// setScenario writes the fake's scenario for the harness's next turn.
func setScenario(t *testing.T, h *Harness, sc scenario) {
	t.Helper()
	setScenarioIn(t, h.cfg.WorkDir, sc)
}

// setScenarioIn writes the fake's scenario for the next turn that runs in dir.
func setScenarioIn(t *testing.T, dir string, sc scenario) {
	t.Helper()
	if sc.Fixture != "" && !filepath.IsAbs(sc.Fixture) {
		abs, err := filepath.Abs(filepath.Join("testdata", sc.Fixture))
		if err != nil {
			t.Fatal(err)
		}
		sc.Fixture = abs
	}
	b, err := json.Marshal(sc)
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(dir, scenarioFile), b, 0o600); err != nil {
		t.Fatal(err)
	}
}

// records returns what the fake recorded so far, across turns.
func records(t *testing.T, h *Harness) []record {
	t.Helper()
	return recordsIn(t, h.cfg.WorkDir)
}

// recordsIn returns what the fake recorded so far in dir, across turns.
func recordsIn(t *testing.T, dir string) []record {
	t.Helper()
	b, err := os.ReadFile(filepath.Join(dir, recordFile))
	if errors.Is(err, os.ErrNotExist) {
		return nil
	}
	if err != nil {
		t.Fatal(err)
	}
	// The fake may be writing a record: the file exists before its first line is written, so parse
	// only complete lines. writeRecord writes each line and its newline in one write.
	var out []record
	for line := range strings.Lines(string(b)) {
		if !strings.HasSuffix(line, "\n") {
			break
		}
		var r record
		if err := json.Unmarshal([]byte(line), &r); err != nil {
			t.Fatalf("record %q: %v", line, err)
		}
		out = append(out, r)
	}
	return out
}

// starts returns the fake's start records: one per spawned process.
func starts(t *testing.T, h *Harness) []record {
	t.Helper()
	return startsIn(t, h.cfg.WorkDir)
}

// startsIn returns the fake's start records in dir: one per process spawned there.
func startsIn(t *testing.T, dir string) []record {
	t.Helper()
	var out []record
	for _, r := range recordsIn(t, dir) {
		if r.Event == "start" {
			out = append(out, r)
		}
	}
	return out
}

// waitRecord waits until the fake recorded event.
func waitRecord(t *testing.T, h *Harness, event string) {
	t.Helper()
	deadline := time.Now().Add(10 * time.Second)
	for time.Now().Before(deadline) {
		for _, r := range records(t, h) {
			if r.Event == event {
				return
			}
		}
		time.Sleep(10 * time.Millisecond)
	}
	t.Fatalf("fake claude never recorded %q", event)
}

// startFor builds a Start for one turn of session uid.
func startFor(uid, exec string, history []api.Event, texts ...string) *api.Start {
	var inputs []api.Message
	for _, s := range texts {
		inputs = append(inputs, *api.TextMessage("user", s))
	}
	return &api.Start{ExecutionID: exec, SessionUID: uid, History: history, Inputs: inputs}
}

// priorTurn is the History a later turn sees: the host journals each execution start.
func priorTurn(exec string) []api.Event {
	return []api.Event{{ExecutionID: exec, Kind: api.EventExecutionStart, ExecutionStart: &api.ExecutionStart{}}}
}

// recordingSink records what the harness emits. It fails the test on Model or ToolCall: the
// harness is unmediated and reports its tools.
type recordingSink struct {
	t *testing.T

	mu        sync.Mutex
	outputs   []string
	reports   []api.ToolResult
	usages    []api.Usage
	reportErr error
	outputErr error
	// reportDelay holds each Report, as a host that reads the harness stream slowly does.
	reportDelay time.Duration
}

func (s *recordingSink) Model(context.Context, api.ModelRequest) (api.ModelResponse, error) {
	s.t.Error("unmediated harness called sink.Model")
	return api.ModelResponse{}, errors.New("unexpected")
}

func (s *recordingSink) ToolCall(context.Context, api.ToolCall) (api.ToolResult, error) {
	s.t.Error("harness called sink.ToolCall; in-harness tools are reported")
	return api.ToolResult{}, errors.New("unexpected")
}

func (s *recordingSink) Output(_ context.Context, delta string) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.outputErr != nil {
		return s.outputErr
	}
	s.outputs = append(s.outputs, delta)
	return nil
}

func (s *recordingSink) Report(_ context.Context, tr api.ToolResult) error {
	time.Sleep(s.reportDelay)
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.reportErr != nil {
		return s.reportErr
	}
	s.reports = append(s.reports, tr)
	return nil
}

func (s *recordingSink) Usage(_ context.Context, u api.Usage) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.usages = append(s.usages, u)
	return nil
}

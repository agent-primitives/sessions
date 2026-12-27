//go:build unix

package claudecode

import (
	"encoding/json"
	"os"
	"syscall"
	"testing"
)

// TestTurnMCPConfigUmask: a turn's MCP config file is mode 0600 whatever the harness's umask, so
// claude, which runs as the same user, can read it. Not parallel: the umask is the process's, and
// parallel tests wait until this one returns.
func TestTurnMCPConfigUmask(t *testing.T) {
	h := newMCPHarness(t, Config{})
	servers := []mcpServer{{id: "github", url: "https://gw.example/mcp/github"}}
	for _, umask := range []int{0o777, 0o277, 0o022} {
		old := syscall.Umask(umask)
		path, err := h.writeMCPConfig(servers)
		syscall.Umask(old)
		if err != nil {
			t.Fatalf("umask %03o: writeMCPConfig = %v", umask, err)
		}
		fi, err := os.Stat(path)
		if err != nil {
			t.Fatal(err)
		}
		if mode := fi.Mode(); mode != 0o600 {
			t.Errorf("umask %03o: config file mode = %v, want -rw-------", umask, mode)
		}
		// The read runs as the user that wrote the file. As a non-root user it fails if the umask
		// cleared the owner read bit; root reads the file regardless, so on privileged runners the
		// mode assertion above catches the same mistake.
		b, err := os.ReadFile(path)
		if err != nil {
			t.Errorf("umask %03o: read config file: %v", umask, err)
		} else if !json.Valid(b) {
			t.Errorf("umask %03o: config file %q is not JSON", umask, b)
		}
		h.removeMCPConfig(path)
	}
	if left := dirEntries(t, h.mcpDir); len(left) != 0 {
		t.Fatalf("config files left: %q", left)
	}
}

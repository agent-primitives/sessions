package sqlitelog

import (
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func TestWindowsForkOwnerJournalPathRejectsSymlinkAlias(t *testing.T) {
	target := filepath.Join(t.TempDir(), "journal.db")
	if err := os.WriteFile(target, nil, 0o600); err != nil {
		t.Fatal(err)
	}
	alias := filepath.Join(t.TempDir(), "alias.db")
	if err := os.Symlink(target, alias); err != nil {
		t.Skipf("symlinks unavailable: %v", err)
	}
	if _, err := windowsForkOwnerJournalPath(alias); err == nil || !strings.Contains(err.Error(), "is not safe for fork ownership") {
		t.Fatalf("Windows symlink alias = %v, want refusal", err)
	}
}

func TestWindowsForkOwnerJournalPathAllowsCanonicalSpelling(t *testing.T) {
	path := filepath.Join(t.TempDir(), "journal.db")
	if err := os.WriteFile(path, nil, 0o600); err != nil {
		t.Fatal(err)
	}
	want, err := filepath.EvalSymlinks(path)
	if err != nil {
		t.Fatal(err)
	}
	got, err := windowsForkOwnerJournalPath(want)
	if err != nil {
		t.Fatal(err)
	}
	if got != want {
		t.Fatalf("canonical path = %q, want %q", got, want)
	}
}

func TestWindowsForkOwnerJournalPathRejectsCaseOnlySpelling(t *testing.T) {
	dir := filepath.Join("volume", "sessions")
	if sameJournalPathSpelling(filepath.Join(dir, "JOURNAL.db"), filepath.Join(dir, "journal.db")) {
		t.Fatal("case-only Windows spelling was accepted")
	}
}

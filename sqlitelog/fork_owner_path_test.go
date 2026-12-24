package sqlitelog

import (
	"io"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func TestCanonicalJournalPathExactNameWinsAcrossBatches(t *testing.T) {
	path := filepath.Join(t.TempDir(), "aaaaaaaaa.db")
	if err := os.WriteFile(path, nil, 0o600); err != nil {
		t.Fatal(err)
	}
	info, err := os.Stat(path)
	if err != nil {
		t.Fatal(err)
	}
	const letters = 9
	entries := make([]os.DirEntry, 0, 257)
	for mask := 1; mask <= 256; mask++ {
		name := []byte(strings.Repeat("a", letters) + ".db")
		for i := 0; i < letters; i++ {
			if mask&(1<<i) != 0 {
				name[i] = 'A'
			}
		}
		entries = append(entries, testDirEntry{name: string(name), info: info})
	}
	entries = append(entries, testDirEntry{name: filepath.Base(path), info: info})

	got, err := canonicalJournalEntry(&testDirReader{entries: entries}, path, filepath.Base(path), info)
	if err != nil {
		t.Fatal(err)
	}
	if got != filepath.Base(path) {
		t.Fatalf("canonical entry = %q, want exact entry %q", got, filepath.Base(path))
	}
}

type testDirReader struct {
	entries []os.DirEntry
	offset  int
}

func (r *testDirReader) ReadDir(n int) ([]os.DirEntry, error) {
	if r.offset == len(r.entries) {
		return nil, io.EOF
	}
	end := min(r.offset+n, len(r.entries))
	entries := r.entries[r.offset:end]
	r.offset = end
	return entries, nil
}

type testDirEntry struct {
	name string
	info os.FileInfo
}

func (e testDirEntry) Name() string               { return e.name }
func (e testDirEntry) IsDir() bool                { return e.info.IsDir() }
func (e testDirEntry) Type() os.FileMode          { return e.info.Mode().Type() }
func (e testDirEntry) Info() (os.FileInfo, error) { return e.info, nil }

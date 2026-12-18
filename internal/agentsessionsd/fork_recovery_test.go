package agentsessionsd

import (
	"context"
	"errors"
	"flag"
	"log/slog"
	"net/url"
	"path/filepath"
	"testing"
	"time"

	"github.com/agent-primitives/sessions/api"
	v1 "github.com/agent-primitives/sessions/api/genpb"
	"github.com/agent-primitives/sessions/client"
	"github.com/agent-primitives/sessions/harness/echoagent"
	"github.com/agent-primitives/sessions/placement"
	"github.com/agent-primitives/sessions/runtime/local"
	"github.com/agent-primitives/sessions/sqlitelog"
)

type stalledForkBackend struct {
	*local.Backend
	entered chan string
	proceed chan struct{}
}

func (b *stalledForkBackend) Fork(ctx context.Context, ref api.SnapshotRef, opts api.ForkOpts) (api.Incarnation, error) {
	select {
	case b.entered <- opts.ChildSessionUID:
	case <-ctx.Done():
		return api.Incarnation{}, ctx.Err()
	}
	select {
	case <-b.proceed:
		return b.Backend.Fork(ctx, ref, opts)
	case <-ctx.Done():
		return api.Incarnation{}, ctx.Err()
	}
}

type staticForkBackend struct{ backend *stalledForkBackend }

func (staticForkBackend) RegisterFlags(*flag.FlagSet)  {}
func (staticForkBackend) Harnesses() ([]string, error) { return []string{"stalled"}, nil }
func (b staticForkBackend) Backends(*slog.Logger) (map[string]placement.Backend, placement.Dialer, func(), error) {
	return map[string]placement.Backend{"stalled": b.backend}, nil, func() { _ = b.backend.Close() }, nil
}

func TestStartupRecoversAbandonedForkWithoutAbortingAnotherDaemon(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 15*time.Second)
	defer cancel()
	path := filepath.Join(t.TempDir(), "journal #1.db")
	uri := (&url.URL{Scheme: "file", Path: filepath.ToSlash(path)}).String()
	base := []string{"-journal", uri, "-addr", "127.0.0.1:0"}
	backend := &stalledForkBackend{Backend: local.New(echoagent.Harness{}), entered: make(chan string), proceed: make(chan struct{})}
	a, _ := runDaemon(t, append(base, "-model", "m"), WithHarnessBackends(staticForkBackend{backend}))
	parent, err := a.CreateSession(ctx, &v1.Session{Harness: "stalled"})
	if err != nil {
		t.Fatal(err)
	}
	parentUID := parent.GetMetadata().GetUid()
	type result struct {
		children []*v1.Session
		err      error
	}
	done := make(chan result, 1)
	go func() {
		children, err := a.Fork(ctx, parentUID, client.ForkOptions{})
		done <- result{children, err}
	}()
	var child string
	select {
	case child = <-backend.entered:
	case r := <-done:
		t.Fatalf("Fork before runtime call: %v", r.err)
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}

	// Leave a separate reservation behind by failing its tombstone write after runtime work
	// has stopped. Closing that Store makes the unfinished reservation safe to recover.
	abandoned, err := sqlitelog.Open(uri)
	if err != nil {
		t.Fatal(err)
	}
	const orphan = "abandoned-child"
	batch, err := abandoned.ReserveFork(ctx, []sqlitelog.SessionMeta{{UID: orphan, ParentUID: parentUID}})
	if err != nil {
		t.Fatal(err)
	}
	abortCtx, cancelAbort := context.WithCancel(ctx)
	cancelAbort()
	if err := abandoned.AbortFork(abortCtx, batch); !errors.Is(err, context.Canceled) {
		t.Fatalf("abandoning fork: got %v, want canceled tombstone write", err)
	}
	if err := abandoned.Close(); err != nil {
		t.Fatal(err)
	}
	// Use a different URI spelling for the same journal and lock namespace.
	b, _ := runDaemon(t, []string{"-journal", uri + "?cache=private", "-addr", "127.0.0.1:0"})
	view, err := sqlitelog.Open(uri)
	if err != nil {
		t.Fatal(err)
	}
	defer view.Close()
	if err := view.Session(child).CheckWritable(); err != nil {
		t.Errorf("second daemon tombstoned the first daemon's live fork: %v", err)
	}
	if logs, err := view.Session(orphan).Read(1); err != nil || len(logs) != 1 || logs[0].Event.Lifecycle == nil || logs[0].Event.Lifecycle.Kind != api.LifecycleDelete {
		t.Errorf("second daemon did not recover abandoned fork: %v, %v", logs, err)
	}

	close(backend.proceed)
	select {
	case r := <-done:
		if r.err != nil || len(r.children) != 1 || r.children[0].GetMetadata().GetUid() != child {
			t.Fatalf("first daemon did not publish its live fork: %+v", r)
		}
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	if got, err := b.GetSession(ctx, child); err != nil || got.GetParentUid() != parentUID {
		t.Errorf("second daemon cannot read the published child: %v, %v", got, err)
	}
}

// Package sessionjournal opens the journal used by the bundled Sessions servers.
package sessionjournal

import (
	"context"
	"fmt"

	"github.com/agent-primitives/sessions/sqlitelog"
)

// Open opens a server's journal and recovers abandoned forks before serving.
func Open(ctx context.Context, path, project string) (*sqlitelog.Store, error) {
	store, err := sqlitelog.Open(path, sqlitelog.WithDefaultProject(project))
	if err != nil {
		return nil, fmt.Errorf("open journal %s: %w", path, err)
	}
	if err := store.RecoverForks(ctx); err != nil {
		_ = store.Close()
		return nil, fmt.Errorf("recover unfinished forks: %w", err)
	}
	return store, nil
}

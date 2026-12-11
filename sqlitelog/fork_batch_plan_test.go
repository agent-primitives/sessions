package sqlitelog

import (
	"path/filepath"
	"strings"
	"testing"
)

func TestForkBatchQueriesSeekBatch(t *testing.T) {
	s := deletionStore(t, filepath.Join(t.TempDir(), "fork-plan.db"))
	for name, query := range map[string]string{
		"read":    forkBatchChildrenQuery,
		"publish": publishForkBatchQuery,
	} {
		t.Run(name, func(t *testing.T) {
			rows, err := s.db.Query("EXPLAIN QUERY PLAN "+query, "batch")
			if err != nil {
				t.Fatal(err)
			}
			defer rows.Close()
			var details []string
			for rows.Next() {
				var id, parent, unused int
				var detail string
				if err := rows.Scan(&id, &parent, &unused, &detail); err != nil {
					t.Fatal(err)
				}
				details = append(details, detail)
			}
			if err := rows.Err(); err != nil {
				t.Fatal(err)
			}
			plan := strings.Join(details, "; ")
			t.Log(plan)
			if !strings.Contains(plan, "SEARCH sessions") || !strings.Contains(plan, "(fork_batch=?)") || strings.Contains(plan, "TEMP B-TREE") {
				t.Errorf("must seek by batch without sorting: %s", plan)
			}
		})
	}
}

package placement

import (
	"testing"

	"github.com/agent-primitives/sessions/api"
	"github.com/agent-primitives/sessions/eventlog"
)

func TestFailedResumeSourceMatchesTypedJournalValues(t *testing.T) {
	log := eventlog.New()
	fence := log.NewFence()
	call := api.ToolCall{ID: "c", Tool: "read", Args: map[string]any{"count": int(3)}}
	events := []api.Event{
		{Kind: api.EventToolCall, ToolCall: &call},
		{Kind: api.EventLifecycle, Lifecycle: &api.Lifecycle{Kind: api.LifecycleSuspend,
			Snapshot: &api.SnapshotRef{Local: "s", ExternalURI: "snapshot"}}},
	}
	for _, event := range events {
		if _, err := log.Append(log.Head(), fence, event); err != nil {
			t.Fatal(err)
		}
	}
	records := log.Read(1)
	source, ok, err := failedResumeReconcileSource(eventlog.AsStore(log), records, "s", api.RuntimeCapabilities{MemorySnapshot: true})
	if err != nil {
		t.Fatal(err)
	}
	if !ok || !source.matches(records) {
		t.Fatal("typed JSON value disabled unchanged reconciliation evidence")
	}
	records[0].Event.ToolCall.Args["count"] = int(4)
	if source.matches(records) {
		t.Fatal("changed typed JSON value still matched reconciliation evidence")
	}
}

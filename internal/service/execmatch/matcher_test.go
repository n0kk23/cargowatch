package execmatch

import (
	"context"
	"testing"
	"time"

	"cargowatch/internal/audit"
	"cargowatch/internal/runtimeevent"
)

type matchStore struct {
	access          audit.AccessEvent
	candidates      []runtimeevent.ProcessEvent
	competing       bool
	processSearch   Search
	competingSearch Search
}

func (store *matchStore) FindAccessEvent(context.Context, string, string) (audit.AccessEvent, error) {
	return store.access, nil
}

func (store *matchStore) FindExecProcesses(_ context.Context, search Search) ([]runtimeevent.ProcessEvent, error) {
	store.processSearch = search
	return store.candidates, nil
}

func (store *matchStore) HasCompetingExec(_ context.Context, _ string, search Search) (bool, error) {
	store.competingSearch = search
	return store.competing, nil
}

func TestFindMarksCompetingRequestsAmbiguous(t *testing.T) {
	requestTime := time.Date(2026, 12, 3, 12, 0, 0, 0, time.UTC)
	processTime := requestTime.Add(time.Second)
	store := &matchStore{
		access: audit.AccessEvent{
			RequestedAt: requestTime,
			ObservedAt:  requestTime.Add(2 * time.Second),
			Stage:       "ResponseComplete",
			Outcome:     "accepted",
			Verb:        "create",
			Target:      &audit.Resource{Resource: "pods", Subresource: "exec", Namespace: "demo", Name: "app", UID: "pod-id"},
		},
		candidates: []runtimeevent.ProcessEvent{{OccurredAt: processTime, Container: "app", PodUID: "pod-id"}},
		competing:  true,
	}

	result, err := New(store).Find(t.Context(), "cluster", "request")
	if err != nil {
		t.Fatal(err)
	}
	if result.State != "ambiguous" || result.Reason != "overlapping_exec_requests" || len(result.Candidates) != 1 {
		t.Fatalf("unexpected result: %+v", result)
	}

	process := store.processSearch
	if process.ClusterID != "cluster" || process.Namespace != "demo" || process.Pod != "app" || process.PodUID != "pod-id" ||
		!process.From.Equal(requestTime.Add(-time.Second)) || !process.Through.Equal(requestTime.Add(3*time.Second)) {
		t.Fatalf("unexpected process search: %+v", process)
	}
	competing := store.competingSearch
	if competing.Container != "app" || !competing.From.Equal(processTime.Add(-10*time.Second)) ||
		!competing.Through.Equal(processTime.Add(time.Second)) {
		t.Fatalf("unexpected competing request search: %+v", competing)
	}
}

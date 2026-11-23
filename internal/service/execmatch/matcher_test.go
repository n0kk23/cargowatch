package execmatch

import (
	"context"
	"testing"
	"time"

	auditv1 "k8s.io/apiserver/pkg/apis/audit/v1"
	"sigs.k8s.io/randfill"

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
	filler := randfill.NewWithSeed(1)
	var access audit.AccessEvent
	var candidate runtimeevent.ProcessEvent
	filler.Fill(&access)
	filler.Fill(&candidate)

	access.RequestedAt = requestTime
	access.ObservedAt = requestTime.Add(2 * time.Second)
	access.Stage = auditv1.StageResponseComplete
	access.Outcome = audit.OutcomeAccepted
	access.Verb = "create"
	access.Target = &audit.Resource{Resource: "pods", Subresource: "exec", Namespace: "demo", Name: "app", UID: "pod-id"}
	access.ExecContainer = ""
	candidate.OccurredAt = processTime
	candidate.Container = "app"
	candidate.PodUID = "pod-id"
	store := &matchStore{
		access:     access,
		candidates: []runtimeevent.ProcessEvent{candidate},
		competing:  true,
	}

	result, err := New(store).Find(t.Context(), "cluster", "request")
	if err != nil {
		t.Fatal(err)
	}
	if result.State != StateAmbiguous || result.Reason != ReasonOverlappingExecRequests || len(result.Candidates) != 1 {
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

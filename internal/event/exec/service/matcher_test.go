package service

import (
	"context"
	"testing"
	"time"

	auditv1 "k8s.io/apiserver/pkg/apis/audit/v1"
	"sigs.k8s.io/randfill"

	"cargowatch/internal/event"
	"cargowatch/internal/event/audit"
	"cargowatch/internal/event/exec"
	"cargowatch/internal/event/flow"
	"cargowatch/internal/event/process"
)

type matchStore struct {
	access          audit.Event
	candidates      []process.Event
	competing       bool
	processSearch   exec.Search
	competingSearch exec.Search
	completedAfter  time.Time
}

func (store *matchStore) FindAccessEvent(context.Context, string, string, string) (audit.Event, error) {
	return store.access, nil
}

func (store *matchStore) FindExecProcesses(_ context.Context, search exec.Search) ([]process.Event, error) {
	store.processSearch = search
	return store.candidates, nil
}

func (*matchStore) FindProcessExits(context.Context, string, []process.Event) ([]process.Event, error) {
	return nil, nil
}

func (*matchStore) ListFlows(context.Context, flow.Query) ([]flow.Event, error) {
	return nil, nil
}

func (store *matchStore) HasCompetingExec(_ context.Context, _ string, search exec.Search, completedAfter time.Time) (bool, error) {
	store.competingSearch = search
	store.completedAfter = completedAfter
	return store.competing, nil
}

func TestFindMarksCompetingRequestsAmbiguous(t *testing.T) {
	requestTime := time.Date(2026, 12, 3, 12, 0, 0, 0, time.UTC)
	processTime := requestTime.Add(time.Second)
	filler := randfill.NewWithSeed(1)
	var access audit.Event
	var candidate process.Event
	filler.Fill(&access)
	filler.Fill(&candidate)

	access.RequestedAt = requestTime
	access.ObservedAt = requestTime.Add(2 * time.Second)
	access.Stage = auditv1.StageResponseComplete
	access.Outcome = audit.OutcomeAccepted
	access.Verb = "create"
	access.Target = &audit.Resource{
		Resource:    "pods",
		Subresource: "exec",
		Namespace:   "demo",
		Name:        "app",
		UID:         "pod-id",
	}
	access.ExecContainer = ""
	candidate.OccurredAt = processTime
	candidate.Container = "app"
	candidate.PodUID = "pod-id"
	store := &matchStore{
		access:     access,
		candidates: []process.Event{candidate},
		competing:  true,
	}

	result, err := New(store, 1, event.DefaultReadTimeout).Find(t.Context(), "cluster", "request", "")
	if err != nil {
		t.Fatal(err)
	}
	if result.State != exec.StateAmbiguous || result.Reason != exec.ReasonOverlappingExecRequests || len(result.Candidates) != 1 {
		t.Fatalf("unexpected result: %+v", result)
	}

	search := store.processSearch
	if search.ClusterID != "cluster" || search.Namespace != "demo" || search.Pod != "app" || search.PodUID != "pod-id" ||
		!search.From.Equal(requestTime.Add(-time.Second)) || !search.Through.Equal(requestTime.Add(3*time.Second)) {
		t.Fatalf("unexpected process search: %+v", search)
	}
	competing := store.competingSearch
	if competing.Container != "app" || !competing.From.Equal(processTime.Add(-10*time.Second)) ||
		!competing.Through.Equal(processTime.Add(time.Second)) || !store.completedAfter.Equal(processTime.Add(-time.Second)) {
		t.Fatalf("unexpected competing request search: %+v", competing)
	}
}

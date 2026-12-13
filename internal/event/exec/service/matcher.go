package service

import (
	"context"
	"time"

	auditv1 "k8s.io/apiserver/pkg/apis/audit/v1"

	"cargowatch/internal/event/audit"
	"cargowatch/internal/event/exec"
	"cargowatch/internal/event/process"
)

const (
	// startWindow bounds the elapsed seconds from an exec request to process start.
	startWindow = 10 * time.Second
	clockSkew   = time.Second
	// candidateLimit caps the number of process references in a result.
	candidateLimit = 10
)

type Store interface {
	FindAccessEvent(context.Context, string, string) (audit.Event, error)
	FindExecProcesses(context.Context, exec.Search) ([]process.Event, error)
	FindProcessExits(context.Context, string, []process.Event) ([]process.Event, error)
	HasCompetingExec(context.Context, string, exec.Search, time.Time) (bool, error)
}

type Matcher struct {
	store Store
}

func New(store Store) *Matcher {
	return &Matcher{store: store}
}

func (m *Matcher) Find(ctx context.Context, clusterID, auditID string) (exec.Result, error) {
	ctx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()

	event, err := m.store.FindAccessEvent(ctx, clusterID, auditID)
	if err != nil {
		return exec.Result{}, err
	}

	event.ClusterID, event.AuditID = clusterID, auditID
	result, err := m.match(ctx, event, false)
	if err != nil {
		return exec.Result{}, err
	}

	result.Exits = []process.Event{}
	if len(result.Candidates) > 0 {
		exits, err := m.store.FindProcessExits(ctx, clusterID, result.Candidates)
		if err != nil {
			return exec.Result{}, err
		}
		if len(exits) > 0 {
			result.Exits = exits
		}
	}
	return result, nil
}

func execTarget(event audit.Event) *audit.Resource {
	target := event.Target
	if target == nil || target.Group != "" || target.Resource != "pods" || target.Subresource != "exec" ||
		event.Outcome != audit.OutcomeAccepted ||
		(event.Verb != "get" && event.Verb != "create") ||
		target.Namespace == "" || target.Name == "" {
		return nil
	}
	return target
}

func (m *Matcher) match(ctx context.Context, event audit.Event, sequence bool) (exec.Result, error) {
	result := exec.Result{
		ClusterID:  event.ClusterID,
		AuditID:    event.AuditID,
		Audit:      event,
		Candidates: []process.Event{},
	}
	target := execTarget(event)
	if target == nil {
		result.State = exec.StateNotApplicable
		result.Reason = exec.ReasonNotSuccessfulPodExec
		return result, nil
	}

	search := exec.Search{
		ClusterID: event.ClusterID,
		Namespace: target.Namespace,
		Pod:       target.Name,
		PodUID:    target.UID,
		Container: event.ExecContainer,
		From:      event.RequestedAt.Add(-clockSkew),
		Through:   event.RequestedAt.Add(startWindow),
		Limit:     candidateLimit + 1,
		Sequence:  sequence,
	}
	if sequence {
		search.From = event.RequestedAt
	}
	observedThrough := event.ObservedAt.Add(clockSkew)
	if event.Stage == auditv1.StageResponseComplete && !event.ObservedAt.Before(event.RequestedAt) &&
		observedThrough.Before(search.Through) {
		search.Through = observedThrough
	}
	result.Window = &exec.SearchWindow{From: search.From, Through: search.Through}

	candidates, err := m.store.FindExecProcesses(ctx, search)
	if err != nil {
		return exec.Result{}, err
	}
	switch len(candidates) {
	case 0:
		result.State = exec.StateNoMatch
		result.Reason = exec.ReasonNoProcessInWindow
		return result, nil
	case 1:
		result.Candidates = candidates
	default:
		result.State = exec.StateAmbiguous
		result.Reason = exec.ReasonMultipleProcessesInWindow
		result.Truncated = len(candidates) > candidateLimit
		result.Candidates = candidates[:min(len(candidates), candidateLimit)]
		return result, nil
	}

	// The switch returns unless there is exactly one candidate.
	candidate := candidates[0]
	search.From = candidate.OccurredAt.Add(-startWindow)
	search.Through = candidate.OccurredAt.Add(clockSkew)
	if sequence {
		search.Through = candidate.OccurredAt
		search.Container = candidate.Container
		search.PodUID = candidate.PodUID
	} else {
		if candidate.Container != "" {
			search.Container = candidate.Container
		}
		if candidate.PodUID != "" {
			search.PodUID = candidate.PodUID
		}
	}

	competing, err := m.store.HasCompetingExec(ctx, event.AuditID, search, candidate.OccurredAt.Add(-clockSkew))
	if err != nil {
		return exec.Result{}, err
	}
	if competing {
		result.State = exec.StateAmbiguous
		result.Reason = exec.ReasonOverlappingExecRequests
		return result, nil
	}

	result.State = exec.StatePossible
	result.Reason = exec.ReasonSingleProcessInWindow
	return result, nil
}

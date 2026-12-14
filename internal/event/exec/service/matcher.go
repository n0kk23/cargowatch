package service

import (
	"context"
	"time"

	auditv1 "k8s.io/apiserver/pkg/apis/audit/v1"

	"cargowatch/internal/event"
	"cargowatch/internal/event/audit"
	"cargowatch/internal/event/exec"
	"cargowatch/internal/event/flow"
	"cargowatch/internal/event/process"
)

const (
	// startWindow bounds the elapsed seconds from an exec request to process start.
	startWindow = 10 * time.Second
	clockSkew   = time.Second
	// candidateLimit caps the number of process references in a result.
	candidateLimit = 10
)

type processStore interface {
	FindExecProcesses(context.Context, exec.Search) ([]process.Event, error)
	HasCompetingExec(context.Context, string, exec.Search, time.Time) (bool, error)
}

type Store interface {
	processStore
	FindAccessEvent(context.Context, string, string, string) (audit.Event, error)
	FindProcessExits(context.Context, string, []process.Event) ([]process.Event, error)
	ListFlows(context.Context, flow.Query) ([]flow.Event, error)
}

type Matcher struct {
	store            Store
	networkFlowLimit int
	timeout          time.Duration
}

func New(store Store, networkFlowLimit int, timeout time.Duration) *Matcher {
	return &Matcher{store: store, networkFlowLimit: networkFlowLimit, timeout: timeout}
}

func (m *Matcher) Find(ctx context.Context, clusterID, auditID, namespace string) (exec.Result, error) {
	ctx, cancel := context.WithTimeout(ctx, m.timeout)
	defer cancel()

	access, err := m.store.FindAccessEvent(ctx, clusterID, auditID, namespace)
	if err != nil {
		return exec.Result{}, err
	}

	access.ClusterID, access.AuditID = clusterID, auditID
	result, err := match(ctx, m.store, access, false)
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

	// Flows describe Pod traffic around the request even when no process was observed.
	if result.Window != nil {
		flows, err := m.store.ListFlows(ctx, flow.Query{
			ClusterID:       clusterID,
			Namespace:       access.Target.Namespace,
			WithinNamespace: namespace != "",
			Pod:             access.Target.Name,
			From:            &result.Window.From,
			Through:         &result.Window.Through,
			Limit:           m.networkFlowLimit + 1,
		})
		if err != nil {
			return exec.Result{}, err
		}
		page := event.PageFrom(flows, m.networkFlowLimit, flow.Event.CursorKey)
		result.Network = &exec.NetworkContext{Flows: page.Items, Truncated: page.Next != nil}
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

func match(ctx context.Context, store processStore, event audit.Event, sequence bool) (exec.Result, error) {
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

	candidates, err := store.FindExecProcesses(ctx, search)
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

	competing, err := store.HasCompetingExec(ctx, event.AuditID, search, candidate.OccurredAt.Add(-clockSkew))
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

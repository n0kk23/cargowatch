package execmatch

import (
	"context"
	"errors"
	"time"

	auditv1 "k8s.io/apiserver/pkg/apis/audit/v1"

	"cargowatch/internal/audit"
	"cargowatch/internal/runtimeevent"
)

const (
	startWindow    = 10 * time.Second
	clockSkew      = time.Second
	candidateLimit = 10
)

var ErrEventNotFound = errors.New("audit event not found")

type Search struct {
	ClusterID string
	Namespace string
	Pod       string
	PodUID    string
	Container string
	From      time.Time
	Through   time.Time
	Limit     uint64
}

type Store interface {
	FindAccessEvent(context.Context, string, string) (audit.AccessEvent, error)
	FindExecProcesses(context.Context, Search) ([]runtimeevent.ProcessEvent, error)
	HasCompetingExec(context.Context, string, Search) (bool, error)
}

type Matcher struct {
	store Store
}

func New(store Store) *Matcher {
	return &Matcher{store: store}
}

func (m *Matcher) Find(ctx context.Context, clusterID, auditID string) (Result, error) {
	ctx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()

	event, err := m.store.FindAccessEvent(ctx, clusterID, auditID)
	if err != nil {
		return Result{}, err
	}

	result := Result{ClusterID: clusterID, AuditID: auditID, Candidates: []runtimeevent.ProcessEvent{}}
	target := event.Target
	if target == nil || target.Group != "" || target.Resource != "pods" || target.Subresource != "exec" ||
		event.Outcome != audit.OutcomeAccepted ||
		(event.Verb != "get" && event.Verb != "create") ||
		target.Namespace == "" || target.Name == "" {
		result.State = StateNotApplicable
		result.Reason = ReasonNotSuccessfulPodExec
		return result, nil
	}

	search := Search{
		ClusterID: clusterID,
		Namespace: target.Namespace,
		Pod:       target.Name,
		PodUID:    target.UID,
		Container: event.ExecContainer,
		From:      event.RequestedAt.Add(-clockSkew),
		Through:   event.RequestedAt.Add(startWindow),
		Limit:     candidateLimit + 1,
	}
	observedThrough := event.ObservedAt.Add(clockSkew)
	if event.Stage == auditv1.StageResponseComplete && !event.ObservedAt.Before(event.RequestedAt) &&
		observedThrough.Before(search.Through) {
		search.Through = observedThrough
	}

	candidates, err := m.store.FindExecProcesses(ctx, search)
	if err != nil {
		return Result{}, err
	}
	switch len(candidates) {
	case 0:
		result.State = StateNoMatch
		result.Reason = ReasonNoProcessInWindow
		return result, nil
	case 1:
		result.Candidates = candidates
	default:
		result.State = StateAmbiguous
		result.Reason = ReasonMultipleProcessesInWindow
		result.Truncated = len(candidates) > candidateLimit
		result.Candidates = candidates[:min(len(candidates), candidateLimit)]
		return result, nil
	}

	process := candidates[0]
	search.From = process.OccurredAt.Add(-startWindow)
	search.Through = process.OccurredAt.Add(clockSkew)
	if process.Container != "" {
		search.Container = process.Container
	}
	if process.PodUID != "" {
		search.PodUID = process.PodUID
	}

	competing, err := m.store.HasCompetingExec(ctx, auditID, search)
	if err != nil {
		return Result{}, err
	}
	if competing {
		result.State = StateAmbiguous
		result.Reason = ReasonOverlappingExecRequests
		return result, nil
	}

	result.State = StatePossible
	result.Reason = ReasonSingleProcessInWindow
	return result, nil
}

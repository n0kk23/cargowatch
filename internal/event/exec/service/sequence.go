package service

import (
	"context"

	auditv1 "k8s.io/apiserver/pkg/apis/audit/v1"

	"cargowatch/internal/event/audit"
	"cargowatch/internal/event/exec"
	"cargowatch/internal/event/process"
)

type SequenceStore interface {
	Store
	FindSequenceAudits(context.Context, exec.Search) ([]audit.Event, error)
}

type SequenceMatcher struct {
	matcher *Matcher
	store   SequenceStore
}

func NewSequenceMatcher(store SequenceStore) *SequenceMatcher {
	return &SequenceMatcher{matcher: New(store), store: store}
}

func (m *SequenceMatcher) MatchSequences(ctx context.Context, clusterID string, audits []audit.Event, processes []process.Event) ([]exec.Sequence, error) {
	searches := make(map[exec.Search]struct{})
	for _, event := range audits {
		target := execTarget(event)
		if target == nil || event.Stage != auditv1.StageResponseComplete {
			continue
		}

		// A late request can also change the confidence of an earlier alert.
		searches[exec.Search{
			ClusterID: clusterID,
			Namespace: target.Namespace,
			Pod:       target.Name,
			From:      event.RequestedAt.Add(-startWindow),
			Through:   event.RequestedAt.Add(startWindow),
		}] = struct{}{}
	}
	for _, event := range processes {
		if event.Type != process.Exec || event.Namespace == "" || event.Pod == "" {
			continue
		}

		searches[exec.Search{
			ClusterID: clusterID,
			Namespace: event.Namespace,
			Pod:       event.Pod,
			From:      event.OccurredAt.Add(-startWindow),
			Through:   event.OccurredAt,
		}] = struct{}{}
	}

	checked := make(map[audit.Key]struct{})
	var sequences []exec.Sequence
	for search := range searches {
		events, err := m.store.FindSequenceAudits(ctx, search)
		if err != nil {
			return nil, err
		}
		for _, event := range events {
			event.ClusterID = clusterID
			key := event.CursorKey()
			if _, seen := checked[key]; seen {
				continue
			}
			checked[key] = struct{}{}

			result, err := m.matcher.match(ctx, event, true)
			if err != nil {
				return nil, err
			}
			if len(result.Candidates) == 0 {
				continue
			}
			keys := make([]process.Key, 0, len(result.Candidates))
			for _, candidate := range result.Candidates {
				keys = append(keys, candidate.CursorKey())
			}
			sequences = append(sequences, exec.Sequence{
				AuditKey:    key,
				State:       result.State,
				Reason:      result.Reason,
				ProcessKeys: keys,
				Truncated:   result.Truncated,
			})
		}
	}
	return sequences, nil
}

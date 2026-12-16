package service

import (
	"cmp"
	"context"
	"slices"

	auditv1 "k8s.io/apiserver/pkg/apis/audit/v1"

	"cargowatch/internal/event/audit"
	"cargowatch/internal/event/exec"
	"cargowatch/internal/event/process"
)

type SequenceStore interface {
	ReserveStateVersion(context.Context) (uint64, error)
	FindSequenceAudits(context.Context, string, []exec.Search, *audit.Key, uint64) ([]audit.Event, error)
	FindSequenceProcesses(context.Context, string, []exec.Search, uint64) ([][]process.Event, error)
	FindCompetingSequenceExecs(context.Context, string, []exec.SequenceCompetition) ([]bool, error)
}

type SequenceMatcher struct {
	store     SequenceStore
	querySize int
}

// querySize bounds the number of windows per query and the size of each audit page.
func NewSequenceMatcher(store SequenceStore, querySize int) *SequenceMatcher {
	return &SequenceMatcher{store: store, querySize: querySize}
}

func (m *SequenceMatcher) MatchSequences(ctx context.Context, clusterID string, audits []audit.Event, processes []process.Event) (exec.SequenceMatches, error) {
	windows := sequenceWindows(audits, processes)
	if len(windows) == 0 {
		return exec.SequenceMatches{}, nil
	}

	// Reserve before reading so a delayed result cannot overwrite one whose
	// inputs include events committed in the meantime by another replica.
	version, err := m.store.ReserveStateVersion(ctx)
	if err != nil {
		return exec.SequenceMatches{}, err
	}

	var sequences []exec.Sequence
	for group := range slices.Chunk(windows, m.querySize) {
		var after *audit.Key
		for {
			events, err := m.store.FindSequenceAudits(ctx, clusterID, group, after, uint64(m.querySize)+1)
			if err != nil {
				return exec.SequenceMatches{}, err
			}
			hasMore := len(events) > m.querySize
			events = events[:min(len(events), m.querySize)]
			matches, err := m.matchPage(ctx, clusterID, events)
			if err != nil {
				return exec.SequenceMatches{}, err
			}
			sequences = append(sequences, matches...)
			if !hasMore {
				break
			}
			last := events[len(events)-1].CursorKey()
			after = &last
		}
	}
	return exec.SequenceMatches{Sequences: sequences, Version: version}, nil
}

func sequenceWindows(audits []audit.Event, processes []process.Event) []exec.Search {
	windows := make([]exec.Search, 0, len(audits)+len(processes))
	for _, event := range audits {
		target := execTarget(event)
		if target == nil || event.Stage != auditv1.StageResponseComplete {
			continue
		}

		// A late request can change the confidence of an earlier alert.
		windows = append(windows, exec.Search{
			Namespace: target.Namespace,
			Pod:       target.Name,
			From:      event.RequestedAt.Add(-startWindow),
			Through:   event.RequestedAt.Add(startWindow),
		})
	}
	for _, event := range processes {
		if event.Type != process.Exec || event.Namespace == "" || event.Pod == "" {
			continue
		}

		windows = append(windows, exec.Search{
			Namespace: event.Namespace,
			Pod:       event.Pod,
			From:      event.OccurredAt.Add(-startWindow),
			Through:   event.OccurredAt,
		})
	}

	slices.SortFunc(windows, func(a, b exec.Search) int {
		return cmp.Or(cmp.Compare(a.Namespace, b.Namespace), cmp.Compare(a.Pod, b.Pod), a.From.Compare(b.From))
	})
	merged := windows[:0]
	for _, window := range windows {
		if len(merged) > 0 {
			last := &merged[len(merged)-1]
			if last.Namespace == window.Namespace && last.Pod == window.Pod && window.From.UnixMicro() <= last.Through.UnixMicro() {
				if window.Through.After(last.Through) {
					last.Through = window.Through
				}
				continue
			}
		}
		merged = append(merged, window)
	}
	// Keep nearby timestamps in the same query to narrow primary-key scans.
	slices.SortStableFunc(merged, func(a, b exec.Search) int { return a.From.Compare(b.From) })
	return merged
}

func (m *SequenceMatcher) matchPage(ctx context.Context, clusterID string, events []audit.Event) ([]exec.Sequence, error) {
	searches := make([]exec.Search, 0, len(events))
	audits := make([]audit.Event, 0, len(events))
	for _, event := range events {
		if target := execTarget(event); target != nil {
			// An automatic alert requires the process to follow the audit request.
			searches = append(searches, processSearch(event, target, event.RequestedAt))
			audits = append(audits, event)
		}
	}
	if len(searches) == 0 {
		return nil, nil
	}
	groups, err := m.store.FindSequenceProcesses(ctx, clusterID, searches, candidateLimit+1)
	if err != nil {
		return nil, err
	}

	var sequences []exec.Sequence
	var competitions []exec.SequenceCompetition
	var singleCandidates []int
	for i, candidates := range groups {
		if len(candidates) == 0 {
			continue
		}
		event := audits[i]
		event.ClusterID = clusterID
		sequence := exec.Sequence{
			AuditKey:    event.CursorKey(),
			Namespace:   searches[i].Namespace,
			State:       exec.StatePossible,
			Reason:      exec.ReasonSingleProcessInWindow,
			ProcessKeys: make([]process.Key, 0, min(len(candidates), candidateLimit)),
			Truncated:   len(candidates) > candidateLimit,
		}
		for _, candidate := range candidates[:min(len(candidates), candidateLimit)] {
			sequence.ProcessKeys = append(sequence.ProcessKeys, candidate.CursorKey())
		}
		if len(candidates) == 1 {
			candidate := candidates[0]
			search := searches[i]
			search.From = candidate.OccurredAt.Add(-startWindow)
			search.Through = candidate.OccurredAt
			search.Container = candidate.Container
			search.PodUID = candidate.PodUID
			competitions = append(competitions, exec.SequenceCompetition{
				AuditID:        event.AuditID,
				Search:         search,
				CompletedAfter: candidate.OccurredAt.Add(-clockSkew),
			})
			singleCandidates = append(singleCandidates, len(sequences))
		} else {
			sequence.State = exec.StateAmbiguous
			sequence.Reason = exec.ReasonMultipleProcessesInWindow
		}
		sequences = append(sequences, sequence)
	}
	if len(competitions) == 0 {
		return sequences, nil
	}

	competing, err := m.store.FindCompetingSequenceExecs(ctx, clusterID, competitions)
	if err != nil {
		return nil, err
	}
	for i, found := range competing {
		if found {
			sequence := &sequences[singleCandidates[i]]
			sequence.State = exec.StateAmbiguous
			sequence.Reason = exec.ReasonOverlappingExecRequests
		}
	}
	return sequences, nil
}

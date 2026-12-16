package eventstore

import (
	"context"
	"errors"
	"math"
	"time"

	"cargowatch/internal/event/audit"
	"cargowatch/internal/event/exec"
	"cargowatch/internal/event/process"
	"cargowatch/internal/eventstore/queries"
)

func (db *ClickHouse) FindSequenceAudits(ctx context.Context, clusterID string, windows []exec.Search, after *audit.Key, limit uint64) ([]audit.Event, error) {
	batch := sequenceWindows(windows)
	args := queries.FindSequenceAuditsParams{
		ArgCluster:    clusterID,
		ArgNamespaces: batch.namespaces,
		ArgPods:       batch.pods,
		ArgStarts:     batch.starts,
		ArgEnds:       batch.ends,
		ArgLimit:      limit,
		ArgAfterUs:    math.MinInt64,
	}
	if after != nil {
		args.ArgHasCursor = true
		args.ArgAfterUs = after.RequestedUS
		args.ArgAfterID = after.AuditID
	}

	payloads, err := db.queries.FindSequenceAudits(ctx, args)
	if err != nil {
		return nil, err
	}
	return decodeAuditEvents(payloads)
}

func (db *ClickHouse) FindSequenceProcesses(ctx context.Context, clusterID string, searches []exec.Search, limit uint64) ([][]process.Event, error) {
	batch := sequenceWindows(searches)
	rows, err := db.queries.FindSequenceProcesses(ctx, queries.FindSequenceProcessesParams{
		ArgCluster:    clusterID,
		ArgNamespaces: batch.namespaces,
		ArgPods:       batch.pods,
		ArgUids:       batch.uids,
		ArgContainers: batch.containers,
		ArgStarts:     batch.starts,
		ArgEnds:       batch.ends,
		ArgLimit:      limit,
	})
	if err != nil {
		return nil, err
	}

	groups := make([][]process.Event, len(searches))
	for _, row := range rows {
		if row.WindowIndex == nil || *row.WindowIndex == 0 || int(*row.WindowIndex) > len(groups) {
			return nil, errors.New("invalid process correlation window index")
		}
		event := process.Event{
			ClusterID:  clusterID,
			OccurredAt: time.UnixMicro(row.OccurredUs).UTC(),
			Node:       row.Node,
			ExecID:     row.ExecID,
			PodUID:     row.PodUid,
			Container:  row.Container,
			Type:       process.Exec,
		}
		i := *row.WindowIndex - 1
		groups[i] = append(groups[i], event)
	}
	return groups, nil
}

func (db *ClickHouse) FindCompetingSequenceExecs(ctx context.Context, clusterID string, competitions []exec.SequenceCompetition) ([]bool, error) {
	batch := newSequenceWindowArgs(len(competitions))
	auditIDs := make([]string, 0, len(competitions))
	completedAfter := make([]int64, 0, len(competitions))
	for _, competition := range competitions {
		batch.add(competition.Search)
		auditIDs = append(auditIDs, competition.AuditID)
		completedAfter = append(completedAfter, competition.CompletedAfter.UnixMicro())
	}

	rows, err := db.queries.FindCompetingSequenceExecs(ctx, queries.FindCompetingSequenceExecsParams{
		ArgCluster:        clusterID,
		ArgAuditIds:       auditIDs,
		ArgNamespaces:     batch.namespaces,
		ArgPods:           batch.pods,
		ArgUids:           batch.uids,
		ArgContainers:     batch.containers,
		ArgStarts:         batch.starts,
		ArgEnds:           batch.ends,
		ArgCompletedAfter: completedAfter,
	})
	if err != nil {
		return nil, err
	}

	found := make([]bool, len(competitions))
	for _, windowIndex := range rows {
		if windowIndex == nil || *windowIndex == 0 || int(*windowIndex) > len(found) {
			return nil, errors.New("invalid competing exec window index")
		}
		found[*windowIndex-1] = true
	}
	return found, nil
}

// ClickHouse uses the same one-based index across all the window parameter arrays.
type sequenceWindowArgs struct {
	namespaces []string
	pods       []string
	uids       []string
	containers []string
	starts     []int64
	ends       []int64
}

func newSequenceWindowArgs(size int) sequenceWindowArgs {
	return sequenceWindowArgs{
		namespaces: make([]string, 0, size),
		pods:       make([]string, 0, size),
		uids:       make([]string, 0, size),
		containers: make([]string, 0, size),
		starts:     make([]int64, 0, size),
		ends:       make([]int64, 0, size),
	}
}

func sequenceWindows(searches []exec.Search) sequenceWindowArgs {
	batch := newSequenceWindowArgs(len(searches))
	for _, search := range searches {
		batch.add(search)
	}
	return batch
}

func (batch *sequenceWindowArgs) add(search exec.Search) {
	batch.namespaces = append(batch.namespaces, search.Namespace)
	batch.pods = append(batch.pods, search.Pod)
	batch.uids = append(batch.uids, search.PodUID)
	batch.containers = append(batch.containers, search.Container)
	batch.starts = append(batch.starts, search.From.UnixMicro())
	batch.ends = append(batch.ends, search.Through.UnixMicro())
}

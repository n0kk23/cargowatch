package detection

import (
	"context"
	"encoding/json"
	"time"
	"uuid"

	"cargowatch/internal/event/audit"
	"cargowatch/internal/event/flow"
	"cargowatch/internal/event/podsecurity"
	"cargowatch/internal/event/process"
)

const (
	previewPageSize = 500 // stored events per page before lookahead
	previewExamples = 5   // matched event keys per response
)

type PreviewQuery struct {
	ClusterID       uuid.UUID
	Namespace       string
	WithinNamespace bool
	From, Through   time.Time
	Source          Source
	Condition       string
}

type PreviewStore interface {
	CheckClusterExists(context.Context, uuid.UUID) error
	ListAudit(context.Context, audit.Query) ([]audit.Event, error)
	ListRuntime(context.Context, process.Query) ([]process.Event, error)
	ListFlows(context.Context, flow.Query) ([]flow.Event, error)
	ListPodSecurity(context.Context, podsecurity.Query) ([]podsecurity.Event, error)
}

type Preview struct {
	store     PreviewStore
	timeout   time.Duration
	maxEvents int
}

func NewPreview(store PreviewStore, timeout time.Duration, maxEvents int) *Preview {
	return &Preview{store: store, timeout: timeout, maxEvents: maxEvents}
}

func (p *Preview) Run(ctx context.Context, query PreviewQuery) (PreviewResult, error) {
	ctx, cancel := context.WithTimeout(ctx, p.timeout)
	defer cancel()

	engine, err := Compile([]Rule{{ID: "preview", Source: query.Source, Condition: query.Condition}})
	if err != nil {
		return PreviewResult{}, &InvalidManagedRule{Reason: err.Error()}
	}
	if err := p.store.CheckClusterExists(ctx, query.ClusterID); err != nil {
		return PreviewResult{}, err
	}

	switch query.Source {
	case KubernetesAudit:
		filter := audit.Query{
			ClusterID: query.ClusterID.String(),
			Namespace: query.Namespace,
			From:      &query.From,
			Through:   &query.Through,
		}
		listPage := func(after *audit.Key, limit int) ([]audit.Event, error) {
			filter.After, filter.Limit = after, limit
			return p.store.ListAudit(ctx, filter)
		}
		check := func(record audit.Event) (string, bool, error) {
			matches, err := engine.MatchAudit(record)
			return auditNamespace(record), len(matches) > 0, err
		}

		return scanPreview(ctx, p.maxEvents, listPage, check)
	case Tetragon:
		filter := process.Query{
			ClusterID: query.ClusterID.String(),
			Namespace: query.Namespace,
			From:      &query.From,
			Through:   &query.Through,
		}
		listPage := func(after *process.Key, limit int) ([]process.Event, error) {
			filter.After, filter.Limit = after, limit
			return p.store.ListRuntime(ctx, filter)
		}
		check := func(record process.Event) (string, bool, error) {
			matches, err := engine.MatchProcess(record)
			return record.Namespace, len(matches) > 0, err
		}

		return scanPreview(ctx, p.maxEvents, listPage, check)
	case Hubble:
		filter := flow.Query{
			ClusterID:       query.ClusterID.String(),
			Namespace:       query.Namespace,
			WithinNamespace: query.WithinNamespace,
			From:            &query.From,
			Through:         &query.Through,
		}
		listPage := func(after *flow.Key, limit int) ([]flow.Event, error) {
			filter.After, filter.Limit = after, limit
			return p.store.ListFlows(ctx, filter)
		}
		check := func(record flow.Event) (string, bool, error) {
			matches, err := engine.MatchFlow(record)
			return flowNamespace(record), len(matches) > 0, err
		}

		return scanPreview(ctx, p.maxEvents, listPage, check)
	case PodSecurity:
		filter := podsecurity.Query{
			ClusterID: query.ClusterID,
			Namespace: query.Namespace,
			From:      &query.From,
			Through:   &query.Through,
		}
		listPage := func(after *podsecurity.Key, limit int) ([]podsecurity.Event, error) {
			filter.After, filter.Limit = after, limit
			return p.store.ListPodSecurity(ctx, filter)
		}
		check := func(record podsecurity.Event) (string, bool, error) {
			matches, err := engine.MatchPodSecurity(record)
			return record.Namespace, len(matches) > 0, err
		}

		return scanPreview(ctx, p.maxEvents, listPage, check)
	default:
		return PreviewResult{}, &InvalidManagedRule{Reason: "unknown detection rule source"}
	}
}

func scanPreview[K eventKey, E interface{ CursorKey() K }](
	ctx context.Context,
	maxEvents int,
	listPage func(after *K, limit int) ([]E, error),
	check func(E) (namespace string, matched bool, err error),
) (PreviewResult, error) {
	result := PreviewResult{ByNamespace: make(map[string]int), Examples: make([]PreviewExample, 0, previewExamples)}
	var after *K

	for {
		remaining := maxEvents - result.Scanned
		// One extra row distinguishes an exactly full result from a truncated scan.
		limit := previewPageSize
		if remaining <= previewPageSize {
			limit = remaining + 1
		}
		records, err := listPage(after, limit)
		if err != nil {
			return PreviewResult{}, err
		}
		exhausted := len(records) < limit
		if len(records) > remaining {
			result.Truncated = true
			records = records[:remaining]
		}
		for _, record := range records {
			if err := ctx.Err(); err != nil {
				return PreviewResult{}, err
			}
			result.Scanned++
			namespace, matched, err := check(record)
			if err != nil {
				result.EvaluationErrors++
				continue
			}
			if !matched {
				continue
			}

			result.Matched++
			result.ByNamespace[namespace]++
			if len(result.Examples) < previewExamples {
				key, err := json.Marshal(record.CursorKey())
				if err != nil {
					return PreviewResult{}, err
				}
				payload, err := json.Marshal(record)
				if err != nil {
					return PreviewResult{}, err
				}
				result.Examples = append(result.Examples, PreviewExample{Namespace: namespace, EventKey: key, Event: payload})
			}
		}
		if exhausted || result.Truncated {
			return result, ctx.Err()
		}

		key := records[len(records)-1].CursorKey()
		after = &key
	}
}

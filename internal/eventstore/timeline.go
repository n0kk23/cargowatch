package eventstore

import (
	"context"
	"encoding/json"
	"errors"
	"time"

	"cargowatch/internal/detection"
	"cargowatch/internal/event/audit"
	"cargowatch/internal/event/flow"
	"cargowatch/internal/event/podsecurity"
	"cargowatch/internal/event/process"
	"cargowatch/internal/event/timeline"
	"cargowatch/internal/eventstore/queries"
)

func (db *ClickHouse) ListPodTimeline(ctx context.Context, query timeline.Query) ([]timeline.Event, error) {
	params := queries.ListPodTimelineParams{
		ArgCluster:            query.ClusterID,
		ArgFrom:               query.From.UnixMicro(),
		ArgThrough:            query.Through.UnixMicro(),
		ArgNamespace:          query.Namespace,
		RestrictFlowNamespace: query.RestrictFlowNamespace,
		ArgPod:                query.Pod,
		PageLimit:             uint64(query.Limit),
	}
	if cursor := query.After; cursor != nil {
		params.ArgThrough = min(params.ArgThrough, cursor.OccurredUS)
		params.HasCursor = 1
		params.CursorUs = cursor.OccurredUS
		params.CursorSource = string(cursor.Source)
		params.CursorID = cursor.ID
		params.CursorNode = cursor.Node
		params.CursorKind = cursor.Kind
	}

	rows, err := db.queries.ListPodTimeline(ctx, params)
	if err != nil {
		return nil, err
	}
	records := make([]timeline.Event, 0, len(rows))
	for _, row := range rows {
		source := detection.Source(row.TimelineSource)
		record := timeline.Event{
			Source:     source,
			OccurredAt: time.UnixMicro(row.TimelineUs).UTC(),
			Key: timeline.Key{
				OccurredUS: row.TimelineUs,
				Source:     source,
				ID:         row.TimelineID,
				Node:       row.TimelineNode,
				Kind:       row.TimelineKind,
			},
		}
		payload := []byte(row.Payload)
		var decodeErr error
		switch source {
		case detection.KubernetesAudit:
			record.Audit = new(audit.Event)
			decodeErr = json.Unmarshal(payload, record.Audit)
		case detection.Tetragon:
			record.Process = new(process.Event)
			decodeErr = json.Unmarshal(payload, record.Process)
		case detection.Hubble:
			record.Flow = new(flow.Event)
			decodeErr = json.Unmarshal(payload, record.Flow)
		case detection.PodSecurity:
			record.PodSecurity = new(podsecurity.Event)
			decodeErr = json.Unmarshal(payload, record.PodSecurity)
		default:
			return nil, errors.New("invalid stored pod timeline source")
		}
		if decodeErr != nil {
			return nil, errors.New("invalid stored pod timeline event")
		}
		records = append(records, record)
	}
	return records, nil
}

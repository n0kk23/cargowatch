package eventstore

import (
	"context"
	"database/sql"
	_ "embed"
	"encoding/json"
	"errors"
	"time"

	"cargowatch/internal/event/deployment"
	"cargowatch/internal/eventstore/queries"
)

//go:embed sql/05_deployment_changes/insert.sql
var deploymentChangeInsert string

func (db *ClickHouse) InsertDeploymentChange(ctx context.Context, event deployment.Event) error {
	payload, err := json.Marshal(event)
	if err != nil {
		return err
	}

	key := event.CursorKey()
	return db.writeBatch(ctx, deploymentChangeInsert, func(statement *sql.Stmt) error {
		_, err := statement.ExecContext(ctx, event.ClusterID, event.Namespace, event.Deployment,
			key.CreatedAt, key.DeploymentUID, key.Generation, key.PreviousGeneration, string(payload))
		return err
	})
}

func (db *ClickHouse) ListDeploymentChanges(ctx context.Context, query deployment.Query) ([]deployment.Event, error) {
	if query.Limit < 1 || query.Limit > 501 {
		return nil, errors.New("invalid ClickHouse query limit")
	}

	params := queries.ListDeploymentChangesParams{
		ClusterID:       query.ClusterID,
		Namespace:       query.Namespace,
		Deployment:      query.Deployment,
		PageLimit:       uint64(query.Limit),
		CursorCreatedAt: time.Unix(0, 0).UTC().Format(time.RFC3339Nano),
	}
	if key := query.After; key != nil {
		params.HasCursor = 1
		// Send UTC text so ClickHouse parses both whole seconds and fractional seconds.
		params.CursorCreatedAt = key.CreatedAt.UTC().Format(time.RFC3339Nano)
		params.CursorDeploymentUid = key.DeploymentUID
		params.CursorGeneration = key.Generation
		params.CursorPreviousGeneration = key.PreviousGeneration
	}
	payloads, err := db.queries.ListDeploymentChanges(ctx, params)
	if err != nil {
		return nil, err
	}

	events := make([]deployment.Event, 0, len(payloads))
	for _, payload := range payloads {
		var event deployment.Event
		if err := json.Unmarshal([]byte(payload), &event); err != nil {
			return nil, errors.New("invalid stored deployment change")
		}
		events = append(events, event)
	}
	return events, nil
}

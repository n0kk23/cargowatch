package eventstore

import (
	"context"
	"database/sql"
	_ "embed"
	"encoding/json"
	"errors"

	"cargowatch/internal/event/image"
	"cargowatch/internal/eventstore/queries"
)

//go:embed sql/04_image_audit/insert.sql
var imageInsert string

func (db *ClickHouse) InsertImages(ctx context.Context, organizationID string, events []image.Event) error {
	if organizationID == "" {
		return errors.New("organization is required")
	}
	if len(events) == 0 {
		return nil
	}

	return db.writeBatch(ctx, imageInsert, func(statement *sql.Stmt) error {
		for _, event := range events {
			payload, err := json.Marshal(event)
			if err != nil {
				return err
			}

			key := image.KeyOf(event)
			if _, err := statement.ExecContext(
				ctx,
				organizationID,
				key.OccurredUS,
				key.ClusterID,
				key.Node,
				string(key.Source),
				key.ID,
				event.PodUID,
				event.ImageID,
				string(event.Kind),
				string(payload),
			); err != nil {
				return err
			}
		}
		return nil
	})
}

func (db *ClickHouse) ListImages(ctx context.Context, query image.Query) ([]image.Event, error) {
	if query.OrganizationID == "" {
		return nil, errors.New("organization is required")
	}
	if query.Limit < 1 || query.Limit > 501 {
		return nil, errors.New("invalid ClickHouse query limit")
	}

	params := queries.ListImageEventsParams{
		OrganizationID: query.OrganizationID,
		FilterCluster:  query.ClusterID,
		FilterNode:     query.Node,
		FilterPodUid:   query.PodUID,
		FilterImageID:  query.ImageID,
		FilterKind:     string(query.Kind),
		PageLimit:      uint64(query.Limit),
	}
	if key := query.After; key != nil {
		params.HasCursor = 1
		params.CursorUs, params.CursorCluster = key.OccurredUS, key.ClusterID
		params.CursorNode, params.CursorSource, params.CursorID = key.Node, string(key.Source), key.ID
	}
	payloads, err := db.queries.ListImageEvents(ctx, params)
	if err != nil {
		return nil, err
	}

	events := make([]image.Event, 0, len(payloads))
	for _, payload := range payloads {
		var event image.Event
		if err := json.Unmarshal([]byte(payload), &event); err != nil {
			return nil, errors.New("invalid stored image event")
		}
		events = append(events, event)
	}
	return events, nil
}

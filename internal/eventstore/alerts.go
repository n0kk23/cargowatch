package eventstore

import (
	"context"
	"database/sql"
	_ "embed"
	"encoding/json"
	"errors"
	"time"

	"cargowatch/internal/detection"
	"cargowatch/internal/event/alert"
	"cargowatch/internal/event/exec"
	"cargowatch/internal/eventstore/queries"
)

//go:embed sql/06_detection_alerts/insert.sql
var alertInsert string

func (db *ClickHouse) AlertExists(ctx context.Context, clusterID, namespace string, key alert.Key) (bool, error) {
	count, err := db.queries.AlertExists(ctx, queries.AlertExistsParams{
		ArgCluster:   clusterID,
		ArgNamespace: namespace,
		ArgTime:      key.OccurredUS,
		ArgSource:    string(key.Source),
		ArgRule:      key.RuleID,
		ArgKey:       key.EventKey,
	})
	return count != 0, err
}

func (db *ClickHouse) ListAlerts(ctx context.Context, query alert.Query) ([]alert.Event, error) {
	params := queries.ListClusterAlertsParams{
		ArgCluster:   query.ClusterID.String(),
		ArgNamespace: query.Namespace,
		ArgFrom:      query.FromUS,
		ArgThrough:   query.ThroughUS,
		ArgRule:      query.RuleID,
		PageLimit:    uint64(query.Limit),
	}
	if key := query.After; key != nil {
		params.HasCursor = 1
		params.CursorTime = key.OccurredUS
		params.CursorSource = string(key.Source)
		params.CursorRule = key.RuleID
		params.CursorEventKey = key.EventKey
	}

	rows, err := db.queries.ListClusterAlerts(ctx, params)
	if err != nil {
		return nil, err
	}
	records := make([]alert.Event, 0, len(rows))
	for _, row := range rows {
		record := alert.Event{
			ClusterID:  row.ClusterID,
			OccurredAt: time.UnixMicro(row.EventTimeUs).UTC(),
			Source:     detection.Source(row.Source),
			RuleID:     row.RuleID,
			EventKey:   row.EventKey,
		}
		if row.Sequence != "" {
			var sequence exec.Sequence
			if err := json.Unmarshal([]byte(row.Sequence), &sequence); err != nil {
				return nil, errors.New("invalid stored alert sequence")
			}
			record.Sequence = &sequence
		}
		records = append(records, record)
	}
	return records, nil
}

func (db *ClickHouse) InsertAlerts(ctx context.Context, alerts []detection.Alert) error {
	if len(alerts) == 0 {
		return nil
	}

	unversioned := uint64(0)
	for _, record := range alerts {
		if record.Version == 0 {
			unversioned++
		}
	}
	var versions []uint64
	if unversioned != 0 {
		var err error
		versions, err = db.reserveStateVersions(ctx, unversioned)
		if err != nil {
			return err
		}
	}

	return db.writeBatch(ctx, alertInsert, func(statement *sql.Stmt) error {
		for _, record := range alerts {
			sequence := ""
			if record.Sequence != nil {
				payload, err := json.Marshal(record.Sequence)
				if err != nil {
					return err
				}
				sequence = string(payload)
			}
			version := record.Version
			if version == 0 {
				version, versions = versions[0], versions[1:]
			}
			if _, err := statement.ExecContext(ctx, record.ClusterID, record.EventTimeUS, string(record.Source), record.RuleID, string(record.EventKey), sequence, record.Namespace, version); err != nil {
				return err
			}
		}
		return nil
	})
}

package eventstore

import (
	"context"
	"database/sql"
	_ "embed"
	"encoding/json"

	"cargowatch/internal/detection"
)

//go:embed sql/06_detection_alerts/insert.sql
var alertInsert string

func (db *ClickHouse) InsertAlerts(ctx context.Context, alerts []detection.Alert) error {
	if len(alerts) == 0 {
		return nil
	}

	return db.writeBatch(ctx, alertInsert, func(statement *sql.Stmt) error {
		for _, alert := range alerts {
			sequence := ""
			if alert.Sequence != nil {
				payload, err := json.Marshal(alert.Sequence)
				if err != nil {
					return err
				}
				sequence = string(payload)
			}
			if _, err := statement.ExecContext(ctx, alert.ClusterID, alert.EventTimeUS, string(alert.Source), alert.RuleID, string(alert.EventKey), sequence); err != nil {
				return err
			}
		}
		return nil
	})
}

package eventstore

import (
	"context"
	"database/sql"
	_ "embed"
	"strings"

	"cargowatch/internal/event/alert"
	"cargowatch/internal/eventstore/queries"
)

//go:embed sql/15_alert_deliveries/insert.sql
var alertDeliveryInsert string

func (db *ClickHouse) ListUndeliveredAlerts(ctx context.Context, channels []string, limit uint64) ([]alert.Notification, error) {
	rows, err := db.queries.ListUndeliveredAlerts(ctx, queries.ListUndeliveredAlertsParams{Channels: strings.Join(channels, ","), BatchSize: limit})
	if err != nil {
		return nil, err
	}

	alerts := make([]alert.Notification, 0, len(rows))
	for _, row := range rows {
		alerts = append(alerts, alert.Notification{
			ID:         row.AlertID,
			ClusterID:  row.ClusterID,
			OccurredUS: row.EventTimeUs,
			Source:     row.Source,
			RuleID:     row.RuleID,
			Namespace:  row.Namespace,
			Channel:    row.Channel,
		})
	}
	return alerts, nil
}

func (db *ClickHouse) ConfirmAlertDelivery(ctx context.Context, alerts []alert.Notification) error {
	return db.writeBatch(ctx, alertDeliveryInsert, func(statement *sql.Stmt) error {
		for _, notification := range alerts {
			if _, err := statement.ExecContext(ctx, notification.ID); err != nil {
				return err
			}
		}
		return nil
	})
}

package eventstore

import (
	"context"
	"uuid"

	"cargowatch/internal/eventstore/queries"
)

func (db *ClickHouse) CheckClusterExists(ctx context.Context, id uuid.UUID) error {
	_, err := db.findCluster(ctx, id)
	return err
}

func (db *ClickHouse) ListDetectionSettings(ctx context.Context, id uuid.UUID) (map[string]bool, error) {
	rows, err := db.queries.ListDetectionSettings(ctx, queries.ListDetectionSettingsParams{ClusterID: id.String()})
	if err != nil {
		return nil, err
	}
	settings := make(map[string]bool, len(rows))
	for _, row := range rows {
		settings[row.RuleID] = row.CurrentEnabled
	}
	return settings, nil
}

func (db *ClickHouse) WriteDetectionSetting(ctx context.Context, id uuid.UUID, ruleID string, enabled bool) error {
	version, err := db.ReserveStateVersion(ctx)
	if err != nil {
		return err
	}
	return db.queries.WriteDetectionSetting(ctx, queries.WriteDetectionSettingParams{
		ClusterID: id.String(),
		RuleID:    ruleID,
		Enabled:   enabled,
		ActorID:   actorID(ctx),
		Version:   version,
	})
}

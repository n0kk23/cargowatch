package eventstore

import (
	"context"
	"database/sql"
	"errors"
	"uuid"

	"github.com/ClickHouse/clickhouse-go/v2"

	"cargowatch/internal/detection"
	"cargowatch/internal/eventstore/queries"
)

func (db *ClickHouse) ListCustomDetectionRules(ctx context.Context, cluster uuid.UUID) ([]detection.ManagedRule, error) {
	rows, err := db.queries.ListCustomDetectionRules(ctx, queries.ListCustomDetectionRulesParams{ClusterID: cluster.String()})
	if err != nil {
		return nil, err
	}

	rules := make([]detection.ManagedRule, 0, len(rows))
	for _, row := range rows {
		definition := detection.ManagedRuleDefinition{
			Name:      row.Name,
			Source:    detection.Source(row.Source),
			Condition: row.Condition,
			Enabled:   row.Enabled,
		}
		rules = append(rules, detection.ManagedRule{ID: uuid.UUID(row.RuleID), ManagedRuleDefinition: definition})
	}
	return rules, nil
}

func (db *ClickHouse) WriteCustomDetectionRule(ctx context.Context, cluster uuid.UUID, rule detection.ManagedRule, create bool) error {
	id, clusterID := rule.ID.String(), cluster.String()
	if !create {
		_, err := db.queries.FindCustomDetectionRule(ctx, queries.FindCustomDetectionRuleParams{RuleID: id, ClusterID: clusterID})
		if errors.Is(err, sql.ErrNoRows) {
			return detection.ErrManagedRuleNotFound
		}
		if err != nil {
			return err
		}
		// PUT replaces the full rule. Keeper orders concurrent writes.
		ctx = clickhouse.Context(ctx, clickhouse.WithSettings(clickhouse.Settings{"keeper_map_strict_mode": 0}))
	}

	err := db.queries.WriteCustomDetectionRule(ctx, queries.WriteCustomDetectionRuleParams{
		RuleID:    id,
		ClusterID: clusterID,
		Name:      rule.Name,
		Source:    string(rule.Source),
		Condition: rule.Condition,
		Enabled:   rule.Enabled,
	})
	if create && keeperConflict(err) {
		return detection.ErrManagedRuleExists
	}
	return err
}

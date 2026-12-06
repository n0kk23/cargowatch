package eventstore

import (
	"context"
	"database/sql"
	"fmt"
	"strings"

	"github.com/google/uuid"
)

func (db *ClickHouse) HasLegacyHistory(ctx context.Context) (bool, error) {
	var present uint8
	err := db.conn.QueryRowContext(ctx, `
		SELECT EXISTS (
			SELECT 1 FROM cargo_audit_events
			UNION ALL SELECT 1 FROM cargo_runtime_events
			UNION ALL SELECT 1 FROM cargo_image_events
		)
	`).Scan(&present)
	return present != 0, err
}

type legacyScope struct {
	organization uuid.UUID
	cluster      uuid.UUID
}

func (db *ClickHouse) RestoreLegacyHistory(
	ctx context.Context,
	mapping map[string]uuid.UUID,
	findOrganization func(context.Context, uuid.UUID) (uuid.UUID, error),
) error {
	clusters, err := db.legacyClusters(ctx)
	if err != nil {
		return err
	}

	scopes := make(map[string]legacyScope, len(clusters))
	legacyIDs := make(map[uuid.UUID]string, len(clusters))
	var missing []string
	for _, legacy := range clusters {
		cluster, ok := mapping[legacy]
		if !ok {
			cluster, err = uuid.Parse(legacy)
			if err != nil || cluster.String() != legacy {
				missing = append(missing, legacy)
				continue
			}
		}
		if cluster == uuid.Nil {
			missing = append(missing, legacy)
			continue
		}
		organization, err := findOrganization(ctx, cluster)
		if err != nil {
			return fmt.Errorf("resolve legacy cluster %q: %w", legacy, err)
		}
		if organization == uuid.Nil {
			missing = append(missing, legacy)
			continue
		}
		if previous, ok := legacyIDs[cluster]; ok {
			return fmt.Errorf("legacy clusters %q and %q map to the same registered cluster %s", previous, legacy, cluster)
		}
		scopes[legacy] = legacyScope{organization: organization, cluster: cluster}
		legacyIDs[cluster] = legacy
	}
	if len(missing) != 0 {
		return fmt.Errorf("legacy clusters with no registered destination: %q", missing)
	}

	tables := []struct{ name, keys, columns string }{
		{"audit_events", "requested_us, audit_id, stage", "requested_us, audit_id, stage, actor, namespace, outcome, verb"},
		{"runtime_events", "occurred_us, node, exec_id, event_type", "occurred_us, node, exec_id, event_type, namespace, pod, container"},
		{"image_events", "occurred_us, node, source, event_id", "occurred_us, node, source, event_id, pod_uid, image_id, event_kind"},
	}
	for _, table := range tables {
		columns := strings.Split(table.columns, ", ")
		for i := range columns {
			columns[i] = "legacy." + columns[i]
		}
		statement := fmt.Sprintf(`
			INSERT INTO cargowatch_%[1]s (organization_id, cluster_id, %[2]s, payload)
			SELECT {organization:String}, {cluster:String}, %[3]s,
			       JSONMergePatch(legacy.payload, {cluster_patch:String})
			FROM (
				SELECT %[2]s, payload
				FROM cargo_%[1]s FINAL
				WHERE cluster_id = {legacy_cluster:String}
			) AS legacy
			LEFT ANTI JOIN (
				SELECT %[4]s FROM cargowatch_%[1]s
				WHERE organization_id = {organization:String} AND cluster_id = {cluster:String}
			) AS existing USING (%[4]s)
		`, table.name, table.columns, strings.Join(columns, ", "), table.keys)
		for _, legacy := range clusters {
			scope := scopes[legacy]
			cluster := scope.cluster.String()
			if _, err := db.conn.ExecContext(ctx, statement,
				sql.Named("organization", scope.organization.String()),
				sql.Named("cluster", cluster),
				sql.Named("cluster_patch", `{"clusterId":"`+cluster+`"}`),
				sql.Named("legacy_cluster", legacy),
			); err != nil {
				return fmt.Errorf("restore %s for cluster %q: %w", table.name, legacy, err)
			}
		}
	}
	return nil
}

func (db *ClickHouse) legacyClusters(ctx context.Context) ([]string, error) {
	rows, err := db.conn.QueryContext(ctx, `
		SELECT DISTINCT cluster_id FROM (
			SELECT DISTINCT cluster_id FROM cargo_audit_events
			UNION ALL SELECT DISTINCT cluster_id FROM cargo_runtime_events
			UNION ALL SELECT DISTINCT cluster_id FROM cargo_image_events
		) ORDER BY cluster_id
	`)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	var clusters []string
	for rows.Next() {
		var id string
		if err := rows.Scan(&id); err != nil {
			return nil, err
		}
		clusters = append(clusters, id)
	}
	return clusters, rows.Err()
}

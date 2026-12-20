package eventstore

import (
	"context"
	"database/sql"
	_ "embed"
	"encoding/json"
	"errors"
	"slices"
	"time"
	"uuid"

	"github.com/ClickHouse/clickhouse-go/v2"

	"cargowatch/internal/cluster"
	"cargowatch/internal/detection"
	"cargowatch/internal/event/alert"
	"cargowatch/internal/event/exec"
	"cargowatch/internal/event/incident"
	"cargowatch/internal/eventstore/queries"
)

//go:embed sql/18_incidents/update.sql
var updateIncidentSQL string

func (db *ClickHouse) ListIncidents(ctx context.Context, q incident.Query) ([]incident.Summary, error) {
	params := queries.ListIncidentsParams{
		ArgCluster:   q.ClusterID.String(),
		ArgNamespace: q.Namespace,
		ArgStatus:    string(q.Status),
		ArgSeverity:  string(q.Severity),
		ArgAssignee:  q.Assignee,
		Search:       q.Search,
		PageLimit:    uint64(q.Limit),
	}
	if q.After != nil {
		params.CursorID = q.After.ID.String()
		params.CursorUs = q.After.UpdatedUS
	}

	rows, err := db.queries.ListIncidents(ctx, params)
	if err != nil {
		return nil, err
	}
	result := make([]incident.Summary, len(rows))
	for i, row := range rows {
		if err := json.Unmarshal([]byte(row), &result[i]); err != nil {
			return nil, err
		}
	}
	return result, nil
}

func (db *ClickHouse) GetIncident(ctx context.Context, scope incident.Scope, id uuid.UUID) (incident.Record, error) {
	var result incident.Record
	row, err := db.queries.GetIncident(ctx, queries.GetIncidentParams{
		ArgKey:       scope.ClusterID.String() + ":" + id.String(),
		ArgCluster:   scope.ClusterID.String(),
		ArgNamespace: scope.Namespace,
	})
	if errors.Is(err, sql.ErrNoRows) {
		return result, incident.ErrNotFound
	}
	if err != nil {
		return result, err
	}
	if err := json.Unmarshal([]byte(row.Summary), &result.Summary); err != nil {
		return result, err
	}

	rows, err := db.queries.ListIncidentChanges(ctx, queries.ListIncidentChangesParams{ArgCluster: scope.ClusterID.String(), ArgID: id.String()})
	if err != nil {
		return result, err
	}
	// Concurrent writers can stage siblings. Only ancestors of the published revision are committed.
	byID := make(map[string]queries.ListIncidentChangesRow, len(rows))
	for _, entry := range rows {
		byID[entry.Revision] = entry
	}
	for revision := row.Revision; revision != ""; {
		entry, ok := byID[revision]
		if !ok {
			return result, errors.New("incomplete incident history")
		}
		delete(byID, revision)
		var change incident.Change
		if err := json.Unmarshal([]byte(entry.Payload), &change); err != nil {
			return result, err
		}
		result.History = append(result.History, change)
		revision = entry.Parent
	}
	slices.Reverse(result.History)
	return result, nil
}

func (db *ClickHouse) SaveIncident(ctx context.Context, s incident.Summary, parent uuid.UUID, change incident.Change) error {
	if _, err := db.findCluster(ctx, s.ClusterID); err != nil {
		if errors.Is(err, cluster.ErrClusterNotFound) {
			return incident.ErrNotFound
		}
		return err
	}
	summary, err := json.Marshal(s)
	if err != nil {
		return err
	}
	payload, err := json.Marshal(change)
	if err != nil {
		return err
	}
	key := s.ClusterID.String() + ":" + s.ID.String()
	previous := ""
	if parent != uuid.Nil() {
		previous = parent.String()
	}

	// Write immutable content first. A crash or failed CAS must never expose a partial journal.
	err = db.queries.AppendIncidentChange(ctx, queries.AppendIncidentChangeParams{
		ClusterID:  s.ClusterID.String(),
		IncidentID: s.ID.String(),
		Revision:   s.Revision.String(),
		Parent:     previous,
		Payload:    string(payload),
	})
	if err != nil {
		return err
	}

	if previous == "" {
		err = db.queries.CreateIncident(ctx, queries.CreateIncidentParams{
			Key:        key,
			ClusterID:  s.ClusterID.String(),
			Namespace:  s.Namespace,
			IncidentID: s.ID.String(),
			Revision:   s.Revision.String(),
			UpdatedUs:  s.UpdatedAt.UnixMicro(),
			Status:     string(s.Status),
			Severity:   string(s.Severity),
			Assignee:   s.Assignee,
			Title:      s.Title,
			Summary:    string(summary),
		})
	} else {
		_, err = db.conn.ExecContext(ctx, updateIncidentSQL,
			clickhouse.Named("key", key),
			clickhouse.Named("expected", previous),
			clickhouse.Named("revision", s.Revision.String()),
			clickhouse.Named("updated_us", s.UpdatedAt.UnixMicro()),
			clickhouse.Named("status", string(s.Status)),
			clickhouse.Named("severity", string(s.Severity)),
			clickhouse.Named("assignee", s.Assignee),
			clickhouse.Named("title", s.Title),
			clickhouse.Named("summary", string(summary)),
		)
	}
	if keeperConflict(err) {
		return incident.ErrConflict
	}
	return err
}

func (db *ClickHouse) IncidentAlerts(ctx context.Context, scope incident.Scope, keys []alert.Key) ([]alert.Event, error) {
	args := queries.IncidentAlertsParams{ArgCluster: scope.ClusterID.String(), ArgNamespace: scope.Namespace}
	for _, key := range keys {
		args.Times = append(args.Times, key.OccurredUS)
		args.Sources = append(args.Sources, string(key.Source))
		args.Rules = append(args.Rules, key.RuleID)
		args.Keys = append(args.Keys, key.EventKey)
	}
	rows, err := db.queries.IncidentAlerts(ctx, args)
	if err != nil {
		return nil, err
	}

	records := make([]alert.Event, len(rows))
	for i, row := range rows {
		records[i] = alert.Event{
			ClusterID:  args.ArgCluster,
			OccurredAt: time.UnixMicro(row.EventTimeUs).UTC(),
			Source:     detection.Source(row.Source),
			RuleID:     row.RuleID,
			EventKey:   row.EventKey,
		}
		if row.Sequence != "" {
			var sequence exec.Sequence
			if err := json.Unmarshal([]byte(row.Sequence), &sequence); err != nil {
				return nil, err
			}
			records[i].Sequence = &sequence
		}
	}
	return records, nil
}

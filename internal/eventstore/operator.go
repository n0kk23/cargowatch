package eventstore

import (
	"context"
	"encoding/json"
	"errors"
	"time"
	"uuid"

	"cargowatch/internal/account"
	"cargowatch/internal/event/operator"
	"cargowatch/internal/eventstore/queries"
)

// Only the authenticated profile identifies the writer. Trusted mode has no actor.
func actorID(ctx context.Context) string {
	id := account.CurrentUser(ctx).ID
	if id == uuid.Nil() {
		return ""
	}
	return id.String()
}

func (db *ClickHouse) ListOperatorActions(ctx context.Context, q operator.Query) ([]operator.Event, error) {
	params := queries.ListOperatorActionsParams{
		ArgCluster:   q.ClusterID,
		ArgNamespace: q.Namespace,
		ArgActor:     q.ActorID,
		ArgAction:    string(q.Action),
		ArgFrom:      q.FromUS,
		ArgThrough:   q.ThroughUS,
		PageLimit:    uint64(q.Limit),
	}
	if q.After != nil {
		params.CursorUs = q.After.ChangedUS
		params.CursorVersion = q.After.Version
	}

	rows, err := db.queries.ListOperatorActions(ctx, params)
	if err != nil {
		return nil, err
	}
	events := make([]operator.Event, len(rows))
	for i, row := range rows {
		events[i] = operator.Event{
			Version:   row.Version,
			ChangedAt: time.UnixMicro(row.ChangedUs).UTC(),
			ActorID:   row.ActorID,
			Action:    operator.Action(row.Action),
			ClusterID: row.ClusterID,
			Namespace: row.Namespace,
			Group:     row.GroupName,
			Role:      account.Role(row.Role),
			RuleID:    row.RuleID,
			RouteID:   row.RouteID,
			Channel:   row.Channel,
		}
		if events[i].Action == operator.ReplacePermissions {
			if err := json.Unmarshal([]byte(row.Permissions), &events[i].Permissions); err != nil {
				return nil, errors.New("invalid stored permissions")
			}
		}
	}
	return events, nil
}

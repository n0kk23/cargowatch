package eventstore

import (
	"context"
	"errors"
	"time"
	"uuid"

	"cargowatch/internal/account"
	"cargowatch/internal/event/alert"
	"cargowatch/internal/eventstore/queries"
)

func (db *ClickHouse) ListAlertRoutes(ctx context.Context, scope account.Scope) ([]alert.Route, error) {
	rows, err := db.queries.ListAlertRoutes(ctx, queries.ListAlertRoutesParams{
		ClusterID: scope.ClusterID.String(),
		Namespace: scope.Namespace,
	})
	if err != nil {
		return nil, err
	}

	routes := make([]alert.Route, 0, len(rows))
	for _, row := range rows {
		id, err := uuid.Parse(row.RouteID)
		if err != nil {
			return nil, err
		}
		routes = append(routes, alert.Route{
			ID:      id,
			RuleID:  row.RuleID,
			Channel: row.Channel,
			From:    time.UnixMicro(row.FromUs).UTC(),
		})
	}
	return routes, nil
}

func (db *ClickHouse) CreateAlertRoute(ctx context.Context, scope account.Scope, ruleID, channel string) (alert.Route, error) {
	from, err := db.queries.AlertRouteClock(ctx)
	if err != nil {
		return alert.Route{}, err
	}
	if !from.Valid {
		return alert.Route{}, errors.New("missing alert route start time")
	}
	version, err := db.ReserveStateVersion(ctx)
	if err != nil {
		return alert.Route{}, err
	}
	id := uuid.New()

	err = db.queries.WriteAlertRoute(ctx, queries.WriteAlertRouteParams{
		ClusterID: scope.ClusterID.String(),
		Namespace: scope.Namespace,
		RouteID:   id.String(),
		RuleID:    ruleID,
		Channel:   channel,
		FromUs:    from.Int64,
		ActorID:   actorID(ctx),
		Version:   version,
	})
	if err != nil {
		return alert.Route{}, err
	}
	return alert.Route{
		ID:      id,
		RuleID:  ruleID,
		Channel: channel,
		From:    time.UnixMicro(from.Int64).UTC(),
	}, nil
}

func (db *ClickHouse) DeleteAlertRoute(ctx context.Context, scope account.Scope, id uuid.UUID) error {
	version, err := db.ReserveStateVersion(ctx)
	if err != nil {
		return err
	}
	return db.queries.DeleteAlertRoute(ctx, queries.DeleteAlertRouteParams{
		ClusterID: scope.ClusterID.String(),
		Namespace: scope.Namespace,
		RouteID:   id.String(),
		ActorID:   actorID(ctx),
		Version:   version,
	})
}

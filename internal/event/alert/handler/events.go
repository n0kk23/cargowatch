package handler

import (
	"context"
	"math"
	"net/http"
	"time"

	"cargowatch/internal/event"
	"cargowatch/internal/event/alert"
	"cargowatch/internal/httpx"
)

type Reader interface {
	List(context.Context, alert.Query) (event.Page[alert.Event, alert.Key], error)
}

func List(reader Reader) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		scope := httpx.EventScopeFrom(r.Context())
		params := scope.Params

		limit, err := httpx.ParsePageLimit(params.Get("limit"))
		if err != nil {
			httpx.WriteError(w, http.StatusBadRequest, err.Error())
			return
		}
		after, err := httpx.DecodeCursor[alert.Key](params.Get("cursor"))
		if err != nil || (after != nil && (after.Source == "" || after.RuleID == "" || after.EventKey == "")) {
			httpx.WriteError(w, http.StatusBadRequest, "invalid cursor")
			return
		}

		var from, through int64 = math.MinInt64, math.MaxInt64
		if raw := params.Get("from"); raw != "" {
			at, err := time.Parse(time.RFC3339, raw)
			if err != nil {
				httpx.WriteError(w, http.StatusBadRequest, "invalid from, use RFC3339")
				return
			}
			from = at.UnixMicro()
		}
		if raw := params.Get("through"); raw != "" {
			at, err := time.Parse(time.RFC3339, raw)
			if err != nil {
				httpx.WriteError(w, http.StatusBadRequest, "invalid through, use RFC3339")
				return
			}
			through = at.UnixMicro()
		}
		if from > through {
			httpx.WriteError(w, http.StatusBadRequest, "invalid alert time range, use RFC3339")
			return
		}

		status := alert.Status(params.Get("status"))
		if status != "" && !status.Valid() {
			httpx.WriteError(w, http.StatusBadRequest, "invalid alert status")
			return
		}

		query := alert.Query{
			ClusterID: scope.ClusterID.String(),
			Namespace: scope.Namespace,
			RuleID:    params.Get("rule_id"),
			FromUS:    from,
			ThroughUS: through,
			After:     after,
			Limit:     limit,
			Status:    status,
		}
		page, err := reader.List(r.Context(), query)
		if err != nil {
			httpx.WriteError(w, http.StatusServiceUnavailable, "event store unavailable")
			return
		}
		httpx.WriteEventPage(w, page)
	}
}

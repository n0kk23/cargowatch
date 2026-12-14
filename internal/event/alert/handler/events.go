package handler

import (
	"context"
	"math"
	"net/http"
	"net/url"
	"time"
	"uuid"

	"cargowatch/internal/event"
	"cargowatch/internal/event/alert"
	"cargowatch/internal/httpx"
)

type Reader interface {
	List(context.Context, alert.Query) (event.Page[alert.Event, alert.Key], error)
}

func List(reader Reader) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		params, err := url.ParseQuery(r.URL.RawQuery)
		if err != nil {
			httpx.WriteError(w, http.StatusBadRequest, "invalid query string")
			return
		}
		ids := params["cluster_id"]
		if len(ids) != 1 {
			httpx.WriteError(w, http.StatusBadRequest, "one valid cluster_id is required")
			return
		}
		clusterID, err := uuid.Parse(ids[0])
		if err != nil || clusterID == uuid.Nil() || clusterID.String() != ids[0] {
			httpx.WriteError(w, http.StatusBadRequest, "one valid cluster_id is required")
			return
		}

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

		from, validFrom := timeBound(params.Get("from"), math.MinInt64)
		through, validThrough := timeBound(params.Get("through"), math.MaxInt64)
		if !validFrom || !validThrough || from > through {
			httpx.WriteError(w, http.StatusBadRequest, "invalid alert time range, use RFC3339")
			return
		}

		status := alert.Status(params.Get("status"))
		if status != "" && !status.Valid() {
			httpx.WriteError(w, http.StatusBadRequest, "invalid alert status")
			return
		}

		query := alert.Query{
			ClusterID: clusterID.String(),
			Namespace: params.Get("namespace"),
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

func timeBound(raw string, fallback int64) (int64, bool) {
	if raw == "" {
		return fallback, true
	}
	at, err := time.Parse(time.RFC3339, raw)
	if err != nil {
		return 0, false
	}
	return at.UnixMicro(), true
}

package handler

import (
	"context"
	"net/http"
	"uuid"

	"cargowatch/internal/event"
	"cargowatch/internal/event/podsecurity"
	"cargowatch/internal/httpx"
)

type Reader interface {
	List(context.Context, podsecurity.Query) (event.Page[podsecurity.Event, podsecurity.Key], error)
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
		after, err := httpx.DecodeCursor[podsecurity.Key](params.Get("cursor"))
		if err != nil || (after != nil && after.ID == uuid.Nil()) {
			httpx.WriteError(w, http.StatusBadRequest, "invalid cursor")
			return
		}

		page, err := reader.List(r.Context(), podsecurity.Query{
			ClusterID: scope.ClusterID,
			Namespace: scope.Namespace,
			PodUID:    params.Get("pod_uid"),
			After:     after,
			Limit:     limit,
		})
		if err != nil {
			httpx.WriteError(w, http.StatusServiceUnavailable, "event store unavailable")
			return
		}
		httpx.WriteEventPage(w, page)
	}
}

package handler

import (
	"context"
	"net/http"
	"uuid"

	"k8s.io/apimachinery/pkg/util/validation"

	"cargowatch/internal/event"
	"cargowatch/internal/event/podsecurity"
	"cargowatch/internal/httpx"
)

type Reader interface {
	List(context.Context, podsecurity.Query) (event.Page[podsecurity.Event, podsecurity.Key], error)
}

func List(reader Reader) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		params := r.URL.Query()
		rawCluster := params.Get("cluster_id")
		cluster, err := uuid.Parse(rawCluster)
		if err != nil || cluster == uuid.Nil() || cluster.String() != rawCluster || len(params["cluster_id"]) != 1 {
			httpx.WriteError(w, http.StatusBadRequest, "a valid cluster_id is required")
			return
		}
		namespace := params.Get("namespace")
		if namespace != "" && len(validation.IsDNS1123Label(namespace)) != 0 {
			httpx.WriteError(w, http.StatusBadRequest, "invalid namespace")
			return
		}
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
			ClusterID: cluster,
			Namespace: namespace,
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

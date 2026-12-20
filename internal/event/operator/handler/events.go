package handler

import (
	"context"
	"math"
	"net/http"
	"net/url"
	"time"

	"k8s.io/apimachinery/pkg/util/validation"

	"cargowatch/internal/event"
	"cargowatch/internal/event/operator"
	"cargowatch/internal/httpx"
)

type Reader interface {
	List(context.Context, operator.Query) (event.Page[operator.Event, operator.Key], error)
}

func List(reader Reader) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		params, err := url.ParseQuery(r.URL.RawQuery)
		if err != nil {
			httpx.WriteError(w, http.StatusBadRequest, "invalid query")
			return
		}
		for name, values := range params {
			switch name {
			case "cluster_id", "namespace", "actor_id", "action", "from", "through", "limit", "cursor":
			default:
				httpx.WriteError(w, http.StatusBadRequest, "unknown filter")
				return
			}
			if len(values) != 1 || values[0] == "" {
				httpx.WriteError(w, http.StatusBadRequest, "empty or repeated filter")
				return
			}
		}

		clusterID, namespace := params.Get("cluster_id"), params.Get("namespace")
		if _, ok := httpx.ParseUUID(clusterID); clusterID != "" && !ok {
			httpx.WriteError(w, http.StatusBadRequest, "invalid cluster_id")
			return
		}
		if namespace != "" && (clusterID == "" || len(validation.IsDNS1123Label(namespace)) != 0) {
			httpx.WriteError(w, http.StatusBadRequest, "namespace requires a cluster and a valid label")
			return
		}
		actor := params.Get("actor_id")
		if _, ok := httpx.ParseUUID(actor); actor != "" && !ok {
			httpx.WriteError(w, http.StatusBadRequest, "invalid actor_id")
			return
		}
		action := operator.Action(params.Get("action"))
		if action != "" && !action.Valid() {
			httpx.WriteError(w, http.StatusBadRequest, "invalid action")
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
			httpx.WriteError(w, http.StatusBadRequest, "invalid time range, use RFC3339")
			return
		}

		limit, err := httpx.ParsePageLimit(params.Get("limit"))
		if err != nil {
			httpx.WriteError(w, http.StatusBadRequest, err.Error())
			return
		}
		after, err := httpx.DecodeCursor[operator.Key](params.Get("cursor"))
		if err != nil || after != nil && (after.Version == 0 || after.ChangedUS <= 0) {
			httpx.WriteError(w, http.StatusBadRequest, "invalid cursor")
			return
		}

		page, err := reader.List(r.Context(), operator.Query{
			ClusterID: clusterID,
			Namespace: namespace,
			ActorID:   actor,
			Action:    action,
			FromUS:    from,
			ThroughUS: through,
			Limit:     limit,
			After:     after,
		})
		if err != nil {
			httpx.WriteError(w, http.StatusServiceUnavailable, "operator history unavailable")
			return
		}
		httpx.WriteEventPage(w, page)
	}
}

package runtimehttp

import (
	"encoding/base64"
	"encoding/json"
	"net/http"

	"cargowatch/internal/httpapi/httpx"
	"cargowatch/internal/runtimeevent"
	"cargowatch/internal/service/runtimesvc"
)

func List(svc *runtimesvc.Service) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		params := r.URL.Query()
		limit, ok := httpx.PageLimit(w, params.Get("limit"))
		if !ok {
			return
		}

		filter := runtimeevent.ProcessType(params.Get("type"))
		if filter != runtimeevent.ProcessTypeUnspecified && !filter.Valid() {
			httpx.WriteError(w, http.StatusBadRequest, "invalid type filter")
			return
		}

		var after *runtimesvc.Key
		if raw := params.Get("cursor"); raw != "" {
			data, err := base64.RawURLEncoding.DecodeString(raw)
			var key runtimesvc.Key
			if err != nil || json.Unmarshal(data, &key) != nil || key.ClusterID == "" ||
				key.Node == "" || key.ExecID == "" || !key.Type.Valid() {
				httpx.WriteError(w, http.StatusBadRequest, "invalid cursor")
				return
			}
			after = &key
		}

		query := runtimesvc.Query{
			ClusterID: params.Get("cluster_id"),
			Namespace: params.Get("namespace"),
			Pod:       params.Get("pod"),
			Container: params.Get("container"),
			Type:      filter,
			ExecID:    params.Get("exec_id"),
			After:     after,
			Limit:     limit,
		}
		page, err := svc.List(r.Context(), query)
		if err != nil {
			httpx.WriteError(w, http.StatusServiceUnavailable, "event store unavailable")
			return
		}
		httpx.WriteEventPage(w, page)
	}
}

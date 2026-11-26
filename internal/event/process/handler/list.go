package handler

import (
	"encoding/base64"
	"encoding/json"
	"net/http"

	"cargowatch/internal/event/process"
	"cargowatch/internal/event/process/service"
	"cargowatch/internal/httpx"
)

func List(svc *service.Service) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		params := r.URL.Query()
		limit, ok := httpx.PageLimit(w, params.Get("limit"))
		if !ok {
			return
		}

		filter := process.Type(params.Get("type"))
		if filter != process.TypeUnspecified && !filter.Valid() {
			httpx.WriteError(w, http.StatusBadRequest, "invalid type filter")
			return
		}

		var after *process.Key
		if raw := params.Get("cursor"); raw != "" {
			data, err := base64.RawURLEncoding.DecodeString(raw)
			var key process.Key
			if err != nil || json.Unmarshal(data, &key) != nil || key.ClusterID == "" ||
				key.Node == "" || key.ExecID == "" || !key.Type.Valid() {
				httpx.WriteError(w, http.StatusBadRequest, "invalid cursor")
				return
			}
			after = &key
		}

		query := process.Query{
			OrganizationID: r.PathValue("organization_id"),
			ClusterID:      params.Get("cluster_id"),
			Namespace:      params.Get("namespace"),
			Pod:            params.Get("pod"),
			Container:      params.Get("container"),
			Type:           filter,
			ExecID:         params.Get("exec_id"),
			After:          after,
			Limit:          limit,
		}
		page, err := svc.List(r.Context(), query)
		if err != nil {
			httpx.WriteError(w, http.StatusServiceUnavailable, "event store unavailable")
			return
		}
		httpx.WriteEventPage(w, page)
	}
}

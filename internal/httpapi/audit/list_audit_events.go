package audithttp

import (
	"encoding/base64"
	"encoding/json"
	"net/http"

	"cargowatch/internal/httpapi/httpx"
	"cargowatch/internal/service/auditsvc"
)

func List(svc *auditsvc.Service) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		params := r.URL.Query()
		limit, ok := httpx.PageLimit(w, params.Get("limit"))
		if !ok {
			return
		}

		var after *auditsvc.Key
		if raw := params.Get("cursor"); raw != "" {
			data, err := base64.RawURLEncoding.DecodeString(raw)
			var key auditsvc.Key
			if err != nil || json.Unmarshal(data, &key) != nil || key.ClusterID == "" || key.AuditID == "" || key.Stage == "" {
				httpx.WriteError(w, http.StatusBadRequest, "invalid cursor")
				return
			}
			after = &key
		}

		query := auditsvc.Query{
			ClusterID: params.Get("cluster_id"),
			Actor:     params.Get("actor"),
			Namespace: params.Get("namespace"),
			Outcome:   params.Get("outcome"),
			Verb:      params.Get("verb"),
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

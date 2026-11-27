package audithttp

import (
	"encoding/base64"
	"encoding/json"
	"net/http"

	"cargowatch/internal/audit"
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

		filter := audit.Outcome(params.Get("outcome"))
		switch filter {
		case audit.OutcomeUnspecified, audit.OutcomeAccepted, audit.OutcomeRedirected,
			audit.OutcomeUnauthenticated, audit.OutcomeForbidden, audit.OutcomeRequestError,
			audit.OutcomeServerError, audit.OutcomeUnknown:
		default:
			httpx.WriteError(w, http.StatusBadRequest, "invalid outcome filter")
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
			Outcome:   filter,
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

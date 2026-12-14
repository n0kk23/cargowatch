package handler

import (
	"context"
	"net/http"
	"net/url"
	"time"
	"uuid"

	"cargowatch/internal/detection"
	"cargowatch/internal/event"
	"cargowatch/internal/event/timeline"
	"cargowatch/internal/httpx"
)

type Reader interface {
	List(context.Context, timeline.Query) (event.Page[timeline.Event, timeline.Key], error)
}

func List(reader Reader, maxWindow time.Duration) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		params, err := url.ParseQuery(r.URL.RawQuery)
		ids := params["cluster_id"]
		if err != nil || len(ids) != 1 {
			httpx.WriteError(w, http.StatusBadRequest, "one valid cluster_id is required")
			return
		}
		clusterID, err := uuid.Parse(ids[0])
		if err != nil || clusterID == uuid.Nil() || clusterID.String() != ids[0] {
			httpx.WriteError(w, http.StatusBadRequest, "one valid cluster_id is required")
			return
		}

		namespace, pod := r.PathValue("namespace"), r.PathValue("pod")
		if namespace == "" || pod == "" {
			httpx.WriteError(w, http.StatusBadRequest, "namespace and pod are required")
			return
		}
		from, fromErr := time.Parse(time.RFC3339, params.Get("from"))
		through, throughErr := time.Parse(time.RFC3339, params.Get("through"))
		if fromErr != nil || throughErr != nil || through.Before(from) || through.Sub(from) > maxWindow {
			httpx.WriteError(w, http.StatusBadRequest, "from and through must define an RFC3339 range up to "+maxWindow.String())
			return
		}

		limit, err := httpx.ParsePageLimit(params.Get("limit"))
		if err != nil {
			httpx.WriteError(w, http.StatusBadRequest, err.Error())
			return
		}
		after, err := httpx.DecodeCursor[timeline.Key](params.Get("cursor"))
		if err != nil || after != nil && (after.ID == "" || after.OccurredUS < from.UnixMicro() || after.OccurredUS > through.UnixMicro()) {
			httpx.WriteError(w, http.StatusBadRequest, "invalid cursor")
			return
		}
		if after != nil {
			switch after.Source {
			case detection.KubernetesAudit, detection.Tetragon, detection.Hubble, detection.PodSecurity:
			default:
				httpx.WriteError(w, http.StatusBadRequest, "invalid cursor source")
				return
			}
		}

		query := timeline.Query{
			ClusterID:             clusterID.String(),
			Namespace:             namespace,
			RestrictFlowNamespace: httpx.IsNamespaceScoped(r.Context()),
			Pod:                   pod,
			From:                  from,
			Through:               through,
			After:                 after,
			Limit:                 limit,
		}
		page, err := reader.List(r.Context(), query)
		if err != nil {
			httpx.WriteError(w, http.StatusServiceUnavailable, "event store unavailable")
			return
		}
		httpx.WriteEventPage(w, page)
	}
}

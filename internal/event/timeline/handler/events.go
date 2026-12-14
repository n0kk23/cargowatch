package handler

import (
	"context"
	"net/http"
	"time"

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
		scope := httpx.EventScopeFrom(r.Context())
		params := scope.Params

		namespace, pod := scope.Namespace, r.PathValue("pod")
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
			ClusterID:             scope.ClusterID.String(),
			Namespace:             namespace,
			RestrictFlowNamespace: scope.NamespaceRestricted,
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

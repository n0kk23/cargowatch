package handler

import (
	"errors"
	"net/http"

	"go.uber.org/zap"

	"cargowatch/internal/event"
	"cargowatch/internal/event/process"
	"cargowatch/internal/event/process/service"
	"cargowatch/internal/httpx"
)

func Ingest(svc *service.Service, cluster event.Cluster, logger *zap.Logger) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		data := http.MaxBytesReader(w, r.Body, httpx.MaxWebhookBytes)
		result, err := svc.Ingest(r.Context(), cluster, data, httpx.MaxWebhookBytes+1)
		if err == nil && len(result.Rejected) > 0 && logger != nil {
			logger.Warn(
				"Tetragon batch contained rejected records",
				zap.String("clusterId", cluster.ClusterID),
				zap.Int("accepted", result.Accepted),
				zap.Int("filtered", result.Filtered),
				zap.Int("rejected", len(result.Rejected)),
			)
		}
		switch {
		case err == nil && len(result.Rejected) > 0 && result.Accepted == 0:
			httpx.WriteJSON(w, http.StatusBadRequest, IngestResponse(result))
		case err == nil && len(result.Rejected) > 0:
			httpx.WriteJSON(w, http.StatusOK, IngestResponse(result))
		case err == nil:
			w.WriteHeader(http.StatusNoContent)
		case errors.Is(err, event.ErrInvalidPayload):
			if _, ok := errors.AsType[*http.MaxBytesError](err); ok {
				httpx.WriteError(w, http.StatusRequestEntityTooLarge, "runtime payload is too large")
				return
			}
			httpx.WriteError(w, http.StatusBadRequest, "invalid Tetragon event batch")
		default:
			httpx.WriteError(w, http.StatusServiceUnavailable, "event store unavailable")
		}
	}
}

func List(svc *service.Service) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		query, err := parseListQuery(r)
		if err != nil {
			httpx.WriteError(w, http.StatusBadRequest, err.Error())
			return
		}

		page, err := svc.List(r.Context(), query)
		if err != nil {
			httpx.WriteError(w, http.StatusServiceUnavailable, "event store unavailable")
			return
		}
		httpx.WriteEventPage(w, page)
	}
}

func parseListQuery(r *http.Request) (process.Query, error) {
	params := r.URL.Query()
	query := process.Query{
		OrganizationID: r.PathValue("organization_id"),
		ClusterID:      params.Get("cluster_id"),
		Namespace:      params.Get("namespace"),
		Pod:            params.Get("pod"),
		Container:      params.Get("container"),
		Type:           process.Type(params.Get("type")),
		ExecID:         params.Get("exec_id"),
	}

	limit, err := httpx.ParsePageLimit(params.Get("limit"))
	if err != nil {
		return process.Query{}, err
	}
	if query.Type != process.TypeUnspecified && !query.Type.Valid() {
		return process.Query{}, errors.New("invalid type filter")
	}

	after, err := httpx.DecodeCursor[process.Key](params.Get("cursor"))
	if err != nil {
		return process.Query{}, err
	}
	if after != nil && (after.ClusterID == "" || after.Node == "" || after.ExecID == "" || !after.Type.Valid()) {
		return process.Query{}, errors.New("invalid cursor")
	}

	query.Limit = limit
	query.After = after
	return query, nil
}

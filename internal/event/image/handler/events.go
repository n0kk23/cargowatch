package handler

import (
	"context"
	"errors"
	"net/http"
	"uuid"

	"cargowatch/internal/event"
	"cargowatch/internal/event/image"
	"cargowatch/internal/event/image/observation"
	"cargowatch/internal/httpx"
)

type Service interface {
	Ingest(context.Context, uuid.UUID, []image.Event) error
	List(context.Context, image.Query) (event.Page[image.Event, image.Key], error)
}

func Ingest(svc Service, clusterID uuid.UUID) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		input, err := observation.Read(http.MaxBytesReader(w, r.Body, httpx.MaxWebhookBytes))
		if err != nil {
			if _, ok := errors.AsType[*http.MaxBytesError](err); ok {
				httpx.WriteError(w, http.StatusRequestEntityTooLarge, "image observation is too large")
				return
			}
			httpx.WriteError(w, http.StatusBadRequest, "invalid image observation")
			return
		}
		records, err := input.Normalize()
		if err != nil {
			httpx.WriteError(w, http.StatusBadRequest, "invalid image observation")
			return
		}

		switch err := svc.Ingest(r.Context(), clusterID, records); {
		case err == nil:
			w.WriteHeader(http.StatusNoContent)
		case errors.Is(err, event.ErrInvalidPayload):
			httpx.WriteError(w, http.StatusBadRequest, "invalid image event scope")
		default:
			httpx.WriteError(w, http.StatusServiceUnavailable, "event store unavailable")
		}
	}
}

func List(svc Service) http.HandlerFunc {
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

func parseListQuery(r *http.Request) (image.Query, error) {
	scope := httpx.EventScopeFrom(r.Context())
	params := scope.Params
	query := image.Query{
		ClusterID: scope.ClusterID.String(),
		Namespace: scope.Namespace,
		Node:      params.Get("node"),
		PodUID:    params.Get("pod_uid"),
		ImageID:   params.Get("image_id"),
		Kind:      image.Kind(params.Get("kind")),
	}

	limit, err := httpx.ParsePageLimit(params.Get("limit"))
	if err != nil {
		return image.Query{}, err
	}
	switch query.Kind {
	case "", image.Used, image.Pulled, image.PullFailed, image.Cached, image.Imported:
	default:
		return image.Query{}, errors.New("invalid image event kind")
	}

	after, err := httpx.DecodeCursor[image.Key](params.Get("cursor"))
	if err != nil {
		return image.Query{}, err
	}
	if after != nil && (after.ClusterID != query.ClusterID || after.Source == "" || after.ID == "" ||
		(after.Node == "" && after.Source != image.Kubelet)) {
		return image.Query{}, errors.New("invalid cursor")
	}

	query.Limit = limit
	query.After = after
	return query, nil
}

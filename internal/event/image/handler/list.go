package handler

import (
	"encoding/base64"
	"encoding/json"
	"net/http"

	"cargowatch/internal/event/image"
	"cargowatch/internal/event/image/service"
	"cargowatch/internal/httpx"
)

func List(svc *service.Service) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		params := r.URL.Query()
		limit, ok := httpx.PageLimit(w, params.Get("limit"))
		if !ok {
			return
		}

		filter := image.Kind(params.Get("kind"))
		switch filter {
		case "", image.Used, image.Pulled, image.PullFailed, image.Cached, image.Imported:
		default:
			httpx.WriteError(w, http.StatusBadRequest, "invalid image event kind")
			return
		}

		var after *image.Key
		if raw := params.Get("cursor"); raw != "" {
			data, err := base64.RawURLEncoding.DecodeString(raw)
			var key image.Key
			if err != nil || json.Unmarshal(data, &key) != nil ||
				key.ClusterID == "" || key.Node == "" || key.Source == "" || key.ID == "" {
				httpx.WriteError(w, http.StatusBadRequest, "invalid cursor")
				return
			}
			after = &key
		}

		page, err := svc.List(r.Context(), image.Query{
			OrganizationID: r.PathValue("organization_id"),
			ClusterID:      params.Get("cluster_id"),
			Node:           params.Get("node"),
			PodUID:         params.Get("pod_uid"),
			ImageID:        params.Get("image_id"),
			Kind:           filter,
			After:          after,
			Limit:          limit,
		})
		if err != nil {
			httpx.WriteError(w, http.StatusServiceUnavailable, "event store unavailable")
			return
		}
		httpx.WriteEventPage(w, page)
	}
}

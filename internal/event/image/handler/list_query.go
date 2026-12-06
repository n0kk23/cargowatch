package handler

import (
	"errors"
	"net/http"

	"cargowatch/internal/event/image"
	"cargowatch/internal/httpx"
)

func parseListQuery(r *http.Request) (image.Query, error) {
	params := r.URL.Query()
	query := image.Query{
		OrganizationID: r.PathValue("organization_id"),
		ClusterID:      params.Get("cluster_id"),
		Node:           params.Get("node"),
		PodUID:         params.Get("pod_uid"),
		ImageID:        params.Get("image_id"),
		Kind:           image.Kind(params.Get("kind")),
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
	if after != nil && (after.ClusterID == "" || after.Source == "" || after.ID == "" ||
		(after.Node == "" && after.Source != image.Kubelet)) {
		return image.Query{}, errors.New("invalid cursor")
	}

	query.Limit = limit
	query.After = after
	return query, nil
}

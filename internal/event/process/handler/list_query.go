package handler

import (
	"errors"
	"net/http"

	"cargowatch/internal/event/process"
	"cargowatch/internal/httpx"
)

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

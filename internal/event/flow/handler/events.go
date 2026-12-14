package handler

import (
	"context"
	"errors"
	"net/http"
	"uuid"

	"cargowatch/internal/event"
	"cargowatch/internal/event/flow"
	"cargowatch/internal/httpx"
)

type Service interface {
	List(context.Context, flow.Query) (event.Page[flow.Event, flow.Key], error)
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

func parseListQuery(r *http.Request) (flow.Query, error) {
	params := r.URL.Query()
	query := flow.Query{
		ClusterID:       params.Get("cluster_id"),
		Namespace:       params.Get("namespace"),
		WithinNamespace: httpx.IsNamespaceScoped(r.Context()),
		Pod:             params.Get("pod"),
		Verdict:         flow.Verdict(params.Get("verdict")),
		Protocol:        flow.Protocol(params.Get("protocol")),
	}
	cluster, err := uuid.Parse(query.ClusterID)
	if err != nil || cluster == uuid.Nil() || cluster.String() != query.ClusterID {
		return flow.Query{}, errors.New("valid cluster_id required")
	}
	if query.Verdict != "" && !query.Verdict.Valid() {
		return flow.Query{}, errors.New("invalid verdict")
	}
	if query.Protocol != "" && !query.Protocol.Valid() {
		return flow.Query{}, errors.New("invalid protocol")
	}

	query.Limit, err = httpx.ParsePageLimit(params.Get("limit"))
	if err != nil {
		return flow.Query{}, err
	}
	query.After, err = httpx.DecodeCursor[flow.Key](params.Get("cursor"))
	if err != nil {
		return flow.Query{}, err
	}
	if key := query.After; key != nil {
		id, err := uuid.Parse(key.ID)
		if err != nil || id == uuid.Nil() || id.String() != key.ID || key.ClusterID != query.ClusterID {
			return flow.Query{}, errors.New("invalid cursor")
		}
	}
	return query, nil
}

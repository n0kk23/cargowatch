package handler

import (
	"context"
	"errors"
	"net/http"

	"cargowatch/internal/event"
	"cargowatch/internal/event/audit"
	"cargowatch/internal/event/audit/kubernetes"
	"cargowatch/internal/httpx"
)

type Service interface {
	Ingest(context.Context, event.Cluster, []audit.Event) error
	List(context.Context, audit.Query) (event.Page[audit.Event, audit.Key], error)
}

func Ingest(svc Service, cluster event.Cluster) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		data := http.MaxBytesReader(w, r.Body, httpx.MaxWebhookBytes)
		records, err := kubernetes.Read(data)
		if err != nil {
			if _, ok := errors.AsType[*http.MaxBytesError](err); ok {
				httpx.WriteError(w, http.StatusRequestEntityTooLarge, "audit payload is too large")
				return
			}
			httpx.WriteError(w, http.StatusBadRequest, "invalid Kubernetes audit EventList")
			return
		}

		switch err := svc.Ingest(r.Context(), cluster, records); {
		case err == nil:
			w.WriteHeader(http.StatusNoContent)
		case errors.Is(err, event.ErrInvalidPayload):
			httpx.WriteError(w, http.StatusBadRequest, "invalid audit event scope")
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

func parseListQuery(r *http.Request) (audit.Query, error) {
	params := r.URL.Query()
	query := audit.Query{
		OrganizationID: r.PathValue("organization_id"),
		ClusterID:      params.Get("cluster_id"),
		Actor:          params.Get("actor"),
		Namespace:      params.Get("namespace"),
		Outcome:        audit.Outcome(params.Get("outcome")),
		Verb:           params.Get("verb"),
	}

	limit, err := httpx.ParsePageLimit(params.Get("limit"))
	if err != nil {
		return audit.Query{}, err
	}
	switch query.Outcome {
	case audit.OutcomeUnspecified, audit.OutcomeAccepted, audit.OutcomeRedirected,
		audit.OutcomeUnauthenticated, audit.OutcomeForbidden, audit.OutcomeRequestError,
		audit.OutcomeServerError, audit.OutcomeUnknown:
	default:
		return audit.Query{}, errors.New("invalid outcome filter")
	}

	after, err := httpx.DecodeCursor[audit.Key](params.Get("cursor"))
	if err != nil {
		return audit.Query{}, err
	}
	if after != nil && (after.ClusterID == "" || after.AuditID == "" || after.Stage == "") {
		return audit.Query{}, errors.New("invalid cursor")
	}

	query.Limit = limit
	query.After = after
	return query, nil
}

package handler

import (
	"errors"
	"net/http"

	"cargowatch/internal/event/audit"
	"cargowatch/internal/httpx"
)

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

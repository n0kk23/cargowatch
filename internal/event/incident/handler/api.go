package handler

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"strings"
	"uuid"

	"cargowatch/internal/event"
	"cargowatch/internal/event/incident"
	"cargowatch/internal/httpx"
)

const requestBytes = 262_144 // bytes per incident mutation, including encoded alert keys

type Service interface {
	List(context.Context, incident.Query) (event.Page[incident.Summary, incident.Key], error)
	Get(context.Context, incident.Scope, uuid.UUID) (incident.Investigation, error)
	Create(context.Context, incident.Scope, incident.Edit, *uuid.UUID) (incident.Summary, error)
	Update(context.Context, incident.Scope, uuid.UUID, uuid.UUID, incident.Edit, *uuid.UUID) (incident.Summary, error)
}

type Actor func(context.Context) *uuid.UUID

func scope(r *http.Request) incident.Scope {
	s := httpx.EventScopeFrom(r.Context())
	return incident.Scope{ClusterID: s.ClusterID, Namespace: s.Namespace}
}

func List(service Service) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		params := httpx.EventScopeFrom(r.Context()).Params
		limit, err := httpx.ParsePageLimit(params.Get("limit"))
		if err != nil {
			httpx.WriteError(w, http.StatusBadRequest, err.Error())
			return
		}
		after, err := httpx.DecodeCursor[incident.Key](params.Get("cursor"))
		if err != nil {
			httpx.WriteError(w, http.StatusBadRequest, "invalid cursor")
			return
		}
		assignee := params.Get("assignee")
		if _, ok := httpx.ParseUUID(assignee); assignee != "" && !ok {
			httpx.WriteError(w, http.StatusBadRequest, "invalid incident parameters")
			return
		}

		page, err := service.List(r.Context(), incident.Query{
			Scope:    scope(r),
			Status:   incident.Status(params.Get("status")),
			Severity: incident.Severity(params.Get("severity")),
			Assignee: assignee,
			Search:   strings.TrimSpace(params.Get("q")),
			Limit:    limit,
			After:    after,
		})
		if err != nil {
			writeIncidentError(w, err)
			return
		}
		httpx.WriteEventPage(w, page)
	}
}

func Get(service Service) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		id, ok := httpx.ParseUUID(r.PathValue("incident_id"))
		if !ok {
			httpx.WriteError(w, http.StatusBadRequest, "invalid incident ID")
			return
		}

		result, err := service.Get(r.Context(), scope(r), id)
		if err != nil {
			writeIncidentError(w, err)
			return
		}
		httpx.WriteJSON(w, http.StatusOK, result)
	}
}

func decode[T incident.Edit | UpdateRequest](w http.ResponseWriter, r *http.Request, body *T) bool {
	decoder := json.NewDecoder(http.MaxBytesReader(w, r.Body, requestBytes))
	decoder.DisallowUnknownFields()
	err := decoder.Decode(body)
	if err == nil {
		var trailing json.RawMessage
		err = decoder.Decode(&trailing)
		if err == io.EOF {
			return true
		}
	}
	if _, ok := errors.AsType[*http.MaxBytesError](err); ok {
		httpx.WriteError(w, http.StatusRequestEntityTooLarge, "incident request too large")
	} else {
		httpx.WriteError(w, http.StatusBadRequest, "invalid incident request")
	}
	return false
}

func Create(service Service, actor Actor) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		var body incident.Edit
		if !decode(w, r, &body) {
			return
		}
		if body.Assignee != nil && *body.Assignee != "" {
			if _, ok := httpx.ParseUUID(*body.Assignee); !ok {
				httpx.WriteError(w, http.StatusBadRequest, "assignee must be a user UUID or empty")
				return
			}
		}

		result, err := service.Create(r.Context(), scope(r), body, actor(r.Context()))
		if err != nil {
			writeIncidentError(w, err)
			return
		}
		httpx.WriteJSON(w, http.StatusCreated, result)
	}
}

func Update(service Service, actor Actor) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		id, ok := httpx.ParseUUID(r.PathValue("incident_id"))
		if !ok {
			httpx.WriteError(w, http.StatusBadRequest, "invalid incident ID")
			return
		}

		var body UpdateRequest
		if !decode(w, r, &body) {
			return
		}
		if body.Revision == uuid.Nil() {
			httpx.WriteError(w, http.StatusBadRequest, "revision is required")
			return
		}
		if body.Assignee != nil && *body.Assignee != "" {
			if _, ok := httpx.ParseUUID(*body.Assignee); !ok {
				httpx.WriteError(w, http.StatusBadRequest, "assignee must be a user UUID or empty")
				return
			}
		}

		result, err := service.Update(r.Context(), scope(r), id, body.Revision, body.Edit, actor(r.Context()))
		if err != nil {
			writeIncidentError(w, err)
			return
		}
		httpx.WriteJSON(w, http.StatusOK, result)
	}
}

func writeIncidentError(w http.ResponseWriter, err error) {
	invalid, ok := errors.AsType[*incident.ValidationError](err)
	switch {
	case ok:
		httpx.WriteError(w, http.StatusBadRequest, invalid.Error())
	case errors.Is(err, incident.ErrNotFound):
		httpx.WriteError(w, http.StatusNotFound, incident.ErrNotFound.Error())
	case errors.Is(err, incident.ErrEvidence):
		httpx.WriteError(w, http.StatusNotFound, incident.ErrEvidence.Error())
	case errors.Is(err, incident.ErrConflict):
		httpx.WriteError(w, http.StatusConflict, incident.ErrConflict.Error())
	default:
		httpx.WriteError(w, http.StatusServiceUnavailable, "incident store unavailable")
	}
}

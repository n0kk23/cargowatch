package handler

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"time"

	"github.com/google/uuid"

	"cargowatch/internal/clusterregistry"
	"cargowatch/internal/httpx"
)

const maxCreateBytes = 1_024 // 1 KiB

type Registry interface {
	CreateOrganization(context.Context, uuid.UUID) error
	CreateCluster(context.Context, uuid.UUID, uuid.UUID) error
}

type createRequest struct {
	ID string `json:"id"`
}

func CreateOrganization(registry Registry) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		id, ok := readID(w, r)
		if !ok {
			return
		}

		ctx, cancel := context.WithTimeout(r.Context(), 2*time.Second)
		defer cancel()
		if err := registry.CreateOrganization(ctx, id); err != nil {
			writeCreateError(w, err)
			return
		}
		httpx.WriteJSON(w, http.StatusCreated, createRequest{ID: id.String()})
	}
}

func CreateCluster(registry Registry) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		id, ok := readID(w, r)
		if !ok {
			return
		}
		rawOrganizationID := r.PathValue("organization_id")
		organizationID, err := uuid.Parse(rawOrganizationID)
		if err != nil || organizationID == uuid.Nil || organizationID.String() != rawOrganizationID {
			httpx.WriteError(w, http.StatusBadRequest, "invalid organization ID")
			return
		}

		ctx, cancel := context.WithTimeout(r.Context(), 2*time.Second)
		defer cancel()
		if err := registry.CreateCluster(ctx, organizationID, id); err != nil {
			writeCreateError(w, err)
			return
		}
		httpx.WriteJSON(w, http.StatusCreated, struct {
			ID             uuid.UUID `json:"id"`
			OrganizationID uuid.UUID `json:"organizationId"`
		}{ID: id, OrganizationID: organizationID})
	}
}

func readID(w http.ResponseWriter, r *http.Request) (uuid.UUID, bool) {
	decoder := json.NewDecoder(http.MaxBytesReader(w, r.Body, maxCreateBytes))
	decoder.DisallowUnknownFields()
	var req createRequest
	err := decoder.Decode(&req)
	if err == nil {
		err = decoder.Decode(new(json.RawMessage))
		if err == io.EOF {
			id, parseErr := uuid.Parse(req.ID)
			if parseErr == nil && id != uuid.Nil && id.String() == req.ID {
				return id, true
			}
		}
	}

	if _, ok := errors.AsType[*http.MaxBytesError](err); ok {
		httpx.WriteError(w, http.StatusRequestEntityTooLarge, "request body is too large")
	} else {
		httpx.WriteError(w, http.StatusBadRequest, "expected a JSON object with a valid id UUID")
	}
	return uuid.Nil, false
}

func writeCreateError(w http.ResponseWriter, err error) {
	switch {
	case errors.Is(err, clusterregistry.ErrAlreadyExists):
		httpx.WriteError(w, http.StatusConflict, "registry entry already exists")
	case errors.Is(err, clusterregistry.ErrOrganizationNotFound):
		httpx.WriteError(w, http.StatusNotFound, "organization not found")
	default:
		httpx.WriteError(w, http.StatusServiceUnavailable, "cluster registry unavailable")
	}
}

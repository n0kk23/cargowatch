package handler

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"

	"github.com/google/uuid"

	"cargowatch/internal/cluster"
	"cargowatch/internal/httpx"
)

const maxRequestBytes = 1_024 // 1 KiB

type Registry interface {
	CreateCluster(context.Context, uuid.UUID) (cluster.Cluster, error)
	ListClusters(context.Context, uuid.UUID) ([]cluster.Cluster, error)
	SetClusterEnabled(context.Context, uuid.UUID, uuid.UUID, bool, int64) error
}

func Create(registry Registry) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		organizationID, ok := pathID(w, r, "organization_id")
		if !ok {
			return
		}

		created, err := registry.CreateCluster(r.Context(), organizationID)
		switch {
		case errors.Is(err, cluster.ErrOrganizationNotFound):
			httpx.WriteError(w, http.StatusNotFound, err.Error())
		case err != nil:
			httpx.WriteError(w, http.StatusServiceUnavailable, "cluster registry unavailable")
		default:
			httpx.WriteJSON(w, http.StatusCreated, clusterResponse(created))
		}
	}
}

func List(registry Registry) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		organizationID, ok := pathID(w, r, "organization_id")
		if !ok {
			return
		}

		clusters, err := registry.ListClusters(r.Context(), organizationID)
		if err != nil {
			httpx.WriteError(w, http.StatusServiceUnavailable, "cluster registry unavailable")
			return
		}
		items := make([]clusterResponse, len(clusters))
		for i, registered := range clusters {
			items[i] = clusterResponse(registered)
		}
		httpx.WriteJSON(w, http.StatusOK, items)
	}
}

func Update(registry Registry) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		organizationID, ok := pathID(w, r, "organization_id")
		if !ok {
			return
		}
		clusterID, ok := pathID(w, r, "cluster_id")
		if !ok {
			return
		}

		var req updateClusterRequest
		const invalidRequest = "expected a JSON object with an isEnabled boolean and a positive version"
		if !decodeRequest(w, r, &req, invalidRequest) {
			return
		}
		if req.IsEnabled == nil {
			httpx.WriteError(w, http.StatusBadRequest, invalidRequest)
			return
		}

		err := registry.SetClusterEnabled(r.Context(), organizationID, clusterID, *req.IsEnabled, req.Version)
		switch {
		case errors.Is(err, cluster.ErrInvalidVersion):
			httpx.WriteError(w, http.StatusBadRequest, invalidRequest)
		case errors.Is(err, cluster.ErrClusterNotFound):
			httpx.WriteError(w, http.StatusNotFound, err.Error())
		case errors.Is(err, cluster.ErrVersionConflict):
			httpx.WriteError(w, http.StatusConflict, err.Error())
		case err != nil:
			httpx.WriteError(w, http.StatusServiceUnavailable, "cluster registry unavailable")
		default:
			w.WriteHeader(http.StatusNoContent)
		}
	}
}

func decodeRequest(w http.ResponseWriter, r *http.Request, dst any, invalidMessage string) bool {
	decoder := json.NewDecoder(http.MaxBytesReader(w, r.Body, maxRequestBytes))
	decoder.DisallowUnknownFields()
	err := decoder.Decode(dst)
	if err == nil {
		err = decoder.Decode(new(json.RawMessage))
		if err == io.EOF {
			return true
		}
	}

	if _, ok := errors.AsType[*http.MaxBytesError](err); ok {
		httpx.WriteError(w, http.StatusRequestEntityTooLarge, "request body is too large")
	} else {
		httpx.WriteError(w, http.StatusBadRequest, invalidMessage)
	}
	return false
}

func pathID(w http.ResponseWriter, r *http.Request, name string) (uuid.UUID, bool) {
	raw := r.PathValue(name)
	id, err := uuid.Parse(raw)
	if err != nil || id == uuid.Nil || id.String() != raw {
		httpx.WriteError(w, http.StatusBadRequest, "invalid "+name)
		return uuid.Nil, false
	}
	return id, true
}

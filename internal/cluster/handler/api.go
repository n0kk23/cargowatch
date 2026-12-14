package handler

import (
	"cmp"
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"time"
	"uuid"

	"cargowatch/internal/cluster"
	"cargowatch/internal/httpx"
)

const maxRequestBytes = 1_024 // 1 KiB

type Registry interface {
	CreateCluster(context.Context, string) (cluster.Cluster, error)
	ListClusters(context.Context) ([]cluster.Cluster, error)
	SetClusterEnabled(context.Context, uuid.UUID, bool, int64) error
	DeleteCluster(context.Context, uuid.UUID) error
}

func Create(registry Registry) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		var req createClusterRequest
		if !decodeRequest(w, r, &req, true) {
			return
		}

		created, err := registry.CreateCluster(r.Context(), req.Name)
		switch {
		case errors.Is(err, cluster.ErrInvalidName):
			httpx.WriteError(w, http.StatusBadRequest, err.Error())
		case err != nil:
			httpx.WriteError(w, http.StatusServiceUnavailable, "cluster registry unavailable")
		default:
			httpx.WriteJSON(w, http.StatusCreated, responseFromCluster(created, time.Time{}, defaultReportStaleIntervals))
		}
	}
}

func List(registry Registry, visible func(context.Context, uuid.UUID) bool, staleIntervals int32) http.HandlerFunc {
	staleIntervals = cmp.Or(staleIntervals, defaultReportStaleIntervals)
	return func(w http.ResponseWriter, r *http.Request) {
		clusters, err := registry.ListClusters(r.Context())
		if err != nil {
			httpx.WriteError(w, http.StatusServiceUnavailable, "cluster registry unavailable")
			return
		}
		now := time.Now()
		items := make([]clusterResponse, 0, len(clusters))
		for _, registered := range clusters {
			if visible == nil || visible(r.Context(), registered.ID) {
				items = append(items, responseFromCluster(registered, now, staleIntervals))
			}
		}
		httpx.WriteJSON(w, http.StatusOK, items)
	}
}

func Update(registry Registry) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		clusterID, ok := pathID(w, r, "cluster_id")
		if !ok {
			return
		}

		var req updateClusterRequest
		if !decodeRequest(w, r, &req, false) {
			return
		}
		if req.IsEnabled == nil {
			httpx.WriteError(w, http.StatusBadRequest, "isEnabled is required")
			return
		}

		err := registry.SetClusterEnabled(r.Context(), clusterID, *req.IsEnabled, req.Version)
		switch {
		case errors.Is(err, cluster.ErrInvalidVersion):
			httpx.WriteError(w, http.StatusBadRequest, cluster.ErrInvalidVersion.Error())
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

func Delete(registry Registry) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		clusterID, ok := pathID(w, r, "cluster_id")
		if !ok {
			return
		}

		err := registry.DeleteCluster(r.Context(), clusterID)
		switch {
		case errors.Is(err, cluster.ErrClusterNotFound):
			httpx.WriteError(w, http.StatusNotFound, err.Error())
		case err != nil:
			httpx.WriteError(w, http.StatusServiceUnavailable, "cluster registry unavailable")
		default:
			w.WriteHeader(http.StatusNoContent)
		}
	}
}

func decodeRequest(w http.ResponseWriter, r *http.Request, dst any, allowEmpty bool) bool {
	decoder := json.NewDecoder(http.MaxBytesReader(w, r.Body, maxRequestBytes))
	decoder.DisallowUnknownFields()
	err := decoder.Decode(dst)
	if allowEmpty && err == io.EOF {
		return true
	}
	if err == nil {
		err = decoder.Decode(new(json.RawMessage))
		if err == io.EOF {
			return true
		}
	}

	if _, ok := errors.AsType[*http.MaxBytesError](err); ok {
		httpx.WriteError(w, http.StatusRequestEntityTooLarge, "request body is too large")
	} else {
		httpx.WriteError(w, http.StatusBadRequest, "invalid JSON body")
	}
	return false
}

func pathID(w http.ResponseWriter, r *http.Request, name string) (uuid.UUID, bool) {
	raw := r.PathValue(name)
	id, err := uuid.Parse(raw)
	if err != nil || id == uuid.Nil() || id.String() != raw {
		httpx.WriteError(w, http.StatusBadRequest, "invalid "+name)
		return uuid.Nil(), false
	}
	return id, true
}

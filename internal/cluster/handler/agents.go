package handler

import (
	"context"
	"errors"
	"net/http"
	"time"
	"uuid"

	"cargowatch/internal/cluster"
	"cargowatch/internal/httpx"
	ingestservice "cargowatch/internal/ingest/service"
)

type AgentRegistrar interface {
	RegisterAgent(context.Context, ingestservice.AgentID, uuid.UUID) error
}

func RegisterAgent(registrar AgentRegistrar, timeout time.Duration) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		clusterID, ok := pathID(w, r, "cluster_id")
		if !ok {
			return
		}
		agentID, ok := pathID(w, r, "agent_id")
		if !ok {
			return
		}

		ctx, cancel := context.WithTimeout(r.Context(), timeout)
		defer cancel()
		err := registrar.RegisterAgent(ctx, ingestservice.AgentID(agentID), clusterID)
		switch {
		case err == nil:
			w.WriteHeader(http.StatusNoContent)
		case errors.Is(err, cluster.ErrClusterNotFound):
			httpx.WriteError(w, http.StatusNotFound, "cluster not found")
		case errors.Is(err, ingestservice.ErrAgentAlreadyBound):
			httpx.WriteError(w, http.StatusConflict, err.Error())
		default:
			httpx.WriteError(w, http.StatusServiceUnavailable, "agent registry unavailable")
		}
	}
}

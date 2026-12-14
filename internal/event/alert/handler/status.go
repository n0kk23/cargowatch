package handler

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"uuid"

	"cargowatch/internal/event/alert"
	"cargowatch/internal/httpx"
)

const statusRequestBytes = 1_024 // maximum status request body in bytes

type StatusUpdater interface {
	UpdateStatus(context.Context, uuid.UUID, alert.Key, alert.Status, *uuid.UUID) (alert.State, error)
}

type StatusActor func(context.Context, uuid.UUID) (*uuid.UUID, bool)

func UpdateStatus(updater StatusUpdater, actorFor StatusActor) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		clusterID := httpx.EventScopeFrom(r.Context()).ClusterID
		var actor *uuid.UUID
		if actorFor != nil {
			var allowed bool
			actor, allowed = actorFor(r.Context(), clusterID)
			if !allowed {
				httpx.WriteError(w, http.StatusForbidden, "cluster operator required")
				return
			}
		}

		key, err := alert.ID(r.PathValue("alert_id")).Key()
		if err != nil {
			httpx.WriteError(w, http.StatusBadRequest, "invalid alert ID")
			return
		}
		var body statusRequest
		decoder := json.NewDecoder(http.MaxBytesReader(w, r.Body, statusRequestBytes))
		decoder.DisallowUnknownFields()
		if err := decoder.Decode(&body); err != nil {
			httpx.WriteError(w, http.StatusBadRequest, "invalid alert status request")
			return
		}
		var trailing json.RawMessage
		if err := decoder.Decode(&trailing); err != io.EOF || body.Status != alert.Acknowledged && body.Status != alert.Resolved {
			httpx.WriteError(w, http.StatusBadRequest, "status must be acknowledged or resolved")
			return
		}

		state, err := updater.UpdateStatus(r.Context(), clusterID, key, body.Status, actor)
		switch {
		case errors.Is(err, alert.ErrAlertNotFound):
			httpx.WriteError(w, http.StatusNotFound, err.Error())
		case errors.Is(err, alert.ErrStatusConflict):
			httpx.WriteError(w, http.StatusConflict, err.Error())
		case err != nil:
			httpx.WriteError(w, http.StatusServiceUnavailable, "alert status unavailable")
		default:
			httpx.WriteJSON(w, http.StatusOK, state)
		}
	}
}

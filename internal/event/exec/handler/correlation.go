package handler

import (
	"context"
	"errors"
	"net/http"
	"strings"

	"cargowatch/internal/event/exec"
	"cargowatch/internal/httpx"
)

type Matcher interface {
	Find(context.Context, string, string, string) (exec.Result, error)
}

func Find(matcher Matcher) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		clusterID := strings.TrimSpace(r.URL.Query().Get("cluster_id"))
		if clusterID == "" {
			httpx.WriteError(w, http.StatusBadRequest, "cluster_id is required")
			return
		}

		result, err := matcher.Find(r.Context(), r.PathValue("organization_id"), clusterID, r.PathValue("audit_id"))
		switch {
		case errors.Is(err, exec.ErrEventNotFound):
			httpx.WriteError(w, http.StatusNotFound, "audit event not found")
		case err != nil:
			httpx.WriteError(w, http.StatusServiceUnavailable, "event store unavailable")
		default:
			httpx.WriteJSON(w, http.StatusOK, result)
		}
	}
}

package httpapi

import (
	"context"
	"errors"
	"net/http"
	"strings"
	"time"

	"cargowatch/internal/execmatch"
)

func matchExec(matcher *execmatch.Matcher) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		clusterID := strings.TrimSpace(r.URL.Query().Get("cluster_id"))
		if clusterID == "" {
			writeError(w, http.StatusBadRequest, "cluster_id is required")
			return
		}

		ctx, cancel := context.WithTimeout(r.Context(), 5*time.Second)
		defer cancel()

		result, err := matcher.Find(ctx, clusterID, r.PathValue("audit_id"))
		switch {
		case errors.Is(err, execmatch.ErrEventNotFound):
			writeError(w, http.StatusNotFound, "audit event not found")
		case err != nil:
			writeError(w, http.StatusServiceUnavailable, "event store unavailable")
		default:
			writeJSON(w, http.StatusOK, result)
		}
	}
}

package handler

import (
	"context"
	"errors"
	"net/http"

	"cargowatch/internal/event/exec"
	"cargowatch/internal/httpx"
)

type Matcher interface {
	Find(context.Context, string, string, string) (exec.Result, error)
}

func Find(matcher Matcher) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		scope := httpx.EventScopeFrom(r.Context())
		result, err := matcher.Find(r.Context(), scope.ClusterID.String(), r.PathValue("audit_id"), scope.Namespace)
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

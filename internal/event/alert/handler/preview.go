package handler

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"strings"
	"time"

	"cargowatch/internal/cluster"
	"cargowatch/internal/detection"
	"cargowatch/internal/httpx"
)

type DetectionPreview interface {
	Run(context.Context, detection.PreviewQuery) (detection.PreviewResult, error)
}

func PreviewDetectionRule(preview DetectionPreview, maxWindow time.Duration) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		var body detectionPreviewRequest
		if !decodeSettingsRequest(w, r, &body) || body.Source == "" || strings.TrimSpace(body.Condition) == "" {
			httpx.WriteError(w, http.StatusBadRequest, "source and condition are required in a valid request")
			return
		}
		if body.From.IsZero() || body.Through.IsZero() || body.Through.Before(body.From) {
			httpx.WriteError(w, http.StatusBadRequest, "from and through must be an ordered RFC3339 time range")
			return
		}
		if body.Through.Sub(body.From) > maxWindow {
			httpx.WriteError(w, http.StatusBadRequest, fmt.Sprintf("preview time range exceeds %s", maxWindow))
			return
		}
		if !body.From.Equal(body.From.Truncate(time.Microsecond)) || !body.Through.Equal(body.Through.Truncate(time.Microsecond)) {
			httpx.WriteError(w, http.StatusBadRequest, "preview timestamps must have microsecond precision or coarser")
			return
		}

		scope := httpx.EventScopeFrom(r.Context())
		result, err := preview.Run(r.Context(), detection.PreviewQuery{
			ClusterID:       scope.ClusterID,
			Namespace:       scope.Namespace,
			WithinNamespace: scope.NamespaceRestricted,
			From:            body.From,
			Through:         body.Through,
			Source:          body.Source,
			Condition:       body.Condition,
		})
		if err != nil {
			invalid, isInvalid := errors.AsType[*detection.InvalidManagedRule](err)
			switch {
			case isInvalid:
				httpx.WriteError(w, http.StatusBadRequest, invalid.Error())
			case errors.Is(err, cluster.ErrClusterNotFound):
				httpx.WriteError(w, http.StatusNotFound, "cluster not found")
			default:
				httpx.WriteError(w, http.StatusServiceUnavailable, "detection preview unavailable")
			}
			return
		}

		examples := make([]detectionPreviewExample, 0, len(result.Examples))
		for _, example := range result.Examples {
			examples = append(examples, detectionPreviewExample{Namespace: example.Namespace, EventKey: example.EventKey, Event: example.Event})
		}
		httpx.WriteJSON(w, http.StatusOK, detectionPreviewResponse{
			Scanned:          result.Scanned,
			Matched:          result.Matched,
			EvaluationErrors: result.EvaluationErrors,
			Truncated:        result.Truncated,
			ByNamespace:      result.ByNamespace,
			Examples:         examples,
		})
	}
}

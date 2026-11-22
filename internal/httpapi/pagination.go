package httpapi

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"net/http"
	"strconv"
	"time"
)

type eventPage[T any] struct {
	Items      []T    `json:"items"`
	NextCursor string `json:"next_cursor,omitempty"`
}

func pageLimit(w http.ResponseWriter, raw string) (int, bool) {
	if raw == "" {
		return 100, true
	}

	value, err := strconv.Atoi(raw)
	if err != nil || value < 1 || value > 500 {
		writeError(w, http.StatusBadRequest, "limit must be an integer between 1 and 500")
		return 0, false
	}
	return value, true
}

func writeEventPage[T, K any](w http.ResponseWriter, ctx context.Context, limit int,
	load func(context.Context) ([]T, error), key func(T) K,
) {
	ctx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()

	records, err := load(ctx)
	if err != nil {
		writeError(w, http.StatusServiceUnavailable, "event store unavailable")
		return
	}
	if records == nil {
		records = []T{}
	}

	result := eventPage[T]{Items: records}
	if len(records) > limit {
		result.Items = records[:limit]
		data, err := json.Marshal(key(result.Items[limit-1]))
		if err != nil {
			writeError(w, http.StatusInternalServerError, "could not encode cursor")
			return
		}
		result.NextCursor = base64.RawURLEncoding.EncodeToString(data)
	}
	writeJSON(w, http.StatusOK, result)
}

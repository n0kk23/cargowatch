package httpx

import (
	"encoding/base64"
	"encoding/json"
	"net/http"
	"strconv"

	"cargowatch/internal/service"
)

type EventPage[T any] struct {
	Items      []T    `json:"items"`
	NextCursor string `json:"next_cursor,omitempty"`
}

func PageLimit(w http.ResponseWriter, raw string) (int, bool) {
	if raw == "" {
		return 100, true
	}

	value, err := strconv.Atoi(raw)
	if err != nil || value < 1 || value > 500 {
		WriteError(w, http.StatusBadRequest, "limit must be an integer between 1 and 500")
		return 0, false
	}
	return value, true
}

func WriteEventPage[T, K any](w http.ResponseWriter, page service.Page[T, K]) {
	result := EventPage[T]{Items: page.Items}
	if page.Next != nil {
		data, err := json.Marshal(page.Next)
		if err != nil {
			WriteError(w, http.StatusInternalServerError, "could not encode cursor")
			return
		}
		result.NextCursor = base64.RawURLEncoding.EncodeToString(data)
	}
	WriteJSON(w, http.StatusOK, result)
}

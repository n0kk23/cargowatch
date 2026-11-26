package httpx

import (
	"encoding/base64"
	"encoding/json"
	"errors"
	"net/http"
	"strconv"

	"cargowatch/internal/event"
)

type EventPage[T any] struct {
	Items      []T    `json:"items"`
	NextCursor string `json:"nextCursor,omitempty"`
}

func ParsePageLimit(raw string) (int, error) {
	if raw == "" {
		return 100, nil
	}

	value, err := strconv.Atoi(raw)
	if err != nil || value < 1 || value > 500 {
		return 0, errors.New("limit must be an integer between 1 and 500")
	}
	return value, nil
}

func DecodeCursor[K any](raw string) (*K, error) {
	if raw == "" {
		return nil, nil
	}

	data, err := base64.RawURLEncoding.DecodeString(raw)
	var key K
	if err != nil || json.Unmarshal(data, &key) != nil {
		return nil, errors.New("invalid cursor")
	}
	return &key, nil
}

func WriteEventPage[T, K any](w http.ResponseWriter, page event.Page[T, K]) {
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

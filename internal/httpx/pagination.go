package httpx

import (
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"strconv"

	"cargowatch/internal/event"
)

const (
	defaultPageLimit = 100
	maxPageLimit     = 500
)

func ParsePageLimit(raw string) (int, error) {
	if raw == "" {
		return defaultPageLimit, nil
	}

	value, err := strconv.Atoi(raw)
	if err != nil || value < 1 || value > maxPageLimit {
		return 0, fmt.Errorf("limit must be an integer between 1 and %d", maxPageLimit)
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

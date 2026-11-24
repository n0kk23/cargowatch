package observation

import (
	"encoding/json"
	"errors"
	"io"

	"cargowatch/internal/event/image"
)

func Read(input io.Reader, clusterID string) ([]image.Event, error) {
	raw, err := io.ReadAll(input)
	if err != nil {
		return nil, err
	}
	var payload Input
	if err := json.Unmarshal(raw, &payload); err != nil {
		return nil, err
	}

	if payload.Import == nil {
		return podEvents(clusterID, payload.Pod, payload.Events)
	}
	if payload.Pod != nil || len(payload.Events) != 0 {
		return nil, errors.New("invalid node import record")
	}
	event, err := payload.Import.event(clusterID)
	if err != nil {
		return nil, err
	}
	return []image.Event{event}, nil
}

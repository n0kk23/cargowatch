package observation

import (
	"errors"

	"cargowatch/internal/event/image"
)

func (payload Input) Normalize(clusterID string) ([]image.Event, error) {
	if payload.Import == nil {
		if payload.Pod == nil && len(payload.Events) > 0 {
			records := appendKubeletEvents(nil, clusterID, nil, nil, payload.Events)
			if len(records) == 0 {
				return nil, errors.New("no usable kubelet image events")
			}
			return records, nil
		}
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

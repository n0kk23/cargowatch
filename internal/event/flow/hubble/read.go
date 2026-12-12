package hubble

import (
	"encoding/json"
	"io"
	"uuid"

	"cargowatch/internal/event"
	"cargowatch/internal/event/flow"
)

// Read decodes the agent's projected observations, never a caller-provided cluster scope.
func Read(payload io.Reader) ([]flow.Observation, error) {
	decoder := json.NewDecoder(payload)
	decoder.DisallowUnknownFields()
	var records []flow.Observation
	for {
		var record flow.Observation
		err := decoder.Decode(&record)
		if err == io.EOF && len(records) > 0 {
			return records, nil
		}
		if err != nil {
			return nil, event.ErrInvalidPayload
		}

		id, err := uuid.Parse(record.ID)
		if err != nil || id == uuid.Nil() || id.String() != record.ID || record.ObservedAt.IsZero() ||
			record.Node == "" || !record.Source.IP.IsValid() || !record.Destination.IP.IsValid() ||
			!record.Protocol.Valid() || !record.Verdict.Valid() {
			return nil, event.ErrInvalidPayload
		}
		records = append(records, record)
	}
}

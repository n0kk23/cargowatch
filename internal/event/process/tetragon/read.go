package tetragon

import (
	"bufio"
	"bytes"
	"errors"
	"fmt"
	"io"

	"github.com/cilium/tetragon/api/v1/tetragon"
	"google.golang.org/protobuf/encoding/protojson"

	"cargowatch/internal/event/process"
)

const maxBatchEvents = 1000

// Read reads the newline-delimited JSON export of Tetragon events.
func Read(input io.Reader, clusterID string, maxLineBytes int) ([]process.Event, error) {
	if clusterID == "" {
		return nil, errors.New("cluster ID is required")
	}

	decoder := protojson.UnmarshalOptions{DiscardUnknown: true}
	scanner := bufio.NewScanner(input)
	scanner.Buffer(nil, maxLineBytes)
	records := make([]process.Event, 0)
	line := 0

	for scanner.Scan() {
		data := bytes.TrimSpace(scanner.Bytes())
		if len(data) == 0 {
			continue
		}

		line++
		if line > maxBatchEvents {
			return nil, fmt.Errorf("batch exceeds %d runtime events", maxBatchEvents)
		}
		var source tetragon.GetEventsResponse
		if err := decoder.Unmarshal(data, &source); err != nil {
			return nil, fmt.Errorf("invalid Tetragon event %d", line)
		}

		record, err := containerProcessEvent(&source, clusterID)
		if err != nil {
			return nil, fmt.Errorf("runtime event %d: %w", line, err)
		}
		if record != nil {
			records = append(records, *record)
		}
	}
	if err := scanner.Err(); err != nil {
		return nil, fmt.Errorf("read Tetragon event batch: %w", err)
	}
	return records, nil
}

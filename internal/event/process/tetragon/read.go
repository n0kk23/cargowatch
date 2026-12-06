package tetragon

import (
	"bufio"
	"bytes"
	"errors"
	"fmt"
	"io"

	"github.com/cilium/tetragon/api/v1/tetragon"
	"google.golang.org/protobuf/encoding/protojson"
)

const maxBatchEvents = 1000

// Read reads the newline-delimited JSON export of Tetragon events.
func Read(input io.Reader, clusterID string, maxLineBytes int) (Batch, error) {
	if clusterID == "" {
		return Batch{}, errors.New("cluster ID is required")
	}

	decoder := protojson.UnmarshalOptions{DiscardUnknown: true}
	scanner := bufio.NewScanner(input)
	scanner.Buffer(nil, maxLineBytes)
	var batch Batch
	line, events := 0, 0

	for scanner.Scan() {
		line++
		data := bytes.TrimSpace(scanner.Bytes())
		if len(data) == 0 {
			continue
		}

		events++
		if events > maxBatchEvents {
			return Batch{}, fmt.Errorf("batch exceeds %d runtime events", maxBatchEvents)
		}
		var source tetragon.GetEventsResponse
		if err := decoder.Unmarshal(data, &source); err != nil {
			batch.Rejected = append(batch.Rejected, Rejection{Line: line, Reason: InvalidEncoding})
			continue
		}

		record, err := containerProcessEvent(&source, clusterID)
		if err != nil {
			batch.Rejected = append(batch.Rejected, Rejection{Line: line, Reason: InvalidMetadata})
			continue
		}
		if record != nil {
			batch.Records = append(batch.Records, *record)
		} else {
			batch.Filtered++
		}
	}
	if err := scanner.Err(); err != nil {
		return Batch{}, fmt.Errorf("read Tetragon event batch: %w", err)
	}
	return batch, nil
}

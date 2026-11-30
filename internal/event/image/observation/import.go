package observation

import (
	"errors"
	"strings"
	"time"

	"cargowatch/internal/event/image"
)

type ImportRecord struct {
	RecordID   string    `json:"recordId"`
	OccurredAt time.Time `json:"occurredAt"`
	Node       string    `json:"node"`
	Image      string    `json:"image"`
	ImageID    string    `json:"imageId"`
}

func (record ImportRecord) event(clusterID string) (image.Event, error) {
	if record.OccurredAt.IsZero() || strings.TrimSpace(record.RecordID) == "" ||
		strings.TrimSpace(record.Node) == "" || strings.TrimSpace(record.Image) == "" ||
		strings.TrimSpace(record.ImageID) == "" {
		return image.Event{}, errors.New("invalid node import record")
	}

	return image.Event{
		ID:            record.RecordID,
		OccurredAt:    record.OccurredAt.UTC(),
		ClusterID:     clusterID,
		Node:          record.Node,
		ReportedImage: record.Image,
		ImageID:       record.ImageID,
		Kind:          image.Imported,
		Source:        image.NodeImportLog,
		Origin:        image.ManualImport,
	}, nil
}

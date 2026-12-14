package ingest

import (
	"context"
	"time"
	"uuid"

	"go.uber.org/zap"

	"cargowatch/internal/ingest/service"
	"cargowatch/internal/secret"
)

type ProgressRecorder interface {
	RecordProcessedBatch(context.Context, uuid.UUID, service.Source) error
}

func TrackProgress(process func(context.Context, service.AcceptedBatch) error, recorder ProgressRecorder, timeout time.Duration, logger *zap.Logger) func(context.Context, service.AcceptedBatch) error {
	return func(ctx context.Context, batch service.AcceptedBatch) error {
		if err := process(ctx, batch); err != nil {
			return err
		}

		// A failed status write must not replay events and detection that already succeeded.
		ctx, cancel := context.WithTimeout(ctx, timeout)
		defer cancel()
		if err := recorder.RecordProcessedBatch(ctx, batch.ClusterID, batch.Batch.Source); err != nil {
			logger.Warn(
				"Ingest progress write failed",
				zap.Stringer("clusterId", batch.ClusterID),
				zap.Stringer("batchId", batch.Batch.ID),
				zap.String("source", string(batch.Batch.Source)),
				zap.Error(secret.RedactError(err)),
			)
		}
		return nil
	}
}

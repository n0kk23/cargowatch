package postgres

import (
	"context"
	"database/sql"
	"fmt"
	"time"
	"uuid"

	"go.uber.org/zap"

	"cargowatch/internal/ingest/service"
	"cargowatch/internal/postgres/queries"
	"cargowatch/internal/secret"
)

// Limit each pruning transaction to this many expired receipt rows.
const kafkaReceiptPruneBatchRows = 1_000

type KafkaBatchStore struct {
	db     *sql.DB
	window time.Duration
}

func NewKafkaBatchStore(db *sql.DB, window time.Duration) *KafkaBatchStore {
	return &KafkaBatchStore{db: db, window: window}
}

func (s *KafkaBatchStore) PublishOnce(ctx context.Context, batch service.AcceptedBatch, publish func() error) (bool, error) {
	return s.once(ctx, batch, false, publish)
}

func (s *KafkaBatchStore) ProcessOnce(ctx context.Context, batch service.AcceptedBatch, process func() error) error {
	_, err := s.once(ctx, batch, true, process)
	return err
}

func (s *KafkaBatchStore) once(ctx context.Context, batch service.AcceptedBatch, processed bool, run func() error) (bool, error) {
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return false, fmt.Errorf("begin Kafka receipt: %w", secret.RedactError(err))
	}
	defer func() { _ = tx.Rollback() }()

	q := queries.New(tx)
	batchID := uuid.UUID(batch.Batch.ID)
	claimed, err := q.ClaimKafkaBatch(ctx, queries.ClaimKafkaBatchParams{ClusterID: batch.ClusterID, BatchID: batchID, Processed: processed})
	if err != nil {
		return false, fmt.Errorf("claim Kafka receipt: %w", secret.RedactError(err))
	}
	if claimed == 0 {
		return true, nil
	}

	// The unique row serializes attempts across replicas. A failed operation
	// rolls back its claim so the agent or consumer can retry.
	if err := run(); err != nil {
		return false, err
	}
	err = q.ExpireKafkaBatchAt(ctx, queries.ExpireKafkaBatchAtParams{
		WindowSeconds: s.window.Seconds(),
		ClusterID:     batch.ClusterID,
		BatchID:       batchID,
		Processed:     processed,
	})
	if err != nil {
		return false, fmt.Errorf("expire Kafka receipt: %w", secret.RedactError(err))
	}
	if err := tx.Commit(); err != nil {
		return false, fmt.Errorf("commit Kafka receipt: %w", secret.RedactError(err))
	}
	return false, nil
}

func (s *KafkaBatchStore) RunCleanup(ctx context.Context, interval, timeout time.Duration, logger *zap.Logger) error {
	ticker := time.NewTicker(interval)
	defer ticker.Stop()

	q := queries.New(s.db)
	for {
		select {
		case <-ctx.Done():
			return nil
		case <-ticker.C:
			cleanupCtx, cancel := context.WithTimeout(ctx, timeout)
			for cleanupCtx.Err() == nil {
				count, err := q.PruneExpiredKafkaBatches(cleanupCtx, kafkaReceiptPruneBatchRows)
				if err != nil {
					if ctx.Err() == nil {
						logger.Warn("prune expired Kafka receipts", zap.Error(secret.RedactError(err)))
					}
					break
				}
				if count < kafkaReceiptPruneBatchRows {
					break
				}
			}
			cancel()
		}
	}
}

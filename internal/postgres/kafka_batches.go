package postgres

import (
	"context"
	"database/sql"
	"errors"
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
	queries        *queries.Queries
	window         time.Duration
	requestTimeout time.Duration
}

func NewKafkaBatchStore(db *sql.DB, window, requestTimeout time.Duration) *KafkaBatchStore {
	return &KafkaBatchStore{queries: queries.New(db), window: window, requestTimeout: requestTimeout}
}

func (s *KafkaBatchStore) PublishOnce(ctx context.Context, batch service.AcceptedBatch, publish func(context.Context) error) (bool, error) {
	return s.once(ctx, batch, false, publish)
}

func (s *KafkaBatchStore) ProcessOnce(ctx context.Context, batch service.AcceptedBatch, process func(context.Context) error) error {
	_, err := s.once(ctx, batch, true, process)
	return err
}

func (s *KafkaBatchStore) once(ctx context.Context, batch service.AcceptedBatch, processed bool, run func(context.Context) error) (bool, error) {
	deadline, bounded := ctx.Deadline()
	if !bounded {
		deadline = time.Now().Add(s.requestTimeout)
	}
	ctx, cancel := context.WithDeadline(ctx, deadline)
	defer cancel()

	if err := ctx.Err(); err != nil {
		return false, err
	}
	batchID := uuid.UUID(batch.Batch.ID)
	owner := uuid.New()
	// The claim survives a crash and stays valid through the last bounded receipt write.
	leaseSeconds := time.Until(deadline).Seconds() + s.requestTimeout.Seconds()
	claimed, err := s.queries.ClaimKafkaBatch(ctx, queries.ClaimKafkaBatchParams{
		ClusterID:    batch.ClusterID,
		BatchID:      batchID,
		Processed:    processed,
		OwnerID:      owner,
		LeaseSeconds: leaseSeconds,
	})
	if err != nil {
		return false, fmt.Errorf("claim Kafka receipt: %w", secret.RedactError(err))
	}
	if claimed == 0 {
		confirmed, err := s.queries.KafkaBatchConfirmed(ctx, queries.KafkaBatchConfirmedParams{ClusterID: batch.ClusterID, BatchID: batchID, Processed: processed})
		if err != nil && !errors.Is(err, sql.ErrNoRows) {
			return false, fmt.Errorf("check Kafka receipt: %w", secret.RedactError(err))
		}
		if confirmed.Valid && confirmed.Bool {
			return true, nil
		}
		return false, errors.New("Kafka batch is already in progress")
	}

	// Network I/O runs without holding a PostgreSQL transaction or connection.
	runErr := run(ctx)
	receiptCtx, finish := context.WithTimeout(context.WithoutCancel(ctx), s.requestTimeout)
	defer finish()
	if runErr != nil {
		err := s.queries.ReleaseKafkaBatch(receiptCtx, queries.ReleaseKafkaBatchParams{
			ClusterID: batch.ClusterID,
			BatchID:   batchID,
			Processed: processed,
			OwnerID:   owner,
		})
		if err != nil {
			return false, errors.Join(runErr, fmt.Errorf("release Kafka receipt: %w", secret.RedactError(err)))
		}
		return false, runErr
	}
	confirmed, err := s.queries.ConfirmKafkaBatch(receiptCtx, queries.ConfirmKafkaBatchParams{
		WindowSeconds: s.window.Seconds(),
		ClusterID:     batch.ClusterID,
		BatchID:       batchID,
		Processed:     processed,
		OwnerID:       owner,
	})
	if err != nil {
		return false, fmt.Errorf("confirm Kafka receipt: %w", secret.RedactError(err))
	}
	if confirmed == 0 {
		return false, errors.New("Kafka batch claim expired")
	}
	return false, nil
}

func (s *KafkaBatchStore) RunCleanup(ctx context.Context, interval, timeout time.Duration, logger *zap.Logger) error {
	ticker := time.NewTicker(interval)
	defer ticker.Stop()

	for {
		select {
		case <-ctx.Done():
			return nil
		case <-ticker.C:
			cleanupCtx, cancel := context.WithTimeout(ctx, timeout)
			for cleanupCtx.Err() == nil {
				count, err := s.queries.PruneExpiredKafkaBatches(cleanupCtx, kafkaReceiptPruneBatchRows)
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

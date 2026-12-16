package eventstore

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"time"
	"uuid"

	"cargowatch/internal/eventstore/queries"
	"cargowatch/internal/ingest/service"
	"cargowatch/internal/secret"
)

type KafkaBatchStore struct {
	db             *ClickHouse
	window         time.Duration
	requestTimeout time.Duration
}

func NewKafkaBatchStore(db *ClickHouse, window, requestTimeout time.Duration) *KafkaBatchStore {
	return &KafkaBatchStore{db: db, window: window, requestTimeout: requestTimeout}
}

func (s *KafkaBatchStore) Check(ctx context.Context) error {
	return s.db.queries.CheckKafkaReceipts(ctx)
}

func (s *KafkaBatchStore) PublishWithReceipt(ctx context.Context, batch service.AcceptedBatch, publish func(context.Context) error) (bool, error) {
	return s.once(ctx, batch, false, publish)
}

func (s *KafkaBatchStore) ProcessWithReceipt(ctx context.Context, batch service.AcceptedBatch, process func(context.Context) error) error {
	_, err := s.once(ctx, batch, true, process)
	return err
}

func (s *KafkaBatchStore) once(ctx context.Context, batch service.AcceptedBatch, processed bool, run func(context.Context) error) (bool, error) {
	if _, bounded := ctx.Deadline(); !bounded {
		var cancel context.CancelFunc
		ctx, cancel = context.WithTimeout(ctx, s.requestTimeout)
		defer cancel()
	}
	if err := ctx.Err(); err != nil {
		return false, err
	}

	key := queries.FindKafkaReceiptParams{
		ClusterID: batch.ClusterID.String(),
		BatchID:   uuid.UUID(batch.Batch.ID).String(),
		Processed: processed,
	}
	// A receipt records a completed effect. Replicas can race before it
	// exists, or crash after the effect and before recording it. The broker
	// may deliver either attempt, so the stored effects must be idempotent.

	if _, err := s.db.queries.FindKafkaReceipt(ctx, key); !errors.Is(err, sql.ErrNoRows) {
		if err != nil {
			return false, fmt.Errorf("check Kafka receipt: %w", secret.RedactError(err))
		}
		return true, nil
	}

	if err := run(ctx); err != nil {
		return false, err
	}
	receiptCtx, finish := context.WithTimeout(context.WithoutCancel(ctx), s.requestTimeout)
	defer finish()
	if err := s.db.queries.WriteKafkaReceipt(receiptCtx, queries.WriteKafkaReceiptParams{
		ClusterID: key.ClusterID,
		BatchID:   key.BatchID,
		Processed: key.Processed,
		ExpiresUs: time.Now().Add(s.window).UnixMicro(),
	}); err != nil {
		return false, fmt.Errorf("confirm Kafka receipt: %w", secret.RedactError(err))
	}
	return false, nil
}

package kafka

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/twmb/franz-go/pkg/kgo"
	"go.uber.org/zap"
	"google.golang.org/protobuf/proto"

	"cargowatch/internal/event"
	"cargowatch/internal/ingest/service"
	ingestv1 "cargowatch/internal/ingest/v1"
	"cargowatch/internal/ingest/wire"
)

const (
	group           = "cargowatch_ingest"
	quarantineTopic = "cargowatch.ingest.quarantine.v1"
	retryDelay      = 2 * time.Second
	recordTimeout   = 30 * time.Second
)

type Consumer struct {
	conn *kgo.Client
}

func OpenConsumer(ctx context.Context, addr string) (*Consumer, error) {
	conn, err := kgo.NewClient(
		kgo.SeedBrokers(addr),
		kgo.ConsumerGroup(group),
		kgo.ConsumeTopics(ingestTopic),
		kgo.DisableAutoCommit(),
		kgo.BlockRebalanceOnPoll(),
	)
	if err != nil {
		return nil, fmt.Errorf("failed to open kafka conn: %w", err)
	}

	if err := conn.Ping(ctx); err != nil {
		conn.Close()
		return nil, fmt.Errorf("failed to ping kafka conn: %w", err)
	}

	return &Consumer{conn: conn}, nil
}

func (c *Consumer) Close() {
	c.conn.Close()
}

func (c *Consumer) Check(ctx context.Context) error {
	return c.conn.Ping(ctx)
}

func (c *Consumer) Run(ctx context.Context, process func(context.Context, service.AcceptedBatch) error, logger *zap.Logger) error {
	for ctx.Err() == nil {
		fetches := c.conn.PollRecords(ctx, 1)
		record := fetches.RecordIter()
		var err error
		if !record.Done() {
			recordCtx, cancel := context.WithTimeout(ctx, recordTimeout)
			err = c.handle(recordCtx, record.Next(), process, logger)
			cancel()
		}
		c.conn.AllowRebalance()
		if ctx.Err() != nil {
			return nil
		}
		if err != nil {
			return err
		}
		if err := fetches.Err(); err != nil {
			return fmt.Errorf("poll Kafka record: %w", err)
		}
	}
	return nil
}

func (c *Consumer) handle(ctx context.Context, record *kgo.Record, process func(context.Context, service.AcceptedBatch) error, logger *zap.Logger) error {
	for {
		err := c.processRecord(ctx, record, process)
		if err == nil {
			if err := c.conn.CommitRecords(ctx, record); err != nil {
				return fmt.Errorf("commit Kafka offset: %w", err)
			}
			return nil
		}
		logger.Warn("Kafka record processing will be retried", zap.Error(err),
			zap.Int32("partition", record.Partition), zap.Int64("offset", record.Offset))
		timer := time.NewTimer(retryDelay)
		select {
		case <-ctx.Done():
			timer.Stop()
			return fmt.Errorf("process Kafka record: %w", ctx.Err())
		case <-timer.C:
		}
	}
}

func (c *Consumer) processRecord(ctx context.Context, record *kgo.Record, process func(context.Context, service.AcceptedBatch) error) error {
	reason := ""
	var envelope ingestv1.AcceptedBatch
	if err := proto.Unmarshal(record.Value, &envelope); err != nil {
		reason = "invalidEnvelope"
	} else if batch, err := wire.DecodeAcceptedBatch(&envelope); err != nil {
		reason = "invalidBatch"
	} else if err := process(ctx, batch); errors.Is(err, event.ErrInvalidPayload) {
		reason = "invalidBatch"
	} else {
		return err
	}

	rejected := &kgo.Record{
		Topic: quarantineTopic,
		Key:   []byte(fmt.Sprintf("%d:%d", record.Partition, record.Offset)),
		Value: record.Value,
		Headers: []kgo.RecordHeader{
			{Key: "rejection-reason", Value: []byte(reason)},
			{Key: "original-topic", Value: []byte(record.Topic)},
		},
	}
	return c.conn.ProduceSync(ctx, rejected).FirstErr()
}

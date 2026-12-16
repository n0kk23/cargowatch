package kafka

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/twmb/franz-go/pkg/kerr"
	"github.com/twmb/franz-go/pkg/kgo"
	"go.uber.org/zap"
	"google.golang.org/protobuf/proto"

	"cargowatch/internal/event"
	"cargowatch/internal/ingest/service"
	ingestv1 "cargowatch/internal/ingest/v1"
	"cargowatch/internal/ingest/wire"
)

const (
	group                = "cargowatch_ingest"
	defaultRetryDelay    = 2 * time.Second
	defaultRecordTimeout = 30 * time.Second
)

type ConsumerConfig struct {
	Observer      service.DeliveryObserver
	RetryDelay    time.Duration
	RecordTimeout time.Duration
}

type Consumer struct {
	observer      service.DeliveryObserver
	conn          *kgo.Client
	store         BatchStore
	topics        topicNames
	retryDelay    time.Duration
	recordTimeout time.Duration
}

func OpenConsumer(ctx context.Context, connection Connection, config ConsumerConfig, store BatchStore) (*Consumer, error) {
	conn, err := connection.newClient(
		kgo.ConsumerGroup(connection.topics.group),
		kgo.ConsumeTopics(connection.topics.ingest),
		kgo.DisableAutoCommit(),
		kgo.BlockRebalanceOnPoll(),
	)
	if err != nil {
		return nil, err
	}

	if err := conn.Ping(ctx); err != nil {
		conn.Close()
		return nil, fmt.Errorf("connect Kafka consumer: %w", safeKafkaError(err))
	}

	return &Consumer{
		observer:      config.Observer,
		conn:          conn,
		store:         store,
		topics:        connection.topics,
		retryDelay:    cmp.Or(config.RetryDelay, defaultRetryDelay),
		recordTimeout: cmp.Or(config.RecordTimeout, defaultRecordTimeout),
	}, nil
}

func (c *Consumer) Close() {
	c.conn.Close()
}

func (c *Consumer) Check(ctx context.Context) error {
	topics, err := describeTopics(ctx, c.conn, c.topics)
	if err != nil {
		return err
	}
	for _, topic := range topics {
		if err := kerr.ErrorForCode(topic.ErrorCode); err != nil {
			return fmt.Errorf("kafka topic %q unavailable: %w", *topic.Topic, err)
		}
		if len(topic.Partitions) == 0 {
			return fmt.Errorf("kafka topic %q has no partitions", *topic.Topic)
		}
		for _, partition := range topic.Partitions {
			if partition.Leader < 0 || partition.ErrorCode != 0 {
				return fmt.Errorf("kafka topic %q partition %d unavailable", *topic.Topic, partition.Partition)
			}
		}
	}
	return nil
}

func (c *Consumer) Run(ctx context.Context, process func(context.Context, service.AcceptedBatch) error, logger *zap.Logger) error {
	for ctx.Err() == nil {
		fetches := c.conn.PollRecords(ctx, 1)
		record := fetches.RecordIter()
		if !record.Done() {
			item := record.Next()
			recordCtx, cancel := context.WithTimeout(ctx, c.recordTimeout)
			err := c.handle(recordCtx, item, process, logger)
			cancel()
			if err != nil && ctx.Err() == nil {
				if c.observer != nil {
					c.observer.Retry()
				}
				logger.Warn("Kafka will reread uncommitted record",
					zap.Int32("partition", item.Partition),
					zap.Int64("offset", item.Offset),
					zap.Error(err),
				)
				// Rewind while the partition still belongs to this consumer.
				// The next poll can rejoin the group without advancing the offset.
				c.conn.SetOffsets(map[string]map[int32]kgo.EpochOffset{
					item.Topic: {item.Partition: {Epoch: item.LeaderEpoch, Offset: item.Offset}},
				})
			}
		}
		c.conn.AllowRebalance()
		if ctx.Err() != nil {
			return nil
		}
		if err := fetches.Err(); err != nil {
			return fmt.Errorf("poll Kafka record: %w", safeKafkaError(err))
		}
	}
	return nil
}

func (c *Consumer) handle(ctx context.Context, record *kgo.Record, process func(context.Context, service.AcceptedBatch) error, logger *zap.Logger) error {
	for {
		err := c.processRecord(ctx, record, process)
		if err == nil {
			if err := c.conn.CommitRecords(ctx, record); err != nil {
				return fmt.Errorf("commit Kafka offset: %w", safeKafkaError(err))
			}
			return nil
		}
		logger.Warn("Kafka record processing will be retried",
			zap.Error(err),
			zap.Int32("partition", record.Partition),
			zap.Int64("offset", record.Offset),
		)
		timer := time.NewTimer(c.retryDelay)
		select {
		case <-ctx.Done():
			timer.Stop()
			return fmt.Errorf("process Kafka record: %w", ctx.Err())
		case <-timer.C:
			if c.observer != nil {
				c.observer.Retry()
			}
		}
	}
}

func (c *Consumer) processRecord(ctx context.Context, record *kgo.Record, process func(context.Context, service.AcceptedBatch) error) error {
	reason := ""
	var envelope ingestv1.AcceptedBatch
	if err := proto.Unmarshal(record.Value, &envelope); err != nil {
		reason = "invalidEnvelope"
	} else if batch, err := wire.DecodeAcceptedBatch(&envelope); err != nil {
		reason = service.QuarantineInvalidBatch
	} else {
		batch.PublishedAt = record.Timestamp
		var err error
		if c.store == nil {
			err = process(ctx, batch)
		} else {
			err = c.store.ProcessWithReceipt(ctx, batch, func(attempt context.Context) error { return process(attempt, batch) })
		}
		switch {
		case errors.Is(err, event.ErrInvalidPayload):
			reason = service.QuarantineInvalidBatch
		case errors.Is(err, event.ErrDetectionEvaluation):
			reason = service.QuarantineDetectionEvaluation
		default:
			return err
		}
	}

	rejected := &kgo.Record{
		Topic: c.topics.quarantine,
		Key:   []byte(fmt.Sprintf("%d:%d", record.Partition, record.Offset)),
		Value: record.Value,
		Headers: []kgo.RecordHeader{
			{Key: "rejection-reason", Value: []byte(reason)},
			{Key: "original-topic", Value: []byte(record.Topic)},
		},
	}
	if err := c.conn.ProduceSync(ctx, rejected).FirstErr(); err != nil {
		return fmt.Errorf("publish to Kafka quarantine: %w", safeKafkaError(err))
	}
	if c.observer != nil {
		c.observer.Quarantined()
	}
	return nil
}

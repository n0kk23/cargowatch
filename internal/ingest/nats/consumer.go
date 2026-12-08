package nats

import (
	"context"
	"errors"
	"fmt"
	"strconv"
	"time"

	natsgo "github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"
	"go.uber.org/zap"
	"google.golang.org/protobuf/proto"

	"cargowatch/internal/event"
	"cargowatch/internal/ingest/service"
	ingestv1 "cargowatch/internal/ingest/v1"
	"cargowatch/internal/ingest/wire"
	"cargowatch/internal/secret"
)

const (
	consumerName      = "cargowatch_ingest"
	quarantineStream  = "CARGOWATCH_INGEST_QUARANTINE_V1"
	quarantineSubject = "cargowatch.ingest-quarantine.v1"
	retryDelay        = 2 * time.Second
)

type Consumer struct {
	client   jetstream.JetStream
	stream   jetstream.Stream
	consumer jetstream.Consumer
}

func (p *Broker) OpenConsumer(ctx context.Context) (*Consumer, error) {
	ctx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()

	stream, err := p.client.Stream(ctx, streamName)
	if err != nil {
		return nil, fmt.Errorf("open ingest stream: %w", secret.RedactError(err))
	}
	_, err = p.client.CreateStream(ctx, jetstream.StreamConfig{
		Name:              quarantineStream,
		Subjects:          []string{quarantineSubject + ".*"},
		Storage:           jetstream.FileStorage,
		Discard:           jetstream.DiscardOld,
		MaxMsgsPerSubject: 1,
		MaxBytes:          67_108_864, // bytes
		MaxAge:            7 * 24 * time.Hour,
	})
	if err != nil {
		return nil, fmt.Errorf("open ingest quarantine: %w", secret.RedactError(err))
	}
	consumer, err := stream.CreateConsumer(ctx, jetstream.ConsumerConfig{
		Durable:       consumerName,
		DeliverPolicy: jetstream.DeliverAllPolicy,
		AckPolicy:     jetstream.AckExplicitPolicy,
		AckWait:       30 * time.Second,
		MaxDeliver:    -1,
	})
	if err != nil {
		return nil, fmt.Errorf("open ingest consumer: %w", secret.RedactError(err))
	}

	return &Consumer{client: p.client, stream: stream, consumer: consumer}, nil
}

func (c *Consumer) Check(ctx context.Context) error {
	if _, err := c.consumer.Info(ctx); err != nil {
		return err
	}
	_, err := c.client.Stream(ctx, quarantineStream)
	return err
}

func (c *Consumer) Run(ctx context.Context, process func(context.Context, service.AcceptedBatch) error, logger *zap.Logger) error {
	messages, err := c.consumer.Messages(jetstream.PullMaxMessages(1), jetstream.WithMessagesErrOnMissingHeartbeat(false))
	if err != nil {
		return fmt.Errorf("subscribe to ingest stream: %w", secret.RedactError(err))
	}
	defer messages.Stop()

	for ctx.Err() == nil {
		msg, err := messages.Next(jetstream.NextContext(ctx))
		if ctx.Err() != nil {
			return nil
		}
		if err != nil {
			return fmt.Errorf("receive ingest message: %w", secret.RedactError(err))
		}

		err = c.process(ctx, msg, process, logger)
		if ctx.Err() != nil {
			return nil
		}
		if err != nil {
			logger.Warn("Telemetry processing will be retried", zap.Error(secret.RedactError(err)))
			if err := msg.NakWithDelay(retryDelay); err != nil {
				logger.Warn("Telemetry retry signal failed", zap.Error(secret.RedactError(err)))
			}
		}
	}
	return nil
}

func (c *Consumer) process(ctx context.Context, msg jetstream.Msg, process func(context.Context, service.AcceptedBatch) error, logger *zap.Logger) error {
	meta, err := msg.Metadata()
	if err != nil {
		return err
	}
	var batch ingestv1.AcceptedBatch
	reason := ""
	if err := proto.Unmarshal(msg.Data(), &batch); err != nil {
		reason = "invalidEnvelope"
	} else if accepted, err := wire.DecodeAcceptedBatch(&batch); err != nil {
		reason = "invalidBatch"
	} else if err := process(ctx, accepted); errors.Is(err, event.ErrInvalidPayload) {
		reason = "invalidBatch"
	} else if err != nil {
		return err
	}
	if err := ctx.Err(); err != nil {
		return err
	}

	ctx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	if reason != "" {
		if err := c.quarantine(ctx, msg, meta.Sequence.Stream, reason); err != nil {
			return fmt.Errorf("quarantine telemetry: %w", err)
		}
		logger.Warn(
			"Telemetry batch sent to quarantine",
			zap.String("reason", reason),
			zap.Uint64("streamSequence", meta.Sequence.Stream),
		)
	}
	if c.stream.CachedInfo().Config.Retention == jetstream.LimitsPolicy {
		// Acknowledgments alone do not free space in streams created before work queue retention.
		if err := c.stream.DeleteMsg(ctx, meta.Sequence.Stream); err != nil && !errors.Is(err, jetstream.ErrMsgNotFound) {
			return fmt.Errorf("remove processed telemetry: %w", err)
		}
	}
	return msg.DoubleAck(ctx)
}

func (c *Consumer) quarantine(ctx context.Context, msg jetstream.Msg, sequence uint64, reason string) error {
	sequenceID := strconv.FormatUint(sequence, 10)
	rejected := natsgo.NewMsg(quarantineSubject + "." + sequenceID)
	rejected.Data = msg.Data()
	rejected.Header.Set("CargoWatch-Rejection", reason)
	rejected.Header.Set("CargoWatch-Original-Subject", msg.Subject())
	id := streamName + "." + sequenceID
	_, err := c.client.PublishMsg(ctx, rejected, jetstream.WithMsgID(id), jetstream.WithExpectStream(quarantineStream))
	return err
}

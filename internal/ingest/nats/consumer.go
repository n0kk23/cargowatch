package nats

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"slices"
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
	consumerName             = "cargowatch_ingest"
	quarantineStream         = "CARGOWATCH_INGEST_QUARANTINE_V1"
	quarantineSubject        = "cargowatch.ingest-quarantine.v1"
	defaultRetryDelay        = 2 * time.Second
	defaultAckWait           = 30 * time.Second
	unlimitedDeliveries      = -1
	pullBufferMessages       = 1
	quarantineCopiesPerBatch = 1
	quarantineMaxBytes       = 67_108_864
	quarantineMaxAge         = 7 * 24 * time.Hour
)

type Consumer struct {
	observer       service.DeliveryObserver
	resources      resources
	client         jetstream.JetStream
	consumer       jetstream.Consumer
	requestTimeout time.Duration
	ackInterval    time.Duration
	retryDelay     time.Duration
}

func (p *Broker) OpenConsumer(ctx context.Context) (*Consumer, error) {
	ctx, cancel := context.WithTimeout(ctx, p.requestTimeout)
	defer cancel()

	stream, err := p.client.Stream(ctx, p.resources.stream)
	if err != nil {
		return nil, fmt.Errorf("open ingest stream: %w", secret.RedactError(err))
	}
	if err := prepareQuarantine(ctx, p.client, p.resources); err != nil {
		return nil, fmt.Errorf("open ingest quarantine: %w", secret.RedactError(err))
	}
	consumer, err := openDurableConsumer(ctx, stream, p.consumerAckWait)
	if err != nil {
		return nil, fmt.Errorf("open ingest consumer: %w", secret.RedactError(err))
	}

	consumerConfig := consumer.CachedInfo().Config
	ackWait := cmp.Or(consumerConfig.AckWait, defaultAckWait)
	for _, delay := range consumerConfig.BackOff {
		ackWait = min(ackWait, delay)
	}
	return &Consumer{
		observer:       p.observer,
		resources:      p.resources,
		client:         p.client,
		consumer:       consumer,
		requestTimeout: p.requestTimeout,
		ackInterval:    max(ackWait/2, time.Nanosecond),
		retryDelay:     p.retryDelay,
	}, nil
}

func prepareQuarantine(ctx context.Context, client jetstream.JetStream, names resources) error {
	subject := names.quarantineSubject + ".*"
	stream, err := client.Stream(ctx, names.quarantineStream)
	if errors.Is(err, jetstream.ErrStreamNotFound) {
		stream, err = client.CreateStream(ctx, jetstream.StreamConfig{
			Name:              names.quarantineStream,
			Subjects:          []string{subject},
			Storage:           jetstream.FileStorage,
			Discard:           jetstream.DiscardOld,
			MaxMsgsPerSubject: quarantineCopiesPerBatch,
			MaxBytes:          quarantineMaxBytes,
			MaxAge:            quarantineMaxAge,
		})
		if errors.Is(err, jetstream.ErrStreamNameAlreadyInUse) {
			stream, err = client.Stream(ctx, names.quarantineStream)
		}
	}
	if err != nil {
		return err
	}

	// A compatible operator-managed stream keeps its replication and storage limits.
	config := stream.CachedInfo().Config
	if config.NoAck || config.Storage != jetstream.FileStorage || config.Retention != jetstream.LimitsPolicy ||
		!slices.Equal(config.Subjects, []string{subject}) {
		return fmt.Errorf("JetStream quarantine stream %s requires file storage, limits retention, acknowledgments and subject %s", names.quarantineStream, subject)
	}
	return nil
}

func openDurableConsumer(ctx context.Context, stream jetstream.Stream, ackWait time.Duration) (jetstream.Consumer, error) {
	consumer, err := stream.Consumer(ctx, consumerName)
	if errors.Is(err, jetstream.ErrConsumerNotFound) {
		consumer, err = stream.CreateConsumer(ctx, jetstream.ConsumerConfig{
			Durable:       consumerName,
			DeliverPolicy: jetstream.DeliverAllPolicy,
			AckPolicy:     jetstream.AckExplicitPolicy,
			AckWait:       cmp.Or(ackWait, defaultAckWait),
			MaxDeliver:    unlimitedDeliveries,
		})
		if errors.Is(err, jetstream.ErrConsumerExists) {
			consumer, err = stream.Consumer(ctx, consumerName)
		}
	}
	if err != nil {
		return nil, err
	}

	config := consumer.CachedInfo().Config
	if config.DeliverPolicy != jetstream.DeliverAllPolicy || config.AckPolicy != jetstream.AckExplicitPolicy ||
		config.MaxDeliver != unlimitedDeliveries || config.FilterSubject != "" || len(config.FilterSubjects) != 0 {
		return nil, errors.New("incompatible durable consumer delivery policy")
	}
	if ackWait == 0 {
		return consumer, nil
	}
	if len(config.BackOff) != 0 {
		return nil, errors.New("consumer backoff overrides acknowledgment wait")
	}
	if config.AckWait == ackWait {
		return consumer, nil
	}

	config.AckWait = ackWait
	return stream.UpdateConsumer(ctx, config)
}

func (c *Consumer) Check(ctx context.Context) error {
	if _, err := c.consumer.Info(ctx); err != nil {
		return err
	}
	_, err := c.client.Stream(ctx, c.resources.quarantineStream)
	return err
}

func (c *Consumer) Lag(ctx context.Context) (float64, error) {
	info, err := c.consumer.Info(ctx)
	if err != nil {
		return 0, err
	}
	return float64(info.NumPending) + float64(info.NumAckPending), nil
}

func (c *Consumer) Run(ctx context.Context, process func(context.Context, service.AcceptedBatch) error, logger *zap.Logger) error {
	messages, err := c.consumer.Messages(jetstream.PullMaxMessages(pullBufferMessages), jetstream.WithMessagesErrOnMissingHeartbeat(false))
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
			if err := msg.NakWithDelay(c.retryDelay); err != nil {
				logger.Warn("Telemetry retry signal failed", zap.Error(secret.RedactError(err)))
			} else if c.observer != nil {
				c.observer.Retry()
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
		reason = service.QuarantineInvalidBatch
	} else {
		accepted.PublishedAt = meta.Timestamp
		err := c.processWithAckProgress(ctx, msg, accepted, process, logger)
		switch {
		case errors.Is(err, event.ErrInvalidPayload):
			reason = service.QuarantineInvalidBatch
		case errors.Is(err, event.ErrDetectionEvaluation):
			reason = service.QuarantineDetectionEvaluation
		case err != nil:
			return err
		}
	}
	if err := ctx.Err(); err != nil {
		return err
	}

	ctx, cancel := context.WithTimeout(ctx, c.requestTimeout)
	defer cancel()
	if reason != "" {
		if err := c.quarantine(ctx, msg, meta.Sequence.Stream, reason); err != nil {
			return fmt.Errorf("quarantine telemetry: %w", err)
		}
		if c.observer != nil {
			c.observer.Quarantined()
		}
		logger.Warn(
			"Telemetry batch sent to quarantine",
			zap.String("reason", reason),
			zap.Uint64("streamSequence", meta.Sequence.Stream),
		)
	}
	return msg.DoubleAck(ctx)
}

// Keep a live handler's delivery pending. Once the handler stops or its
// process exits, the broker can hand unacknowledged work to another replica.
func (c *Consumer) processWithAckProgress(ctx context.Context, msg jetstream.Msg, batch service.AcceptedBatch, process func(context.Context, service.AcceptedBatch) error, logger *zap.Logger) error {
	pending, stop := context.WithCancel(ctx)
	done := make(chan struct{})
	defer func() {
		stop()
		<-done
	}()

	go func() {
		defer close(done)
		ticker := time.NewTicker(c.ackInterval)
		defer ticker.Stop()
		for {
			select {
			case <-pending.Done():
				return
			case <-ticker.C:
				if err := msg.InProgress(); err != nil {
					logger.Warn("JetStream acknowledgment extension failed", zap.Error(secret.RedactError(err)))
				}
			}
		}
	}()

	return process(ctx, batch)
}

func (c *Consumer) quarantine(ctx context.Context, msg jetstream.Msg, sequence uint64, reason string) error {
	sequenceID := strconv.FormatUint(sequence, 10)
	rejected := natsgo.NewMsg(c.resources.quarantineSubject + "." + sequenceID)
	rejected.Data = msg.Data()
	rejected.Header.Set("CargoWatch-Rejection", reason)
	rejected.Header.Set("CargoWatch-Original-Subject", msg.Subject())
	id := c.resources.stream + "." + sequenceID
	_, err := c.client.PublishMsg(ctx, rejected, jetstream.WithMsgID(id), jetstream.WithExpectStream(c.resources.quarantineStream))
	return err
}

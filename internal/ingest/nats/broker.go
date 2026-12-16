package nats

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"slices"
	"time"

	natsgo "github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"
	"go.uber.org/zap"
	"google.golang.org/protobuf/proto"

	"cargowatch/internal/ingest/service"
	"cargowatch/internal/ingest/wire"
	"cargowatch/internal/secret"
)

const (
	streamName             = "CARGOWATCH_INGEST_V1"
	subjectPrefix          = "cargowatch.ingest.v1."
	defaultDuplicateWindow = 2 * time.Minute
	defaultConnectTimeout  = 5 * time.Second
	defaultRequestTimeout  = 5 * time.Second
	unlimitedReconnects    = -1
	defaultStreamMaxBytes  = 1_073_741_824
	minStreamMaxBytes      = 1_048_576
)

type Config struct {
	Observer        service.DeliveryObserver
	Namespace       string
	URL             secret.Secret
	CredentialsPath secret.Secret
	StreamMaxBytes  int64
	ConsumerAckWait time.Duration
	DuplicateWindow time.Duration
	ConnectTimeout  time.Duration
	RequestTimeout  time.Duration
	MaxReconnects   *int
	RetryDelay      time.Duration
}

type resources struct {
	stream            string
	subjectPrefix     string
	quarantineStream  string
	quarantineSubject string
}

type Broker struct {
	observer        service.DeliveryObserver
	resources       resources
	connection      *natsgo.Conn
	client          jetstream.JetStream
	consumerAckWait time.Duration
	requestTimeout  time.Duration
	retryDelay      time.Duration
}

func (config Config) Validate() error {
	if config.StreamMaxBytes != 0 && config.StreamMaxBytes < minStreamMaxBytes {
		return fmt.Errorf("broker stream limit must be at least %d bytes", minStreamMaxBytes)
	}
	if config.DuplicateWindow < 0 || config.ConnectTimeout < 0 || config.RequestTimeout < 0 ||
		config.ConsumerAckWait < 0 || config.RetryDelay < 0 {
		return errors.New("broker durations cannot be negative")
	}
	if config.MaxReconnects != nil && *config.MaxReconnects < unlimitedReconnects {
		return errors.New("broker reconnect limit must be -1 or nonnegative")
	}
	return nil
}

func Open(ctx context.Context, config Config, logger *zap.Logger) (*Broker, error) {
	if err := config.Validate(); err != nil {
		return nil, err
	}

	connectTimeout := cmp.Or(config.ConnectTimeout, defaultConnectTimeout)
	requestTimeout := cmp.Or(config.RequestTimeout, defaultRequestTimeout)
	retryDelay := cmp.Or(config.RetryDelay, defaultRetryDelay)
	options := []natsgo.Option{
		natsgo.Timeout(connectTimeout),
		natsgo.ErrorHandler(func(_ *natsgo.Conn, _ *natsgo.Subscription, err error) {
			logger.Warn("NATS asynchronous error", zap.Error(secret.RedactError(err)))
		}),
	}
	switch {
	case config.MaxReconnects == nil:
		options = append(options, natsgo.MaxReconnects(unlimitedReconnects))
	case *config.MaxReconnects == 0:
		options = append(options, natsgo.NoReconnect())
	default:
		options = append(options, natsgo.MaxReconnects(*config.MaxReconnects))
	}
	if !config.CredentialsPath.IsEmpty() {
		options = append(options, natsgo.UserCredentials(config.CredentialsPath.Reveal()))
	}
	conn, err := natsgo.Connect(config.URL.Reveal(), options...)
	if err != nil {
		return nil, fmt.Errorf("connect ingest to NATS: %w", secret.RedactError(err))
	}
	client, err := jetstream.New(conn, jetstream.WithDefaultTimeout(requestTimeout))
	if err != nil {
		conn.Close()
		return nil, err
	}
	names := resources{
		stream:            streamName,
		subjectPrefix:     subjectPrefix,
		quarantineStream:  quarantineStream,
		quarantineSubject: quarantineSubject,
	}
	if config.Namespace != "" {
		names.stream += "_" + config.Namespace
		names.subjectPrefix += config.Namespace + "."
		names.quarantineStream += "_" + config.Namespace
		names.quarantineSubject += "." + config.Namespace
	}
	setup, cancel := context.WithTimeout(ctx, requestTimeout)
	defer cancel()
	if err := prepareStream(setup, client, names, config.StreamMaxBytes, config.DuplicateWindow); err != nil {
		conn.Close()
		return nil, err
	}
	return &Broker{
		observer:        config.Observer,
		resources:       names,
		connection:      conn,
		client:          client,
		consumerAckWait: config.ConsumerAckWait,
		requestTimeout:  requestTimeout,
		retryDelay:      retryDelay,
	}, nil
}

func prepareStream(ctx context.Context, client jetstream.JetStream, names resources, maxBytes int64, duplicateWindow time.Duration) error {
	streamSubject := names.subjectPrefix + "*.*"
	stream, err := client.Stream(ctx, names.stream)
	if errors.Is(err, jetstream.ErrStreamNotFound) {
		stream, err = client.CreateStream(ctx, jetstream.StreamConfig{
			Name:       names.stream,
			Subjects:   []string{streamSubject},
			Retention:  jetstream.WorkQueuePolicy,
			Storage:    jetstream.FileStorage,
			Discard:    jetstream.DiscardNew,
			MaxBytes:   cmp.Or(maxBytes, defaultStreamMaxBytes),
			Duplicates: cmp.Or(duplicateWindow, defaultDuplicateWindow),
		})
		if errors.Is(err, jetstream.ErrStreamNameAlreadyInUse) {
			stream, err = client.Stream(ctx, names.stream)
		}
	}
	if err != nil {
		return fmt.Errorf("open JetStream stream %s: %w", names.stream, secret.RedactError(err))
	}
	info := stream.CachedInfo()
	config := info.Config
	switch {
	case config.NoAck:
		return fmt.Errorf("JetStream stream %s requires acknowledgments", names.stream)
	case config.Storage != jetstream.FileStorage:
		return fmt.Errorf("JetStream stream %s requires file storage", names.stream)
	case !slices.Equal(config.Subjects, []string{streamSubject}):
		return fmt.Errorf("JetStream stream %s requires subject %s", names.stream, streamSubject)
	case config.Duplicates <= 0 && duplicateWindow == 0:
		return fmt.Errorf("JetStream stream %s requires a positive duplicate window", names.stream)
	case config.Retention != jetstream.WorkQueuePolicy:
		return fmt.Errorf("JetStream stream %s requires WorkQueue retention", names.stream)
	}

	if maxBytes != 0 && config.MaxBytes != maxBytes {
		if uint64(maxBytes) < info.State.Bytes {
			return fmt.Errorf("JetStream stream %s already holds %d bytes, above the requested limit of %d bytes", names.stream, info.State.Bytes, maxBytes)
		}
		config.MaxBytes = maxBytes
	}
	if duplicateWindow != 0 {
		config.Duplicates = duplicateWindow
	}
	if config.MaxBytes != info.Config.MaxBytes || config.Duplicates != info.Config.Duplicates {
		if _, err := client.UpdateStream(ctx, config); err != nil {
			return fmt.Errorf("update JetStream stream: %w", secret.RedactError(err))
		}
	}

	return nil
}

func (p *Broker) Close() {
	p.connection.Close()
}

func (p *Broker) Publish(ctx context.Context, batch service.AcceptedBatch) (bool, error) {
	payload, err := proto.Marshal(wire.EncodeAcceptedBatch(batch))
	if err != nil {
		return false, fmt.Errorf("marshal accepted batch: %w", err)
	}

	clusterID := batch.ClusterID.String()
	id := clusterID + "." + batch.Batch.ID.String()
	ack, err := p.client.Publish(ctx, p.resources.subjectPrefix+string(batch.Batch.Source)+"."+clusterID, payload, jetstream.WithMsgID(id), jetstream.WithExpectStream(p.resources.stream))
	if err != nil {
		return false, err
	}
	return ack.Duplicate, nil
}

package nats

import (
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
	streamName      = "CARGOWATCH_INGEST_V1"
	subjectPrefix   = "cargowatch.ingest.v1."
	streamSubject   = subjectPrefix + "*.*"
	duplicateWindow = 2 * time.Minute
)

type Broker struct {
	connection *natsgo.Conn
	client     jetstream.JetStream
}

func Open(ctx context.Context, url, credentialsPath secret.Secret, logger *zap.Logger) (*Broker, error) {
	options := []natsgo.Option{
		natsgo.Timeout(5 * time.Second),
		natsgo.MaxReconnects(-1),
		natsgo.ErrorHandler(func(_ *natsgo.Conn, _ *natsgo.Subscription, err error) {
			logger.Warn("NATS asynchronous error", zap.Error(secret.RedactError(err)))
		}),
	}
	if !credentialsPath.IsEmpty() {
		options = append(options, natsgo.UserCredentials(credentialsPath.Reveal()))
	}
	conn, err := natsgo.Connect(url.Reveal(), options...)
	if err != nil {
		return nil, fmt.Errorf("connect ingest to NATS: %w", secret.RedactError(err))
	}
	client, err := jetstream.New(conn)
	if err != nil {
		conn.Close()
		return nil, err
	}
	if err := prepareStream(ctx, client); err != nil {
		conn.Close()
		return nil, err
	}
	return &Broker{connection: conn, client: client}, nil
}

func prepareStream(ctx context.Context, client jetstream.JetStream) error {
	check, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()

	stream, err := client.Stream(check, streamName)
	if errors.Is(err, jetstream.ErrStreamNotFound) {
		stream, err = client.CreateStream(check, jetstream.StreamConfig{
			Name:       streamName,
			Subjects:   []string{streamSubject},
			Retention:  jetstream.WorkQueuePolicy,
			Storage:    jetstream.FileStorage,
			Discard:    jetstream.DiscardNew,
			MaxBytes:   1_073_741_824, // bytes
			Duplicates: duplicateWindow,
		})
	}
	if err != nil {
		return fmt.Errorf("open JetStream stream %s: %w", streamName, secret.RedactError(err))
	}
	config := stream.CachedInfo().Config
	switch {
	case config.NoAck:
		return fmt.Errorf("JetStream stream %s requires acknowledgments", streamName)
	case config.Storage != jetstream.FileStorage:
		return fmt.Errorf("JetStream stream %s requires file storage", streamName)
	case !slices.Contains(config.Subjects, streamSubject):
		return fmt.Errorf("JetStream stream %s requires subject %s", streamName, streamSubject)
	case config.Duplicates < duplicateWindow:
		return fmt.Errorf("JetStream stream %s requires a duplicate window of at least %s", streamName, duplicateWindow)
	case config.Retention != jetstream.WorkQueuePolicy &&
		(config.Retention != jetstream.LimitsPolicy || config.DenyDelete):
		return fmt.Errorf("JetStream stream %s requires WorkQueue or Limits with message deletion", streamName)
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
	ack, err := p.client.Publish(ctx, subjectPrefix+string(batch.Batch.Source)+"."+clusterID, payload, jetstream.WithMsgID(id), jetstream.WithExpectStream(streamName))
	if err != nil {
		return false, err
	}
	return ack.Duplicate, nil
}

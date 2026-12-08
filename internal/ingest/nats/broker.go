package nats

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"time"

	natsgo "github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"
	"google.golang.org/protobuf/proto"

	"cargowatch/internal/ingest/service"
	"cargowatch/internal/ingest/wire"
)

const (
	streamName    = "CARGOWATCH_INGEST_V1"
	subjectPrefix = "cargowatch.ingest.v1."
)

type Broker struct {
	connection *natsgo.Conn
	client     jetstream.JetStream
}

func Open(ctx context.Context, url, credentialsPath string) (*Broker, error) {
	options := []natsgo.Option{natsgo.Timeout(5 * time.Second), natsgo.MaxReconnects(-1)}
	if credentialsPath != "" {
		options = append(options, natsgo.UserCredentials(credentialsPath))
	}
	conn, err := natsgo.Connect(url, options...)
	if err != nil {
		return nil, fmt.Errorf("connect ingest to NATS: %w", err)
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
			Subjects:   []string{subjectPrefix + "*.*"},
			Retention:  jetstream.WorkQueuePolicy,
			Storage:    jetstream.FileStorage,
			Discard:    jetstream.DiscardNew,
			MaxBytes:   1_073_741_824, // bytes
			Duplicates: 2 * time.Minute,
		})
	}
	if err != nil {
		return fmt.Errorf("open JetStream stream %s: %w", streamName, err)
	}
	config := stream.CachedInfo().Config
	if config.NoAck || config.Storage != jetstream.FileStorage || config.Duplicates < 2*time.Minute ||
		!slices.Contains(config.Subjects, subjectPrefix+"*.*") {
		return fmt.Errorf("JetStream stream %s requires file storage, acknowledgments, subject %s*.* and a duplicate window of at least two minutes", streamName, subjectPrefix)
	}
	if config.Retention != jetstream.WorkQueuePolicy &&
		(config.Retention != jetstream.LimitsPolicy || config.DenyDelete) {
		return fmt.Errorf("JetStream stream %s requires work queue retention or limits retention with message deletion",
			streamName)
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

	scope := batch.OrganizationID.String() + "." + batch.ClusterID.String()
	id := scope + "." + batch.Batch.ID.String()
	ack, err := p.client.Publish(ctx, subjectPrefix+scope, payload, jetstream.WithMsgID(id), jetstream.WithExpectStream(streamName))
	if err != nil {
		return false, err
	}
	return ack.Duplicate, nil
}

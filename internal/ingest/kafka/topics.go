package kafka

import (
	"context"
	"errors"
	"fmt"

	"github.com/twmb/franz-go/pkg/kerr"
	"github.com/twmb/franz-go/pkg/kgo"
	"github.com/twmb/franz-go/pkg/kmsg"
)

const (
	ingestTopic        = "cargowatch.ingest.v1"
	quarantineTopic    = "cargowatch.ingest.quarantine.v1"
	brokerTopicDefault = -1
)

func describeTopics(ctx context.Context, conn *kgo.Client) ([]kmsg.MetadataResponseTopic, error) {
	request := kmsg.NewPtrMetadataRequest()
	// The adapter creates topics explicitly so a metadata check never changes broker state.
	for _, name := range []string{ingestTopic, quarantineTopic} {
		request.Topics = append(request.Topics, kmsg.MetadataRequestTopic{Topic: new(name)})
	}
	response, err := request.RequestWith(ctx, conn)
	if err != nil {
		return nil, fmt.Errorf("describe Kafka topics: %w", safeKafkaError(err))
	}
	if len(response.Topics) != len(request.Topics) {
		return nil, errors.New("incomplete Kafka topic metadata")
	}
	for _, topic := range response.Topics {
		if topic.Topic == nil || (*topic.Topic != ingestTopic && *topic.Topic != quarantineTopic) {
			return nil, errors.New("unexpected Kafka topic metadata")
		}
	}
	return response.Topics, nil
}

func prepareTopics(ctx context.Context, conn *kgo.Client) error {
	topics, err := describeTopics(ctx, conn)
	if err != nil {
		return err
	}

	request := kmsg.NewPtrCreateTopicsRequest()
	for _, topic := range topics {
		switch err := kerr.ErrorForCode(topic.ErrorCode); err {
		case nil, kerr.LeaderNotAvailable:
		case kerr.UnknownTopicOrPartition:
			request.Topics = append(request.Topics, kmsg.CreateTopicsRequestTopic{
				Topic:             *topic.Topic,
				NumPartitions:     brokerTopicDefault,
				ReplicationFactor: brokerTopicDefault,
			})
		default:
			return fmt.Errorf("describe Kafka topic %q: %w", *topic.Topic, err)
		}
	}
	if len(request.Topics) == 0 {
		return nil
	}

	response, err := request.RequestWith(ctx, conn)
	if err != nil {
		return fmt.Errorf("create Kafka topics: %w", safeKafkaError(err))
	}
	if len(response.Topics) != len(request.Topics) {
		return errors.New("incomplete Kafka topic creation response")
	}
	for _, topic := range response.Topics {
		// Another instance can create the topic between Metadata and CreateTopics.
		if err := kerr.ErrorForCode(topic.ErrorCode); err != nil && err != kerr.TopicAlreadyExists {
			return fmt.Errorf("create Kafka topic: %w", err)
		}
	}
	return nil
}

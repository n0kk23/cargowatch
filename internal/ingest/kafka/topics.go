package kafka

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"strconv"
	"time"

	"github.com/twmb/franz-go/pkg/kerr"
	"github.com/twmb/franz-go/pkg/kgo"
	"github.com/twmb/franz-go/pkg/kmsg"
)

const (
	ingestTopic        = "cargowatch.ingest.v1"
	quarantineTopic    = "cargowatch.ingest.quarantine.v1"
	brokerTopicDefault = -1
	retentionKey       = "retention.ms"
	defaultRetention   = 7 * 24 * time.Hour
)

type TopicsConfig struct {
	IngestRetention     time.Duration
	QuarantineRetention time.Duration
}

type topicNames struct {
	ingest     string
	quarantine string
	group      string
}

func (c TopicsConfig) Validate() error {
	for _, setting := range []struct {
		name  string
		value time.Duration
	}{
		{name: "CARGOWATCH_KAFKA_INGEST_RETENTION", value: c.IngestRetention},
		{name: "CARGOWATCH_KAFKA_QUARANTINE_RETENTION", value: c.QuarantineRetention},
	} {
		if setting.value < 0 || setting.value%time.Millisecond != 0 {
			return fmt.Errorf("%s must be a positive whole number of milliseconds", setting.name)
		}
	}
	return nil
}

func describeTopics(ctx context.Context, conn *kgo.Client, names topicNames) ([]kmsg.MetadataResponseTopic, error) {
	request := kmsg.NewPtrMetadataRequest()
	// The adapter creates topics explicitly so a metadata check never changes broker state.
	for _, name := range []string{names.ingest, names.quarantine} {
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
		if topic.Topic == nil || (*topic.Topic != names.ingest && *topic.Topic != names.quarantine) {
			return nil, errors.New("unexpected Kafka topic metadata")
		}
	}
	return response.Topics, nil
}

func prepareTopics(ctx context.Context, conn *kgo.Client, names topicNames, config TopicsConfig) error {
	topics, err := describeTopics(ctx, conn, names)
	if err != nil {
		return err
	}

	retention := map[string]time.Duration{
		names.ingest:     config.IngestRetention,
		names.quarantine: config.QuarantineRetention,
	}
	request := kmsg.NewPtrCreateTopicsRequest()
	alter := kmsg.NewPtrIncrementalAlterConfigsRequest()
	addOverride := func(topic string) {
		if duration := retention[topic]; duration > 0 {
			value := strconv.FormatInt(duration.Milliseconds(), 10)
			alter.Resources = append(alter.Resources, kmsg.IncrementalAlterConfigsRequestResource{
				ResourceType: kmsg.ConfigResourceTypeTopic,
				ResourceName: topic,
				Configs: []kmsg.IncrementalAlterConfigsRequestResourceConfig{
					{Name: retentionKey, Op: kmsg.IncrementalAlterConfigOpSet, Value: &value},
				},
			})
		}
	}
	for _, topic := range topics {
		name := *topic.Topic
		switch err := kerr.ErrorForCode(topic.ErrorCode); err {
		case nil, kerr.LeaderNotAvailable:
			addOverride(name)
		case kerr.UnknownTopicOrPartition:
			duration := cmp.Or(retention[name], defaultRetention)
			request.Topics = append(request.Topics, kmsg.CreateTopicsRequestTopic{
				Topic:             name,
				NumPartitions:     brokerTopicDefault,
				ReplicationFactor: brokerTopicDefault,
				Configs: []kmsg.CreateTopicsRequestTopicConfig{
					// Compaction by the cluster key would discard unrelated batches.
					{Name: "cleanup.policy", Value: new("delete")},
					{Name: retentionKey, Value: new(strconv.FormatInt(duration.Milliseconds(), 10))},
				},
			})
		default:
			return fmt.Errorf("describe Kafka topic %q: %w", name, err)
		}
	}
	if len(request.Topics) != 0 {
		response, err := request.RequestWith(ctx, conn)
		if err != nil {
			return fmt.Errorf("create Kafka topics: %w", safeKafkaError(err))
		}
		if len(response.Topics) != len(request.Topics) {
			return errors.New("incomplete Kafka topic creation response")
		}
		for _, topic := range response.Topics {
			switch err := kerr.ErrorForCode(topic.ErrorCode); err {
			case nil:
			case kerr.TopicAlreadyExists:
				// Another instance created the topic between Metadata and CreateTopics.
				addOverride(topic.Topic)
			default:
				return fmt.Errorf("create Kafka topic: %w", err)
			}
		}
	}

	// Omitted settings preserve the retention policy of operator-managed topics.
	if len(alter.Resources) == 0 {
		return nil
	}
	response, err := alter.RequestWith(ctx, conn)
	if err != nil {
		return fmt.Errorf("update Kafka topic retention: %w", safeKafkaError(err))
	}
	if len(response.Resources) != len(alter.Resources) {
		return errors.New("incomplete Kafka topic retention response")
	}
	for _, resource := range response.Resources {
		if err := kerr.ErrorForCode(resource.ErrorCode); err != nil {
			return fmt.Errorf("update Kafka topic %q retention: %w", resource.ResourceName, err)
		}
	}
	return nil
}

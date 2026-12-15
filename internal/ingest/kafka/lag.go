package kafka

import (
	"context"
	"errors"

	"github.com/twmb/franz-go/pkg/kadm"
)

func (c *Consumer) Lag(ctx context.Context) (float64, error) {
	groups, err := kadm.NewClient(c.conn).Lag(ctx, c.topics.group)
	if err != nil {
		return 0, err
	}
	if err := groups.Error(); err != nil {
		return 0, err
	}
	partitions := groups[c.topics.group].Lag[c.topics.ingest]
	if len(partitions) == 0 {
		return 0, errors.New("ingest consumer group lag unavailable")
	}

	var total int64
	for _, partition := range partitions {
		if partition.Err != nil {
			return 0, partition.Err
		}
		total += partition.Lag
	}
	return float64(total), nil
}

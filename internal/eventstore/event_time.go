package eventstore

import (
	"math"
	"time"
)

func eventTimeBounds(from, through *time.Time) (int64, int64) {
	lower, upper := int64(math.MinInt64), int64(math.MaxInt64)
	if from != nil {
		lower = from.UnixMicro()
	}
	if through != nil {
		upper = through.UnixMicro()
	}

	return lower, upper
}

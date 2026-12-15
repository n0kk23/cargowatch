package eventstore

import (
	"context"
	"errors"
	"math"
)

// reserveStateVersions assigns write order before rows reach ClickHouse. The
// database maximum seeds the single writer after a restart without using wall time.
func (db *ClickHouse) reserveStateVersions(ctx context.Context, count uint64) (uint64, error) {
	if err := db.stateVersions.Acquire(ctx, 1); err != nil {
		return 0, err
	}
	defer db.stateVersions.Release(1)

	if db.stateVersion == 0 {
		version, err := db.queries.LatestStateVersion(ctx)
		if err != nil {
			return 0, err
		}
		if version == nil {
			return 0, errors.New("ClickHouse state version is missing")
		}
		db.stateVersion = *version
	}
	if count > math.MaxUint64-db.stateVersion {
		return 0, errors.New("ClickHouse state version exhausted")
	}

	first := db.stateVersion + 1
	db.stateVersion += count
	return first, nil
}

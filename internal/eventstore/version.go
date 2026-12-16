package eventstore

import (
	"context"
	_ "embed"
	"errors"

	"github.com/ClickHouse/clickhouse-go/v2"
)

//go:embed sql/14_state/reserve.sql
var stateVersionsSQL string

// ReserveStateVersion orders writes across backends using the installation's
// Keeper counter. The counter and ClickHouse data must be restored together.
func (db *ClickHouse) ReserveStateVersion(ctx context.Context) (uint64, error) {
	var version uint64
	err := db.conn.QueryRowContext(ctx, stateVersionsSQL, clickhouse.Named("version_count", 1)).Scan(&version)
	if err == nil && version == 0 {
		return 0, errors.New("missing state version from ClickHouse")
	}
	return version, err
}

func (db *ClickHouse) reserveStateVersions(ctx context.Context, count uint64) ([]uint64, error) {
	rows, err := db.conn.QueryContext(ctx, stateVersionsSQL, clickhouse.Named("version_count", count))
	if err != nil {
		return nil, err
	}
	defer func() { _ = rows.Close() }()

	versions := make([]uint64, 0, count)
	for rows.Next() {
		var version uint64
		if err := rows.Scan(&version); err != nil {
			return nil, err
		}
		if version == 0 {
			return nil, errors.New("missing state version from ClickHouse")
		}
		versions = append(versions, version)
	}
	if err := rows.Err(); err != nil {
		return nil, err
	}
	if uint64(len(versions)) != count {
		return nil, errors.New("incomplete state versions from ClickHouse")
	}
	return versions, nil
}

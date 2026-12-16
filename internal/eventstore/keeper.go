package eventstore

import (
	"errors"
	"strings"

	"github.com/ClickHouse/clickhouse-go/v2"
)

const (
	clickHouseThrowIf   = 395 // FUNCTION_THROW_IF_VALUE_IS_NON_ZERO
	clickHouseKeeperErr = 999 // KEEPER_EXCEPTION
)

// Keeper also reports outages and session loss under KEEPER_EXCEPTION. Only
// transaction failures that prove a concurrent write should be retried as CAS.
func keeperConflict(err error) bool {
	exception, ok := errors.AsType[*clickhouse.Exception](err)
	return ok && (exception.Code == clickHouseThrowIf ||
		exception.Code == clickHouseKeeperErr &&
			(strings.HasPrefix(exception.Message, "Transaction failed (Bad version)") ||
				strings.HasPrefix(exception.Message, "Transaction failed (Node exists)")))
}

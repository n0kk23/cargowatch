package event

import "time"

const (
	DefaultReadTimeout        = 5 * time.Second
	DefaultWriteTimeout       = 10 * time.Second
	DefaultAlertStatusTimeout = 5 * time.Second
)

type StoreTimeouts struct {
	Read  time.Duration
	Write time.Duration
}

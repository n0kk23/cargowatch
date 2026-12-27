package alertmanager

import (
	"context"
	"fmt"
	"time"

	"go.uber.org/zap"

	"cargowatch/internal/event"
	"cargowatch/internal/event/alert"
	"cargowatch/internal/secret"
)

type Store interface {
	ListUndeliveredAlerts(context.Context, []string, uint64) ([]alert.Notification, error)
	ConfirmAlertDelivery(context.Context, []alert.Notification) error
}

type Delivery struct {
	Store     Store
	Enabled   func(context.Context) (bool, error)
	Client    *Client
	Logger    *zap.Logger
	Timeouts  event.StoreTimeouts
	Interval  time.Duration
	BatchSize uint64
	Channels  []string
}

func (d Delivery) Run(ctx context.Context) error {
	for ctx.Err() == nil {
		full, err := d.deliver(ctx)
		if ctx.Err() != nil {
			break
		}
		if err != nil {
			d.Logger.Warn("Alertmanager delivery failed, will retry", zap.Error(err))
		} else if full {
			continue
		}
		timer := time.NewTimer(d.Interval)
		select {
		case <-ctx.Done():
		case <-timer.C:
		}
		timer.Stop()
	}
	return nil
}

func (d Delivery) deliver(ctx context.Context) (bool, error) {
	if d.Enabled != nil {
		enabled, err := d.Enabled(ctx)
		if err != nil {
			return false, fmt.Errorf("read detection mode: %w", secret.RedactError(err))
		}
		if !enabled {
			return false, nil
		}
	}

	readCtx, cancelRead := context.WithTimeout(ctx, d.Timeouts.Read)
	alerts, err := d.Store.ListUndeliveredAlerts(readCtx, d.Channels, d.BatchSize)
	cancelRead()
	if err != nil {
		return false, fmt.Errorf("read pending alerts: %w", secret.RedactError(err))
	}
	if len(alerts) == 0 {
		return false, nil
	}
	if err := d.Client.Send(ctx, alerts); err != nil {
		return false, err
	}

	// Finish recording an accepted POST during graceful shutdown. A replica
	// racing here or crashing beforehand may POST the same label set again.
	writeCtx, cancelWrite := context.WithTimeout(context.WithoutCancel(ctx), d.Timeouts.Write)
	defer cancelWrite()
	if err := d.Store.ConfirmAlertDelivery(writeCtx, alerts); err != nil {
		return false, fmt.Errorf("confirm Alertmanager delivery: %w", secret.RedactError(err))
	}
	return uint64(len(alerts)) == d.BatchSize, nil
}

package service

import (
	"context"

	"cargowatch/internal/event"
)

type DetectionModeStore interface {
	DetectionEnabled(context.Context) (bool, error)
	SetDetectionMode(context.Context, bool) error
}

type DetectionMode struct {
	store    DetectionModeStore
	timeouts event.StoreTimeouts
}

func NewDetectionMode(store DetectionModeStore, timeouts event.StoreTimeouts) *DetectionMode {
	return &DetectionMode{store: store, timeouts: timeouts}
}

func (mode *DetectionMode) DetectionEnabled(ctx context.Context) (bool, error) {
	ctx, cancel := context.WithTimeout(ctx, mode.timeouts.Read)
	defer cancel()
	return mode.store.DetectionEnabled(ctx)
}

func (mode *DetectionMode) SetDetectionMode(ctx context.Context, enabled bool) error {
	ctx, cancel := context.WithTimeout(ctx, mode.timeouts.Write)
	defer cancel()
	return mode.store.SetDetectionMode(ctx, enabled)
}

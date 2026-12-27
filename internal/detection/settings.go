package detection

import (
	"context"
	"fmt"
	"slices"
	"uuid"

	"cargowatch/internal/secret"
)

type RuleInfo struct {
	ID           string
	Name         string
	Source       Source
	Configurable bool
	Disabled     bool
}

type RuleSettingsReader interface {
	ListDetectionSettings(context.Context, uuid.UUID) (map[string]bool, error)
}

func (e *Engine) Rules() []RuleInfo {
	return slices.Clone(e.catalog)
}

func (s *Service) ruleSettings(ctx context.Context, clusterID uuid.UUID) (map[string]bool, error) {
	if s.settings == nil {
		return nil, nil
	}

	ctx, cancel := context.WithTimeout(ctx, s.timeout)
	defer cancel()
	settings, err := s.settings.ListDetectionSettings(ctx, clusterID)
	if err != nil {
		return nil, fmt.Errorf("read detection settings: %w", secret.RedactError(err))
	}
	return settings, nil
}

func ruleEnabled(settings map[string]bool, ruleID string) bool {
	enabled, configured := settings[ruleID]
	return !configured || enabled
}

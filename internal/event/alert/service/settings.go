package service

import (
	"context"
	"slices"
	"uuid"

	"cargowatch/internal/account"
	"cargowatch/internal/detection"
	"cargowatch/internal/event"
	"cargowatch/internal/event/alert"
)

type SettingsStore interface {
	detection.RuleSettingsReader
	CheckClusterExists(context.Context, uuid.UUID) error
	WriteDetectionSetting(context.Context, uuid.UUID, string, bool) error
	ListAlertRoutes(context.Context, account.Scope) ([]alert.Route, error)
	CreateAlertRoute(context.Context, account.Scope, string, string) (alert.Route, error)
	DeleteAlertRoute(context.Context, account.Scope, uuid.UUID) error
}

type Settings struct {
	store    SettingsStore
	rules    *detection.ManagedRules
	channels []string
	timeouts event.StoreTimeouts
}

func NewSettings(store SettingsStore, rules *detection.ManagedRules, channels []string, timeouts event.StoreTimeouts) *Settings {
	return &Settings{store: store, rules: rules, channels: channels, timeouts: timeouts}
}

func (s *Settings) Channels() []string {
	return append([]string{}, s.channels...)
}

func (s *Settings) ListRules(ctx context.Context, clusterID uuid.UUID) ([]alert.RuleSetting, error) {
	ctx, cancel := context.WithTimeout(ctx, s.timeouts.Read)
	defer cancel()
	if err := s.store.CheckClusterExists(ctx, clusterID); err != nil {
		return nil, err
	}
	overrides, err := s.store.ListDetectionSettings(ctx, clusterID)
	if err != nil {
		return nil, err
	}

	catalog, err := s.catalog(ctx, clusterID)
	if err != nil {
		return nil, err
	}

	rules := make([]alert.RuleSetting, 0, len(catalog))
	for _, rule := range catalog {
		enabled, configured := overrides[rule.ID]
		rules = append(rules, alert.RuleSetting{
			ID:           rule.ID,
			Name:         rule.Name,
			Source:       rule.Source,
			Enabled:      !rule.Disabled && (!rule.Configurable || !configured || enabled),
			Configurable: rule.Configurable,
		})
	}
	return rules, nil
}

func (s *Settings) SetRule(ctx context.Context, clusterID uuid.UUID, ruleID string, enabled bool) error {
	ctx, cancel := context.WithTimeout(ctx, s.timeouts.Write)
	defer cancel()
	if err := s.store.CheckClusterExists(ctx, clusterID); err != nil {
		return err
	}

	catalog, err := s.catalog(ctx, clusterID)
	if err != nil {
		return err
	}
	i := slices.IndexFunc(catalog, func(rule detection.RuleInfo) bool { return rule.ID == ruleID })
	if i == -1 {
		return alert.ErrUnknownRule
	}
	if !catalog[i].Configurable {
		return alert.ErrFixedRule
	}
	return s.store.WriteDetectionSetting(ctx, clusterID, ruleID, enabled)
}

func (s *Settings) ListRoutes(ctx context.Context, scope account.Scope) ([]alert.Route, error) {
	ctx, cancel := context.WithTimeout(ctx, s.timeouts.Read)
	defer cancel()
	if err := s.store.CheckClusterExists(ctx, scope.ClusterID); err != nil {
		return nil, err
	}
	return s.store.ListAlertRoutes(ctx, scope)
}

func (s *Settings) CreateRoute(ctx context.Context, scope account.Scope, ruleID, channel string) (alert.Route, error) {
	if !slices.Contains(s.channels, channel) {
		return alert.Route{}, alert.ErrUnknownChannel
	}

	ctx, cancel := context.WithTimeout(ctx, s.timeouts.Write)
	defer cancel()
	if err := s.store.CheckClusterExists(ctx, scope.ClusterID); err != nil {
		return alert.Route{}, err
	}
	catalog, err := s.catalog(ctx, scope.ClusterID)
	if err != nil {
		return alert.Route{}, err
	}
	if !slices.ContainsFunc(catalog, func(rule detection.RuleInfo) bool { return rule.ID == ruleID }) {
		return alert.Route{}, alert.ErrUnknownRule
	}
	return s.store.CreateAlertRoute(ctx, scope, ruleID, channel)
}

func (s *Settings) catalog(ctx context.Context, clusterID uuid.UUID) ([]detection.RuleInfo, error) {
	if s.rules == nil {
		return nil, nil
	}
	return s.rules.Catalog(ctx, clusterID)
}

func (s *Settings) DeleteRoute(ctx context.Context, scope account.Scope, routeID uuid.UUID) error {
	ctx, cancel := context.WithTimeout(ctx, s.timeouts.Write)
	defer cancel()
	if err := s.store.CheckClusterExists(ctx, scope.ClusterID); err != nil {
		return err
	}
	return s.store.DeleteAlertRoute(ctx, scope, routeID)
}

package detection

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"strings"
	"sync"
	"uuid"

	"cargowatch/internal/event"
	"cargowatch/internal/secret"
)

var (
	ErrManagedRuleExists   = errors.New("detection rule ID already exists")
	ErrManagedRuleNotFound = errors.New("custom detection rule not found")
)

type InvalidManagedRule struct{ Reason string }

func (e *InvalidManagedRule) Error() string { return e.Reason }

type ManagedRuleDefinition struct {
	Name      string
	Source    Source
	Condition string
	Enabled   bool
}

type ManagedRule struct {
	ID uuid.UUID
	ManagedRuleDefinition
}

func (r ManagedRule) engineRule() Rule {
	return Rule{ID: r.ID.String(), Source: r.Source, Condition: r.Condition}
}

type ManagedRuleStore interface {
	CheckClusterExists(context.Context, uuid.UUID) error
	ListCustomDetectionRules(context.Context, uuid.UUID) ([]ManagedRule, error)
	WriteCustomDetectionRule(context.Context, uuid.UUID, ManagedRule, bool) error
}

type ManagedRules struct {
	base     *Engine
	store    ManagedRuleStore
	timeouts event.StoreTimeouts
	mu       sync.Mutex
	cache    map[uuid.UUID]ruleSnapshot
}

type ruleSnapshot struct {
	rules  []ManagedRule
	engine *Engine
}

func NewManagedRules(base *Engine, store ManagedRuleStore, timeouts event.StoreTimeouts) *ManagedRules {
	return &ManagedRules{base: base, store: store, timeouts: timeouts, cache: make(map[uuid.UUID]ruleSnapshot)}
}

func (m *ManagedRules) List(ctx context.Context, cluster uuid.UUID) ([]ManagedRule, error) {
	ctx, cancel := context.WithTimeout(ctx, m.timeouts.Read)
	defer cancel()
	if err := m.store.CheckClusterExists(ctx, cluster); err != nil {
		return nil, err
	}
	return m.store.ListCustomDetectionRules(ctx, cluster)
}

func (m *ManagedRules) Write(ctx context.Context, cluster uuid.UUID, rule ManagedRule) (ManagedRule, error) {
	rule.Name = strings.TrimSpace(rule.Name)
	if rule.Name == "" {
		return ManagedRule{}, &InvalidManagedRule{Reason: "rule name is required"}
	}

	create := rule.ID == uuid.Nil()
	if create {
		rule.ID = uuid.NewV4()
	}
	if m.hasBaseRule(rule.ID.String()) {
		return ManagedRule{}, ErrManagedRuleExists
	}
	if _, err := Compile([]Rule{rule.engineRule()}); err != nil {
		return ManagedRule{}, &InvalidManagedRule{Reason: err.Error()}
	}

	ctx, cancel := context.WithTimeout(ctx, m.timeouts.Write)
	defer cancel()
	if err := m.store.CheckClusterExists(ctx, cluster); err != nil {
		return ManagedRule{}, err
	}
	if err := m.store.WriteCustomDetectionRule(ctx, cluster, rule, create); err != nil {
		return ManagedRule{}, err
	}
	return rule, nil
}

func (m *ManagedRules) Catalog(ctx context.Context, cluster uuid.UUID) ([]RuleInfo, error) {
	custom, err := m.store.ListCustomDetectionRules(ctx, cluster)
	if err != nil {
		return nil, err
	}

	rules := m.base.Rules()
	for _, rule := range custom {
		if m.hasBaseRule(rule.ID.String()) {
			return nil, ErrManagedRuleExists
		}
		rules = append(rules, RuleInfo{
			ID:       rule.ID.String(),
			Name:     rule.Name,
			Source:   rule.Source,
			Disabled: !rule.Enabled,
		})
	}
	return rules, nil
}

func (m *ManagedRules) hasBaseRule(id string) bool {
	return slices.ContainsFunc(m.base.catalog, func(rule RuleInfo) bool { return rule.ID == id })
}

// EngineFor reads the shared definitions for each batch. The local cache only
// avoids recompilation, so it cannot hide a committed edit from a replica.
func (m *ManagedRules) EngineFor(ctx context.Context, cluster uuid.UUID) (*Engine, error) {
	rules, err := m.store.ListCustomDetectionRules(ctx, cluster)
	if err != nil {
		return nil, fmt.Errorf("read custom detection rules: %w", secret.RedactError(err))
	}
	if len(rules) == 0 {
		return m.base, nil
	}

	m.mu.Lock()
	cached := m.cache[cluster]
	m.mu.Unlock()
	if slices.Equal(cached.rules, rules) {
		return cached.engine, nil
	}

	var enabled []Rule
	for _, rule := range rules {
		if m.hasBaseRule(rule.ID.String()) {
			return nil, fmt.Errorf("custom detection rule %q conflicts with a deployment rule", rule.ID)
		}
		if rule.Enabled {
			enabled = append(enabled, rule.engineRule())
		}
	}
	custom, err := Compile(enabled)
	if err != nil {
		return nil, errors.New("compile stored custom detection rules")
	}

	engine := &Engine{
		auditRules:       slices.Concat(m.base.auditRules, custom.auditRules),
		processRules:     slices.Concat(m.base.processRules, custom.processRules),
		flowRules:        slices.Concat(m.base.flowRules, custom.flowRules),
		podSecurityRules: slices.Concat(m.base.podSecurityRules, custom.podSecurityRules),
	}
	m.mu.Lock()
	m.cache[cluster] = ruleSnapshot{rules, engine}
	m.mu.Unlock()
	return engine, nil
}

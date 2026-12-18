package detection

import (
	"errors"
	"fmt"
	"strings"

	"github.com/google/cel-go/cel"
	"github.com/google/cel-go/common/types"

	"cargowatch/internal/event/audit"
	"cargowatch/internal/event/flow"
	"cargowatch/internal/event/podsecurity"
	"cargowatch/internal/event/process"
)

// ruleCostLimit bounds a single evaluation in CEL runtime cost units.
const ruleCostLimit = 100_000

type compiledRule struct {
	id      string
	program cel.Program
}

// Engine holds rules compiled at load time, grouped by event source.
type Engine struct {
	catalog          []RuleInfo
	auditRules       []compiledRule
	processRules     []compiledRule
	flowRules        []compiledRule
	podSecurityRules []compiledRule
}

func Compile(rules []Rule) (*Engine, error) {
	auditEnv, err := cel.NewEnv(auditVariables()...)
	if err != nil {
		return nil, fmt.Errorf("create Kubernetes Audit CEL environment: %w", err)
	}
	processEnv, err := cel.NewEnv(processVariables()...)
	if err != nil {
		return nil, fmt.Errorf("create Tetragon CEL environment: %w", err)
	}
	flowEnv, err := cel.NewEnv(flowVariables()...)
	if err != nil {
		return nil, fmt.Errorf("create Hubble CEL environment: %w", err)
	}
	podSecurityEnv, err := cel.NewEnv(podSecurityVariables()...)
	if err != nil {
		return nil, fmt.Errorf("create Pod security CEL environment: %w", err)
	}

	engine := &Engine{catalog: []RuleInfo{{ID: PodExecProcessRule, Source: KubernetesAudit, Configurable: true}}}
	seen := make(map[string]struct{}, len(rules))
	for _, rule := range rules {
		if strings.TrimSpace(rule.ID) == "" {
			return nil, errors.New("detection rule ID is required")
		}
		if strings.TrimSpace(rule.ID) != rule.ID {
			return nil, fmt.Errorf("detection rule ID %q has surrounding whitespace", rule.ID)
		}
		if _, exists := seen[rule.ID]; exists {
			return nil, fmt.Errorf("duplicate detection rule ID %q", rule.ID)
		}
		seen[rule.ID] = struct{}{}

		var env *cel.Env
		var group *[]compiledRule
		switch rule.Source {
		case KubernetesAudit:
			env, group = auditEnv, &engine.auditRules
		case Tetragon:
			env, group = processEnv, &engine.processRules
		case Hubble:
			env, group = flowEnv, &engine.flowRules
		case PodSecurity:
			env, group = podSecurityEnv, &engine.podSecurityRules
		default:
			return nil, fmt.Errorf("detection rule %q has unknown source %q", rule.ID, rule.Source)
		}

		ast, issues := env.Compile(rule.Condition)
		if err := issues.Err(); err != nil {
			return nil, fmt.Errorf("compile detection rule %q: %w", rule.ID, err)
		}
		if !ast.OutputType().IsExactType(cel.BoolType) {
			return nil, fmt.Errorf("detection rule %q must return bool, got %s", rule.ID, ast.OutputType())
		}
		program, err := env.Program(ast, cel.CostLimit(ruleCostLimit))
		if err != nil {
			return nil, fmt.Errorf("prepare detection rule %q: %w", rule.ID, err)
		}

		*group = append(*group, compiledRule{id: rule.ID, program: program})
		info := RuleInfo{ID: rule.ID, Source: rule.Source}
		switch rule.ID {
		case AcceptedPodExecRule, DeniedAuthorizationRule, ClusterAdminBindingRule:
			info.Configurable = true
		}
		engine.catalog = append(engine.catalog, info)
	}

	return engine, nil
}

func evaluate[K audit.Key | process.Key | flow.Key | podsecurity.Key](rules []compiledRule, input cel.Activation, key K, settings map[string]bool) ([]Match[K], error) {
	var matches []Match[K]
	var failures []error
	for _, rule := range rules {
		if !ruleEnabled(settings, rule.id) {
			continue
		}
		result, _, err := rule.program.Eval(input)
		if err != nil {
			failures = append(failures, fmt.Errorf("evaluate detection rule %q: %w", rule.id, err))
			continue
		}
		if result == types.True {
			matches = append(matches, Match[K]{RuleID: rule.id, EventKey: key})
		}
	}
	return matches, errors.Join(failures...)
}

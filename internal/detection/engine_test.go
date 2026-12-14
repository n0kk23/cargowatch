package detection_test

import (
	"fmt"
	"net/http"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	auditv1 "k8s.io/apiserver/pkg/apis/audit/v1"

	"cargowatch/internal/detection"
	"cargowatch/internal/event/audit"
	"cargowatch/internal/event/podsecurity"
	"cargowatch/internal/event/process"
)

func TestPodSecurityRules(t *testing.T) {
	engine, err := detection.LoadRules(filepath.Join("..", "..", "deploy", "pod-security-rules.yaml"))
	if err != nil {
		t.Fatal(err)
	}

	record := podsecurity.Event{Observation: podsecurity.Observation{
		Initial: true,
		Added: []podsecurity.Finding{
			{Field: podsecurity.Privileged},
			{Field: podsecurity.HostPath},
		},
	}}
	want := []detection.Match[podsecurity.Key]{
		{RuleID: "pod-privileged-container-observed", EventKey: record.CursorKey()},
		{RuleID: "pod-host-path-observed", EventKey: record.CursorKey()},
	}
	matches, err := engine.MatchPodSecurity(record)
	if err != nil || !slices.Equal(matches, want) {
		t.Fatalf("MatchPodSecurity() = %v, %v, want %v", matches, err, want)
	}

	record.Initial = false
	record.Removed, record.Added = record.Added, nil
	matches, err = engine.MatchPodSecurity(record)
	if err != nil || len(matches) != 0 {
		t.Fatalf("MatchPodSecurity() for removals = %v, %v", matches, err)
	}
}

func TestCompileRejectsInvalidRules(t *testing.T) {
	const auditRuleID = "audit"
	for _, test := range []struct {
		name    string
		rules   []detection.Rule
		message string
	}{
		{
			name:    "empty ID",
			rules:   []detection.Rule{{Source: detection.KubernetesAudit, Condition: "true"}},
			message: "ID is required",
		},
		{
			name: "duplicate ID across sources",
			rules: []detection.Rule{
				{ID: auditRuleID, Source: detection.KubernetesAudit, Condition: "true"},
				{ID: auditRuleID, Source: detection.Tetragon, Condition: "true"},
			},
			message: "duplicate",
		},
		{
			name:    "unknown source",
			rules:   []detection.Rule{{ID: auditRuleID, Condition: "true"}},
			message: "unknown source",
		},
		{
			name:    "unknown field for source",
			rules:   []detection.Rule{{ID: auditRuleID, Source: detection.KubernetesAudit, Condition: `binary == "/bin/sh"`}},
			message: "binary",
		},
		{
			name:    "wrong field type",
			rules:   []detection.Rule{{ID: auditRuleID, Source: detection.KubernetesAudit, Condition: `statusCode.startsWith("2")`}},
			message: "startsWith",
		},
		{
			name:    "non-boolean result",
			rules:   []detection.Rule{{ID: auditRuleID, Source: detection.KubernetesAudit, Condition: "statusCode"}},
			message: "must return bool",
		},
		{
			name:    "dynamic result",
			rules:   []detection.Rule{{ID: auditRuleID, Source: detection.KubernetesAudit, Condition: "dyn(hasTarget)"}},
			message: "must return bool",
		},
	} {
		t.Run(test.name, func(t *testing.T) {
			engine, err := detection.Compile(test.rules)
			if engine != nil || err == nil || !strings.Contains(err.Error(), test.message) {
				t.Fatalf("Compile() returned engine=%t, error=%v, want an error containing %q", engine != nil, err, test.message)
			}
		})
	}
}

func TestMatchAudit(t *testing.T) {
	const ruleID = "accepted-exec"
	condition := fmt.Sprintf(
		`hasTarget && resource == "pods" && subresource == "exec" && resourceUid == "pod-uid" && kubernetesNamespace == "production" && outcome == %q && statusCode == %d`,
		audit.OutcomeAccepted,
		http.StatusOK,
	)
	engine, err := detection.Compile([]detection.Rule{
		{ID: ruleID, Source: detection.KubernetesAudit, Condition: condition},
		{ID: "target-absent", Source: detection.KubernetesAudit, Condition: `!hasTarget && resource == ""`},
		{ID: "process-only", Source: detection.Tetragon, Condition: "true"},
	})
	if err != nil {
		t.Fatal(err)
	}

	record := audit.Event{
		ClusterID:   "cluster-a",
		AuditID:     "audit-a",
		Stage:       auditv1.StageResponseComplete,
		RequestedAt: time.Date(2026, time.December, 12, 10, 0, 0, 0, time.UTC),
		Target: &audit.Resource{
			Resource:    "pods",
			Subresource: "exec",
			Namespace:   "production",
			UID:         "pod-uid",
		},
		StatusCode: http.StatusOK,
		Outcome:    audit.OutcomeAccepted,
	}
	got, err := engine.MatchAudit(record)
	want := []detection.Match[audit.Key]{{RuleID: ruleID, EventKey: record.CursorKey()}}
	if err != nil || !slices.Equal(got, want) {
		t.Fatalf("MatchAudit() = %v, %v, want %v", got, err, want)
	}

	record.Outcome = audit.OutcomeForbidden
	record.StatusCode = http.StatusForbidden
	got, err = engine.MatchAudit(record)
	if err != nil || len(got) != 0 {
		t.Fatalf("MatchAudit() for forbidden exec = %v, %v", got, err)
	}

	record.Target = nil
	got, err = engine.MatchAudit(record)
	want = []detection.Match[audit.Key]{{RuleID: "target-absent", EventKey: record.CursorKey()}}
	if err != nil || !slices.Equal(got, want) {
		t.Fatalf("MatchAudit() for missing target = %v, %v, want %v", got, err, want)
	}
}

func TestMatchProcess(t *testing.T) {
	const ruleID = "shell-started"
	condition := fmt.Sprintf(`eventType == %q && binary == "/bin/sh" && kubernetesNamespace == "production"`, process.Exec)
	engine, err := detection.Compile([]detection.Rule{
		{ID: ruleID, Source: detection.Tetragon, Condition: condition},
		{ID: "audit-only", Source: detection.KubernetesAudit, Condition: "true"},
	})
	if err != nil {
		t.Fatal(err)
	}

	record := process.Event{
		ClusterID:  "cluster-a",
		Node:       "node-a",
		OccurredAt: time.Date(2026, time.December, 12, 10, 0, 0, 0, time.UTC),
		Type:       process.Exec,
		Namespace:  "production",
		ExecID:     "exec-a",
		Binary:     "/bin/sh",
	}
	got, err := engine.MatchProcess(record)
	want := []detection.Match[process.Key]{{RuleID: ruleID, EventKey: record.CursorKey()}}
	if err != nil || !slices.Equal(got, want) {
		t.Fatalf("MatchProcess() = %v, %v, want %v", got, err, want)
	}

	record.Type = process.Exit
	got, err = engine.MatchProcess(record)
	if err != nil || len(got) != 0 {
		t.Fatalf("MatchProcess() for process exit = %v, %v", got, err)
	}
}

func TestMatchAuditReportsEvaluationError(t *testing.T) {
	const ruleID = "numeric-actor"
	engine, err := detection.Compile([]detection.Rule{
		{ID: "always-matches", Source: detection.KubernetesAudit, Condition: "true"},
		{ID: ruleID, Source: detection.KubernetesAudit, Condition: "int(actor) > 0"},
	})
	if err != nil {
		t.Fatal(err)
	}

	got, err := engine.MatchAudit(audit.Event{Actor: audit.Identity{Username: "alice"}})
	if len(got) != 0 || err == nil || !strings.Contains(err.Error(), ruleID) {
		t.Fatalf("MatchAudit() = %v, %v, want an error identifying rule %q", got, err, ruleID)
	}
}

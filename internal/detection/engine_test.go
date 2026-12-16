package detection_test

import (
	"encoding/json"
	"fmt"
	"net/http"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	rbacv1 "k8s.io/api/rbac/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	auditv1 "k8s.io/apiserver/pkg/apis/audit/v1"
	"sigs.k8s.io/randfill"

	"cargowatch/internal/detection"
	"cargowatch/internal/event/audit"
	"cargowatch/internal/event/audit/kubernetes"
	"cargowatch/internal/event/podsecurity"
	"cargowatch/internal/event/process"
	"cargowatch/internal/testpayload"
)

func TestAuditPrivilegeRules(t *testing.T) {
	engine, err := detection.LoadRules("")
	if err != nil {
		t.Fatal(err)
	}
	const (
		namespace  = "production"
		bindingURI = "/apis/rbac.authorization.k8s.io/v1/namespaces/production/rolebindings/demo"
	)
	at := time.Date(2026, time.December, 15, 10, 0, 0, 0, time.UTC)
	filler := randfill.NewWithSeed(1)
	event := testpayload.NewAuditEvent(filler, "binding", at, at)
	event.RequestURI = bindingURI
	event.Verb = "patch"
	event.ObjectRef = &auditv1.ObjectReference{
		APIGroup:  rbacv1.GroupName,
		Resource:  "rolebindings",
		Namespace: namespace,
		Name:      "demo",
	}
	binding := rbacv1.RoleBinding{
		TypeMeta: metav1.TypeMeta{APIVersion: rbacv1.SchemeGroupVersion.String(), Kind: "RoleBinding"},
		ObjectMeta: metav1.ObjectMeta{
			Name:        event.ObjectRef.Name,
			Namespace:   namespace,
			Annotations: map[string]string{"example.com/private": "discard-me"},
		},
		RoleRef:  rbacv1.RoleRef{APIGroup: rbacv1.GroupName, Kind: "ClusterRole", Name: "cluster-admin"},
		Subjects: []rbacv1.Subject{{APIGroup: rbacv1.GroupName, Kind: "User", Name: "alice"}},
	}
	ordinaryBinding := binding.DeepCopy()
	ordinaryBinding.RoleRef.Name = "view"
	clusterBinding := &rbacv1.ClusterRoleBinding{
		TypeMeta:   metav1.TypeMeta{APIVersion: rbacv1.SchemeGroupVersion.String(), Kind: "ClusterRoleBinding"},
		ObjectMeta: metav1.ObjectMeta{Name: event.ObjectRef.Name},
		RoleRef:    binding.RoleRef,
		Subjects:   binding.Subjects,
	}

	for _, test := range []struct {
		name     string
		status   int
		decision audit.AuthorizationDecision
		response runtime.Object
		dryRun   bool
		wantRule string
	}{
		{name: "authorization denied",
			status:   http.StatusForbidden,
			decision: audit.AuthorizationForbid,
			wantRule: detection.DeniedAuthorizationRule,
		},
		{name: "forbidden after authorization", status: http.StatusForbidden, decision: audit.AuthorizationAllow},
		{name: "namespaced admin binding",
			status:   http.StatusOK,
			response: &binding,
			wantRule: detection.ClusterAdminBindingRule,
		},
		{name: "cluster admin binding",
			status:   http.StatusCreated,
			response: clusterBinding,
			wantRule: detection.ClusterAdminBindingRule,
		},
		{name: "ordinary binding", status: http.StatusOK, response: ordinaryBinding},
		{name: "dry run",
			status:   http.StatusOK,
			response: &binding,
			dryRun:   true,
		},
		{name: "response missing", status: http.StatusOK},
	} {
		t.Run(test.name, func(t *testing.T) {
			source := event.DeepCopy()
			source.ResponseStatus = &metav1.Status{Code: int32(test.status)}
			source.Annotations = map[string]string{"authorization.k8s.io/decision": string(test.decision)}
			if test.response != nil {
				source.Level = auditv1.LevelRequestResponse
				raw, err := json.Marshal(test.response)
				if err != nil {
					t.Fatal(err)
				}
				source.ResponseObject = &runtime.Unknown{Raw: raw}
			}
			if test.response == clusterBinding {
				source.Verb = "create"
				source.ObjectRef.Resource = "clusterrolebindings"
				source.ObjectRef.Namespace = ""
				source.RequestURI = "/apis/rbac.authorization.k8s.io/v1/clusterrolebindings"
			}
			if test.dryRun {
				source.RequestURI += "?dryRun=" + metav1.DryRunAll
			}
			records, err := (kubernetes.Reader{}).Read(strings.NewReader(testpayload.Audit(t, *source)))
			if err != nil || len(records) != 1 {
				t.Fatalf("Read() = %v, %v, want one event", records, err)
			}

			record := records[0]
			var want []detection.Match[audit.Key]
			if test.wantRule != "" {
				want = []detection.Match[audit.Key]{{RuleID: test.wantRule, EventKey: record.CursorKey()}}
			}
			matches, err := engine.MatchAudit(record)
			if err != nil || !slices.Equal(matches, want) {
				t.Fatalf("MatchAudit() = %v, %v, want %v", matches, err, want)
			}
			if test.dryRun && record.RBACBinding != nil {
				t.Fatal("dry run retained binding")
			}
			if test.wantRule == detection.ClusterAdminBindingRule {
				details := record.RBACBinding
				if details == nil || details.RoleRef != binding.RoleRef || !slices.Equal(details.Subjects, binding.Subjects) {
					t.Fatalf("unexpected RBAC binding: %+v", details)
				}
				raw, err := json.Marshal(record)
				if err != nil || strings.Contains(string(raw), "discard-me") {
					t.Fatalf("event serialization retained response metadata or failed: %v", err)
				}
			}
		})
	}
}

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
	const brokenRule = "numeric-actor"
	const matchingRule = "always-matches"
	engine, err := detection.Compile([]detection.Rule{
		{ID: brokenRule, Source: detection.KubernetesAudit, Condition: "int(actor) > 0"},
		{ID: matchingRule, Source: detection.KubernetesAudit, Condition: "true"},
	})
	if err != nil {
		t.Fatal(err)
	}

	record := audit.Event{Actor: audit.Identity{Username: "alice"}}
	got, err := engine.MatchAudit(record)
	want := []detection.Match[audit.Key]{{RuleID: matchingRule, EventKey: record.CursorKey()}}
	if !slices.Equal(got, want) || err == nil || !strings.Contains(err.Error(), brokenRule) {
		t.Fatalf("MatchAudit() = %v, %v, want %v and an error identifying rule %q", got, err, want, brokenRule)
	}
}

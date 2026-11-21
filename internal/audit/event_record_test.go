package audit

import (
	"testing"

	auditv1 "k8s.io/apiserver/pkg/apis/audit/v1"
)

func TestOutcome(t *testing.T) {
	tests := []struct {
		name  string
		stage auditv1.Stage
		code  int
		want  string
	}{
		{"stream upgrade", auditv1.StageResponseStarted, 101, "accepted"},
		{"created", auditv1.StageResponseComplete, 201, "accepted"},
		{"redirect", auditv1.StageResponseComplete, 307, "redirected"},
		{"authentication failed", auditv1.StageResponseComplete, 401, "unauthenticated"},
		{"forbidden", auditv1.StageResponseComplete, 403, "forbidden"},
		{"resource missing", auditv1.StageResponseComplete, 404, "request_error"},
		{"server unavailable", auditv1.StageResponseComplete, 503, "server_error"},
		{"panic without status", auditv1.StagePanic, 0, "server_error"},
		{"unknown status", auditv1.StageResponseComplete, 0, "unknown"},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if got := outcome(tt.stage, tt.code); got != tt.want {
				t.Errorf("outcome = %q, want %q", got, tt.want)
			}
		})
	}
}

func TestClientHint(t *testing.T) {
	for agent, want := range map[string]string{
		"kubectl/v1.35":           "kubectl",
		"Kubernetes-Dashboard/v1": "dashboard",
		"custom kubectl/v1.35":    "unknown",
		"":                        "unknown",
	} {
		if got := clientHint(agent); got != want {
			t.Errorf("clientHint(%q) = %q, want %q", agent, got, want)
		}
	}
}

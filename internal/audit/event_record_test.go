package audit

import (
	"encoding/json"
	"testing"

	auditv1 "k8s.io/apiserver/pkg/apis/audit/v1"
)

func TestOutcome(t *testing.T) {
	tests := []struct {
		name  string
		stage auditv1.Stage
		code  int
		want  Outcome
	}{
		{"stream upgrade", auditv1.StageResponseStarted, 101, OutcomeAccepted},
		{"created", auditv1.StageResponseComplete, 201, OutcomeAccepted},
		{"redirect", auditv1.StageResponseComplete, 307, OutcomeRedirected},
		{"authentication failed", auditv1.StageResponseComplete, 401, OutcomeUnauthenticated},
		{"forbidden", auditv1.StageResponseComplete, 403, OutcomeForbidden},
		{"resource missing", auditv1.StageResponseComplete, 404, OutcomeRequestError},
		{"server unavailable", auditv1.StageResponseComplete, 503, OutcomeServerError},
		{"panic without status", auditv1.StagePanic, 0, OutcomeServerError},
		{"unknown status", auditv1.StageResponseComplete, 0, OutcomeUnknown},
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
	for agent, want := range map[string]ClientHint{
		"kubectl/v1.35":           ClientHintKubectl,
		"Kubernetes-Dashboard/v1": ClientHintDashboard,
		"custom kubectl/v1.35":    ClientHintUnknown,
		"":                        ClientHintUnknown,
	} {
		if got := clientHint(agent); got != want {
			t.Errorf("clientHint(%q) = %q, want %q", agent, got, want)
		}
	}
}

func TestOutcomeJSON(t *testing.T) {
	var decoded Outcome
	if err := json.Unmarshal([]byte(`"accepted"`), &decoded); err != nil || decoded != OutcomeAccepted {
		t.Fatalf("decoded outcome = %v, error = %v", decoded, err)
	}

	encoded, err := json.Marshal(decoded)
	if err != nil || string(encoded) != `"accepted"` {
		t.Fatalf("encoded outcome = %s, error = %v", encoded, err)
	}

	if err := json.Unmarshal([]byte(`1`), &decoded); err == nil {
		t.Error("decoded a number as an outcome")
	}
}

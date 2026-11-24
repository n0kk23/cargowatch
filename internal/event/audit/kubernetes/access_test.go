package kubernetes

import (
	"testing"

	auditv1 "k8s.io/apiserver/pkg/apis/audit/v1"

	"cargowatch/internal/event/audit"
)

func TestOutcome(t *testing.T) {
	tests := []struct {
		name  string
		stage auditv1.Stage
		code  int
		want  audit.Outcome
	}{
		{
			name:  "stream upgrade",
			stage: auditv1.StageResponseStarted,
			code:  101,
			want:  audit.OutcomeAccepted,
		},
		{
			name:  "created",
			stage: auditv1.StageResponseComplete,
			code:  201,
			want:  audit.OutcomeAccepted,
		},
		{
			name:  "redirect",
			stage: auditv1.StageResponseComplete,
			code:  307,
			want:  audit.OutcomeRedirected,
		},
		{
			name:  "authentication failed",
			stage: auditv1.StageResponseComplete,
			code:  401,
			want:  audit.OutcomeUnauthenticated,
		},
		{
			name:  "forbidden",
			stage: auditv1.StageResponseComplete,
			code:  403,
			want:  audit.OutcomeForbidden,
		},
		{
			name:  "resource missing",
			stage: auditv1.StageResponseComplete,
			code:  404,
			want:  audit.OutcomeRequestError,
		},
		{
			name:  "server unavailable",
			stage: auditv1.StageResponseComplete,
			code:  503,
			want:  audit.OutcomeServerError,
		},
		{
			name:  "panic without status",
			stage: auditv1.StagePanic,
			code:  0,
			want:  audit.OutcomeServerError,
		},
		{
			name:  "unknown status",
			stage: auditv1.StageResponseComplete,
			code:  0,
			want:  audit.OutcomeUnknown,
		},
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
	for agent, want := range map[string]audit.ClientHint{
		"kubectl/v1.35":           audit.ClientHintKubectl,
		"Kubernetes-Dashboard/v1": audit.ClientHintDashboard,
		"custom kubectl/v1.35":    audit.ClientHintUnknown,
		"":                        audit.ClientHintUnknown,
	} {
		if got := clientHint(agent); got != want {
			t.Errorf("clientHint(%q) = %q, want %q", agent, got, want)
		}
	}
}

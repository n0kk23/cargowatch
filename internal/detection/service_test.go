package detection

import (
	"context"
	"errors"
	"strings"
	"testing"
	"uuid"

	"go.uber.org/zap"
	auditv1 "k8s.io/apiserver/pkg/apis/audit/v1"

	"cargowatch/internal/event"
	"cargowatch/internal/event/audit"
	"cargowatch/internal/event/exec"
	"cargowatch/internal/event/process"
)

func TestProcessDetectionRetriesSequenceFailure(t *testing.T) {
	cluster := uuid.MustParse("00000000-0000-0000-0002-000000000001")
	sequence := exec.Sequence{AuditKey: audit.Key{ClusterID: cluster.String(), AuditID: "audit-a"}}
	const privateDetail = "storage connection details"
	var matchCalls, writeCalls int
	service := NewService(&Engine{}, testSequenceMatcher(func() ([]exec.Sequence, error) {
		matchCalls++
		if matchCalls == 1 {
			return nil, errors.New(privateDetail)
		}
		return []exec.Sequence{sequence}, nil
	}), testAlertStore(func(alerts []Alert) error {
		writeCalls++
		if len(alerts) != 1 || alerts[0].RuleID != PodExecProcessRule || alerts[0].Sequence == nil ||
			alerts[0].Sequence.AuditKey != sequence.AuditKey {
			t.Fatalf("unexpected sequence alerts: %+v", alerts)
		}
		if writeCalls == 1 {
			return errors.New(privateDetail)
		}
		return nil
	}), nil, 0, nil, zap.NewNop())

	records := []process.Event{{Type: process.Exec, Namespace: "default", Pod: "pod-a"}}
	for _, failure := range []string{"sequence lookup", "alert write"} {
		err := service.DetectProcess(t.Context(), cluster, records)
		if err == nil || strings.Contains(err.Error(), privateDetail) {
			t.Fatalf("%s failure was lost or leaked: %v", failure, err)
		}
	}
	if err := service.DetectProcess(t.Context(), cluster, records); err != nil {
		t.Fatal(err)
	}
}

func TestAuditDetectionPersistsMatchesBeforeQuarantine(t *testing.T) {
	const matchingRule = "always-matches"
	engine, err := Compile([]Rule{
		{ID: "numeric-actor", Source: KubernetesAudit, Condition: "int(actor) > 0"},
		{ID: matchingRule, Source: KubernetesAudit, Condition: "true"},
	})
	if err != nil {
		t.Fatal(err)
	}

	var writeFailed = true
	var sequenceChecked bool
	detector := NewService(engine, testSequenceMatcher(func() ([]exec.Sequence, error) {
		sequenceChecked = true
		return nil, nil
	}), testAlertStore(func(alerts []Alert) error {
		if len(alerts) != 1 || alerts[0].RuleID != matchingRule {
			t.Fatalf("unexpected alerts: %+v", alerts)
		}
		if writeFailed {
			return errors.New("storage unavailable")
		}
		return nil
	}), nil, 0, nil, zap.NewNop())

	cluster := uuid.MustParse("00000000-0000-0000-0002-000000000001")
	records := []audit.Event{{Actor: audit.Identity{Username: "alice"}}}
	if err := detector.DetectAudit(t.Context(), cluster, records); err == nil || errors.Is(err, event.ErrDetectionEvaluation) {
		t.Fatalf("DetectAudit() with unavailable storage = %v, want retryable error", err)
	}
	if sequenceChecked {
		t.Fatal("correlation ran before alerts were stored")
	}

	writeFailed = false
	if err := detector.DetectAudit(t.Context(), cluster, records); !errors.Is(err, event.ErrDetectionEvaluation) {
		t.Fatalf("DetectAudit() after storage recovery = %v, want quarantine error", err)
	}
	if !sequenceChecked {
		t.Fatal("correlation was skipped before quarantine")
	}
}

type testSequenceMatcher func() ([]exec.Sequence, error)

func (f testSequenceMatcher) MatchSequences(context.Context, string, []audit.Event, []process.Event) (exec.SequenceMatches, error) {
	matches, err := f()
	return exec.SequenceMatches{Sequences: matches, Version: 1}, err
}

type testAlertStore func([]Alert) error

func (f testAlertStore) InsertAlerts(_ context.Context, alerts []Alert) error {
	return f(alerts)
}

func TestClusterRuleSwitchSkipsExecDetectionFromBothSources(t *testing.T) {
	cluster := uuid.MustParse("00000000-0000-0000-0002-000000000001")
	other := uuid.MustParse("00000000-0000-0000-0002-000000000002")
	engine, err := Compile(BuiltinRules())
	if err != nil {
		t.Fatal(err)
	}

	var writes, lookups int
	service := NewService(engine, testSequenceMatcher(func() ([]exec.Sequence, error) {
		lookups++
		return nil, nil
	}), testAlertStore(func(alerts []Alert) error {
		if len(alerts) != 1 || alerts[0].RuleID != AcceptedPodExecRule || alerts[0].ClusterID != other.String() {
			t.Fatalf("unexpected alerts: %+v", alerts)
		}
		writes++
		return nil
	}), testRuleSettings(func(id uuid.UUID) map[string]bool {
		if id == cluster {
			return map[string]bool{AcceptedPodExecRule: false, PodExecProcessRule: false}
		}
		return nil
	}), 0, nil, zap.NewNop())

	record := audit.Event{
		Stage:   auditv1.StageResponseComplete,
		Target:  &audit.Resource{Resource: "pods", Subresource: "exec"},
		Outcome: audit.OutcomeAccepted,
	}
	if err := service.DetectAudit(t.Context(), cluster, []audit.Event{record}); err != nil {
		t.Fatal(err)
	}
	if err := service.DetectProcess(t.Context(), cluster, []process.Event{{Type: process.Exec}}); err != nil {
		t.Fatal(err)
	}
	if writes != 0 || lookups != 0 {
		t.Fatalf("disabled rules ran: writes=%d lookups=%d", writes, lookups)
	}

	if err := service.DetectAudit(t.Context(), other, []audit.Event{record}); err != nil {
		t.Fatal(err)
	}
	if writes != 1 || lookups != 1 {
		t.Fatalf("defaults in the other cluster: writes=%d lookups=%d", writes, lookups)
	}
}

type testRuleSettings func(uuid.UUID) map[string]bool

func (f testRuleSettings) ListDetectionSettings(_ context.Context, id uuid.UUID) (map[string]bool, error) {
	return f(id), nil
}

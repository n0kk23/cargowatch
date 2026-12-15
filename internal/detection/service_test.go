package detection

import (
	"context"
	"errors"
	"strings"
	"testing"
	"uuid"

	"go.uber.org/zap"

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
	}), 0, nil, zap.NewNop())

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

type testSequenceMatcher func() ([]exec.Sequence, error)

func (f testSequenceMatcher) MatchSequences(context.Context, string, []audit.Event, []process.Event) ([]exec.Sequence, error) {
	return f()
}

type testAlertStore func([]Alert) error

func (f testAlertStore) InsertAlerts(_ context.Context, alerts []Alert) error {
	return f(alerts)
}

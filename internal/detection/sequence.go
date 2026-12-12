package detection

import (
	"context"
	"encoding/json"

	"go.uber.org/zap"

	"cargowatch/internal/event/audit"
	"cargowatch/internal/event/exec"
	"cargowatch/internal/event/process"
	"cargowatch/internal/secret"
)

const podsExecSequenceRule = "pods-exec-process"

type SequenceMatcher interface {
	MatchSequences(context.Context, string, []audit.Event, []process.Event) ([]exec.Sequence, error)
}

func (s *Service) detectSequences(ctx context.Context, clusterID string, audits []audit.Event, processes []process.Event) {
	ctx, cancel := context.WithTimeout(ctx, batchTimeout)
	defer cancel()

	if err := s.storeSequences(ctx, clusterID, audits, processes); err != nil {
		s.logger.Warn(
			"Exec sequence alerts could not be updated",
			zap.String("clusterId", clusterID),
			zap.Error(secret.RedactError(err)),
		)
	}
}

func (s *Service) storeSequences(ctx context.Context, clusterID string, audits []audit.Event, processes []process.Event) error {
	matches, err := s.sequences.MatchSequences(ctx, clusterID, audits, processes)
	if err != nil || len(matches) == 0 {
		return err
	}

	alerts := make([]Alert, 0, len(matches))
	for _, match := range matches {
		key, err := json.Marshal(match.AuditKey)
		if err != nil {
			return err
		}
		alerts = append(alerts, Alert{
			RuleID:      podsExecSequenceRule,
			Source:      KubernetesAudit,
			ClusterID:   clusterID,
			EventTimeUS: match.AuditKey.RequestedUS,
			EventKey:    key,
			Sequence:    &match,
		})
	}
	return s.store.InsertAlerts(ctx, alerts)
}

package detection

import (
	"context"
	"encoding/json"
	"fmt"

	"go.uber.org/zap"

	"cargowatch/internal/event/audit"
	"cargowatch/internal/event/exec"
	"cargowatch/internal/event/process"
	"cargowatch/internal/secret"
)

type SequenceMatcher interface {
	MatchSequences(context.Context, string, []audit.Event, []process.Event) (exec.SequenceMatches, error)
}

func (s *Service) detectSequences(ctx context.Context, clusterID string, audits []audit.Event, processes []process.Event) error {
	ctx, cancel := context.WithTimeout(ctx, s.timeout)
	defer cancel()

	if err := s.storeSequences(ctx, clusterID, audits, processes); err != nil {
		err = secret.RedactError(err)
		s.logger.Warn(
			"Exec sequence alerts could not be updated",
			zap.String("clusterId", clusterID),
			zap.Error(err),
		)
		return fmt.Errorf("update exec sequence alerts: %w", err)
	}
	return nil
}

func (s *Service) storeSequences(ctx context.Context, clusterID string, audits []audit.Event, processes []process.Event) error {
	matches, err := s.sequences.MatchSequences(ctx, clusterID, audits, processes)
	if err != nil {
		s.recordFailure(KubernetesAudit, Correlation, 1)
		return err
	}
	if len(matches.Sequences) == 0 {
		return nil
	}

	alerts := make([]Alert, 0, len(matches.Sequences))
	for _, match := range matches.Sequences {
		key, err := json.Marshal(match.AuditKey)
		if err != nil {
			s.recordFailure(KubernetesAudit, Correlation, 1)
			return err
		}
		alerts = append(alerts, Alert{
			RuleID:      PodExecProcessRule,
			Source:      KubernetesAudit,
			ClusterID:   clusterID,
			Namespace:   match.Namespace,
			EventTimeUS: match.AuditKey.RequestedUS,
			EventKey:    key,
			Sequence:    &match,
			Version:     matches.Version,
		})
	}
	return s.insertAlerts(ctx, KubernetesAudit, alerts)
}

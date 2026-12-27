package detection

import (
	"cmp"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"time"
	"uuid"

	"go.uber.org/zap"

	"cargowatch/internal/event"
	"cargowatch/internal/event/audit"
	"cargowatch/internal/event/flow"
	"cargowatch/internal/event/podsecurity"
	"cargowatch/internal/event/process"
	"cargowatch/internal/secret"
)

// Each detection stage gets this default time budget per batch.
const defaultBatchTimeout = 3 * time.Second

type AlertStore interface {
	InsertAlerts(context.Context, []Alert) error
}

type FailureStage string

const (
	Evaluation  FailureStage = "evaluation"
	AlertWrite  FailureStage = "alert_write"
	Correlation FailureStage = "correlation"
)

type Observer interface {
	AlertsStored(context.Context, []Alert)
	DetectionFailed(Source, FailureStage, int)
}

type EngineSource interface {
	EngineFor(context.Context, uuid.UUID) (*Engine, error)
}

func (e *Engine) EngineFor(context.Context, uuid.UUID) (*Engine, error) {
	return e, nil
}

type Service struct {
	engines   EngineSource
	sequences SequenceMatcher
	store     AlertStore
	settings  RuleSettingsReader
	observer  Observer
	timeout   time.Duration
	logger    *zap.Logger
}

func NewService(engines EngineSource, sequences SequenceMatcher, store AlertStore, settings RuleSettingsReader, timeout time.Duration, observer Observer, logger *zap.Logger) *Service {
	return &Service{
		engines:   engines,
		sequences: sequences,
		store:     store,
		settings:  settings,
		observer:  observer,
		timeout:   cmp.Or(timeout, defaultBatchTimeout),
		logger:    logger,
	}
}

func (s *Service) DetectAudit(ctx context.Context, clusterID uuid.UUID, records []audit.Event) error {
	engine, err := s.engineFor(ctx, clusterID)
	if err != nil {
		return err
	}

	settings, err := s.ruleSettings(ctx, clusterID)
	if err != nil {
		return err
	}

	cluster := clusterID.String()
	err = collect(ctx, s, KubernetesAudit, cluster, records, func(cluster string, record audit.Event) (int64, string, []Match[audit.Key], error) {
		record.ClusterID = cluster
		var namespace string
		if record.Target != nil {
			namespace = record.Target.Namespace
		}
		matches, err := engine.matchAudit(record, settings)
		return record.CursorKey().RequestedUS, namespace, matches, err
	})
	if err != nil && !errors.Is(err, event.ErrDetectionEvaluation) {
		return err
	}
	if ruleEnabled(settings, PodExecProcessRule) {
		if sequenceErr := s.detectSequences(ctx, cluster, records, nil); sequenceErr != nil {
			return sequenceErr
		}
	}
	return err
}

func (s *Service) DetectProcess(ctx context.Context, clusterID uuid.UUID, records []process.Event) error {
	engine, err := s.engineFor(ctx, clusterID)
	if err != nil {
		return err
	}

	settings, err := s.ruleSettings(ctx, clusterID)
	if err != nil {
		return err
	}

	cluster := clusterID.String()
	err = collect(ctx, s, Tetragon, cluster, records, func(cluster string, record process.Event) (int64, string, []Match[process.Key], error) {
		record.ClusterID = cluster
		matches, err := engine.MatchProcess(record)
		return record.CursorKey().OccurredUS, record.Namespace, matches, err
	})
	if err != nil && !errors.Is(err, event.ErrDetectionEvaluation) {
		return err
	}
	if ruleEnabled(settings, PodExecProcessRule) {
		if sequenceErr := s.detectSequences(ctx, cluster, nil, records); sequenceErr != nil {
			return sequenceErr
		}
	}
	return err
}

func (s *Service) DetectFlow(ctx context.Context, clusterID uuid.UUID, records []flow.Observation) error {
	engine, err := s.engineFor(ctx, clusterID)
	if err != nil {
		return err
	}

	if len(engine.flowRules) == 0 {
		return nil
	}
	return collect(ctx, s, Hubble, clusterID.String(), records, func(cluster string, observation flow.Observation) (int64, string, []Match[flow.Key], error) {
		record := flow.Event{ClusterID: cluster, Observation: observation}
		var namespace string
		if record.Source.Namespace == record.Destination.Namespace {
			namespace = record.Source.Namespace
		}
		matches, err := engine.MatchFlow(record)
		return record.CursorKey().ObservedUS, namespace, matches, err
	})
}

func (s *Service) DetectPodSecurity(ctx context.Context, record podsecurity.Event) error {
	engine, err := s.engineFor(ctx, record.ClusterID)
	if err != nil {
		return err
	}

	if len(engine.podSecurityRules) == 0 {
		return nil
	}
	return collect(ctx, s, PodSecurity, record.ClusterID.String(), []podsecurity.Event{record}, func(_ string, record podsecurity.Event) (int64, string, []Match[podsecurity.Key], error) {
		matches, err := engine.MatchPodSecurity(record)
		return record.CursorKey().ObservedAtMicros, record.Namespace, matches, err
	})
}

func (s *Service) engineFor(ctx context.Context, clusterID uuid.UUID) (*Engine, error) {
	ctx, cancel := context.WithTimeout(ctx, s.timeout)
	defer cancel()
	return s.engines.EngineFor(ctx, clusterID)
}

func collect[E audit.Event | process.Event | flow.Observation | podsecurity.Event, K audit.Key | process.Key | flow.Key | podsecurity.Key](
	ctx context.Context,
	s *Service,
	source Source,
	clusterID string,
	records []E,
	match func(string, E) (int64, string, []Match[K], error),
) error {
	ctx, cancel := context.WithTimeout(ctx, s.timeout)
	defer cancel()

	var alerts []Alert
	failed := 0
	for _, record := range records {
		if ctx.Err() != nil {
			break
		}
		eventTimeUS, namespace, matches, err := match(clusterID, record)
		if err != nil {
			failed++
		}
		for _, result := range matches {
			key, err := json.Marshal(result.EventKey)
			if err != nil {
				failed++
				continue
			}
			alerts = append(alerts, Alert{
				RuleID:      result.RuleID,
				Source:      source,
				ClusterID:   clusterID,
				Namespace:   namespace,
				EventTimeUS: eventTimeUS,
				EventKey:    key,
			})
		}
	}
	if failed > 0 {
		s.recordFailure(source, Evaluation, failed)
		s.logger.Warn(
			"Detection could not evaluate all rules or encode all event keys",
			zap.String("source", string(source)),
			zap.String("clusterId", clusterID),
			zap.Int("failures", failed),
		)
	}
	if err := ctx.Err(); err != nil {
		s.recordFailure(source, Evaluation, 1)
		s.logger.Warn(
			"Detection interrupted",
			zap.String("source", string(source)),
			zap.String("clusterId", clusterID),
			zap.Error(err),
		)
		return fmt.Errorf("evaluate detection rules: %w", err)
	}

	if len(alerts) > 0 {
		if err := s.insertAlerts(ctx, source, alerts); err != nil {
			err = secret.RedactError(err)
			s.logger.Warn(
				"Detection alerts could not be stored",
				zap.String("source", string(source)),
				zap.String("clusterId", clusterID),
				zap.Int("alerts", len(alerts)),
				zap.Error(err),
			)
			return fmt.Errorf("persist detection alerts: %w", err)
		}
	}
	// The same batch and rules produce the same evaluation failure on retry.
	// Quarantine only after the successful matches have been stored.
	if failed > 0 {
		return event.ErrDetectionEvaluation
	}
	return nil
}

func (s *Service) insertAlerts(ctx context.Context, source Source, alerts []Alert) error {
	if err := s.store.InsertAlerts(ctx, alerts); err != nil {
		s.recordFailure(source, AlertWrite, 1)
		return err
	}
	if s.observer != nil {
		s.observer.AlertsStored(ctx, alerts)
	}
	return nil
}

func (s *Service) recordFailure(source Source, stage FailureStage, count int) {
	if s.observer != nil {
		s.observer.DetectionFailed(source, stage, count)
	}
}

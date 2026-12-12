package detection

import (
	"context"
	"encoding/json"
	"time"
	"uuid"

	"go.uber.org/zap"

	"cargowatch/internal/event/audit"
	"cargowatch/internal/event/process"
	"cargowatch/internal/secret"
)

// batchTimeout limits detection and alert persistence for one telemetry batch.
const batchTimeout = 3 * time.Second

type AlertStore interface {
	InsertAlerts(context.Context, []Alert) error
}

type Service struct {
	engine    *Engine
	sequences SequenceMatcher
	store     AlertStore
	logger    *zap.Logger
}

func NewService(engine *Engine, sequences SequenceMatcher, store AlertStore, logger *zap.Logger) *Service {
	return &Service{
		engine:    engine,
		sequences: sequences,
		store:     store,
		logger:    logger,
	}
}

func (s *Service) DetectAudit(ctx context.Context, clusterID uuid.UUID, records []audit.Event) {
	collect(ctx, s, KubernetesAudit, clusterID.String(), records, func(cluster string, record audit.Event) (int64, []Match[audit.Key], error) {
		record.ClusterID = cluster
		matches, err := s.engine.MatchAudit(record)
		return record.CursorKey().RequestedUS, matches, err
	})
	s.detectSequences(ctx, clusterID.String(), records, nil)
}

func (s *Service) DetectProcess(ctx context.Context, clusterID uuid.UUID, records []process.Event) {
	collect(ctx, s, Tetragon, clusterID.String(), records, func(cluster string, record process.Event) (int64, []Match[process.Key], error) {
		record.ClusterID = cluster
		matches, err := s.engine.MatchProcess(record)
		return record.CursorKey().OccurredUS, matches, err
	})
	s.detectSequences(ctx, clusterID.String(), nil, records)
}

func collect[E audit.Event | process.Event, K audit.Key | process.Key](
	ctx context.Context,
	s *Service,
	source Source,
	clusterID string,
	records []E,
	match func(string, E) (int64, []Match[K], error),
) {
	ctx, cancel := context.WithTimeout(ctx, batchTimeout)
	defer cancel()

	var alerts []Alert
	failed := 0
	for _, record := range records {
		if ctx.Err() != nil {
			break
		}
		eventTimeUS, matches, err := match(clusterID, record)
		if err != nil {
			failed++
			continue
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
				EventTimeUS: eventTimeUS,
				EventKey:    key,
			})
		}
	}
	if failed > 0 {
		s.logger.Warn(
			"Detection skipped records after rule or event key errors",
			zap.String("source", string(source)),
			zap.String("clusterId", clusterID),
			zap.Int("failures", failed),
		)
	}
	if ctx.Err() != nil {
		s.logger.Warn(
			"Detection interrupted",
			zap.String("source", string(source)),
			zap.String("clusterId", clusterID),
			zap.Error(ctx.Err()),
		)
		return
	}
	if len(alerts) == 0 {
		return
	}

	if err := s.store.InsertAlerts(ctx, alerts); err != nil {
		s.logger.Warn(
			"Detection alerts could not be stored",
			zap.String("source", string(source)),
			zap.String("clusterId", clusterID),
			zap.Int("alerts", len(alerts)),
			zap.Error(secret.RedactError(err)),
		)
	}
}

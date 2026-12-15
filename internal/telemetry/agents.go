package telemetry

import (
	"context"
	"time"

	"github.com/prometheus/client_golang/prometheus"

	"cargowatch/internal/cluster"
	"cargowatch/internal/ingest/service"
)

type agentHealth struct {
	read           func(context.Context) ([]cluster.Cluster, error)
	staleIntervals int32
	available      *prometheus.Desc
	reports        *prometheus.Desc
	readyAt        *prometheus.Desc
	processedAt    *prometheus.Desc
}

func (m *Metrics) RegisterAgentHealth(read func(context.Context) ([]cluster.Cluster, error), staleIntervals int32) {
	labels := []string{"cluster_id", "source"}
	m.registry.MustRegister(agentHealth{
		read:           read,
		staleIntervals: staleIntervals,
		available:      prometheus.NewDesc("cargowatch_agent_health_available", "Whether the registry snapshot was collected successfully.", nil, nil),
		reports:        prometheus.NewDesc("cargowatch_agent_source_reports", "Agent Ready records by freshness for enabled clusters and agents.", []string{"cluster_id", "source", "status"}, nil),
		readyAt:        prometheus.NewDesc("cargowatch_agent_source_last_ready_timestamp_seconds", "Unix time of the latest Ready report by cluster and source.", labels, nil),
		processedAt:    prometheus.NewDesc("cargowatch_agent_source_last_processed_timestamp_seconds", "Unix time of the last processed batch by cluster and source.", labels, nil),
	})
}

func (c agentHealth) Describe(descriptions chan<- *prometheus.Desc) {
	descriptions <- c.available
	descriptions <- c.reports
	descriptions <- c.readyAt
	descriptions <- c.processedAt
}

type readyReports struct {
	latest time.Time
	fresh  int
	stale  int
}

func (c agentHealth) Collect(metrics chan<- prometheus.Metric) {
	// The registry service bounds the snapshot read with its configured timeout.
	clusters, err := c.read(context.Background())
	if err != nil {
		metrics <- prometheus.MustNewConstMetric(c.available, prometheus.GaugeValue, 0)
		return
	}
	metrics <- prometheus.MustNewConstMetric(c.available, prometheus.GaugeValue, 1)

	now := time.Now()
	for _, registered := range clusters {
		if !registered.IsEnabled {
			continue
		}

		id := registered.ID.String()
		sources := make(map[service.Source]*readyReports)
		for _, report := range registered.AgentSources {
			source := sources[report.Source]
			if source == nil {
				source = &readyReports{}
				sources[report.Source] = source
			}

			if report.ReportStale(now, c.staleIntervals) {
				source.stale++
			} else {
				source.fresh++
			}
			if report.ReportedAt.After(source.latest) {
				source.latest = report.ReportedAt
			}
		}

		for source, reports := range sources {
			name := string(source)
			metrics <- prometheus.MustNewConstMetric(c.reports, prometheus.GaugeValue, float64(reports.fresh), id, name, "fresh")
			metrics <- prometheus.MustNewConstMetric(c.reports, prometheus.GaugeValue, float64(reports.stale), id, name, "stale")
			metrics <- prometheus.MustNewConstMetric(c.readyAt, prometheus.GaugeValue, float64(reports.latest.Unix()), id, name)
		}
		for _, progress := range registered.SourceProgress {
			metrics <- prometheus.MustNewConstMetric(c.processedAt, prometheus.GaugeValue, float64(progress.LastProcessedBatchAt.Unix()), id, string(progress.Source))
		}
	}
}

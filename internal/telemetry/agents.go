package telemetry

import (
	"context"
	"time"

	"github.com/prometheus/client_golang/prometheus"

	"cargowatch/internal/cluster"
	"cargowatch/internal/ingest/service"
)

type agentHealth struct {
	read             func(context.Context) ([]cluster.Cluster, error)
	staleIntervals   int32
	available        *prometheus.Desc
	reports          *prometheus.Desc
	readyAt          *prometheus.Desc
	processedAt      *prometheus.Desc
	collectorReadyAt *prometheus.Desc
	queueBytes       *prometheus.Desc
	queueBatches     *prometheus.Desc
	unacknowledged   *prometheus.Desc
	discarded        *prometheus.Desc
}

func (m *Metrics) RegisterAgentHealth(read func(context.Context) ([]cluster.Cluster, error), staleIntervals int32) {
	labels := []string{"cluster_id", "source"}
	collectorLabels := []string{"cluster_id", "source", "agent_id", "node_name"}
	m.registry.MustRegister(agentHealth{
		read:             read,
		staleIntervals:   staleIntervals,
		available:        prometheus.NewDesc("cargowatch_agent_health_available", "Whether the registry snapshot was collected successfully.", nil, nil),
		reports:          prometheus.NewDesc("cargowatch_agent_source_reports", "Agent Ready records by freshness for enabled clusters and agents.", []string{"cluster_id", "source", "status"}, nil),
		readyAt:          prometheus.NewDesc("cargowatch_agent_source_last_ready_timestamp_seconds", "Unix time of the latest Ready report by cluster and source.", labels, nil),
		processedAt:      prometheus.NewDesc("cargowatch_agent_source_last_processed_timestamp_seconds", "Unix time of the last processed batch by cluster and source.", labels, nil),
		collectorReadyAt: prometheus.NewDesc("cargowatch_agent_collector_last_ready_timestamp_seconds", "Unix time of the latest Ready report for a collector.", collectorLabels, nil),
		queueBytes:       prometheus.NewDesc("cargowatch_agent_collector_queue_bytes", "Disk queue bytes in the last fresh collector report.", collectorLabels, nil),
		queueBatches:     prometheus.NewDesc("cargowatch_agent_collector_queue_batches", "Pending batches in the last fresh collector report.", collectorLabels, nil),
		unacknowledged:   prometheus.NewDesc("cargowatch_agent_collector_unacknowledged_seconds", "Seconds spent with pending batches and no receipt, from the last fresh collector report.", collectorLabels, nil),
		discarded:        prometheus.NewDesc("cargowatch_agent_collector_discarded_records_total", "Export records discarded by the collector process, excluding expected filtering.", collectorLabels, nil),
	})
}

func (c agentHealth) Describe(descriptions chan<- *prometheus.Desc) {
	descriptions <- c.available
	descriptions <- c.reports
	descriptions <- c.readyAt
	descriptions <- c.processedAt
	descriptions <- c.collectorReadyAt
	descriptions <- c.queueBytes
	descriptions <- c.queueBatches
	descriptions <- c.unacknowledged
	descriptions <- c.discarded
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

			metrics <- prometheus.MustNewConstMetric(c.collectorReadyAt, prometheus.GaugeValue, float64(report.ReportedAt.Unix()), id, string(report.Source), report.AgentID.String(), report.NodeName)
			if report.ReportStale(now, c.staleIntervals) {
				source.stale++
			} else {
				source.fresh++
				c.collectDiagnostics(metrics, id, report)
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

func (c agentHealth) collectDiagnostics(metrics chan<- prometheus.Metric, clusterID string, report cluster.AgentSource) {
	snapshot := report.Diagnostics
	if snapshot == nil {
		return
	}

	labels := []string{clusterID, string(report.Source), report.AgentID.String(), report.NodeName}
	metrics <- prometheus.MustNewConstMetric(c.queueBytes, prometheus.GaugeValue, float64(snapshot.QueueBytes), labels...)
	metrics <- prometheus.MustNewConstMetric(c.queueBatches, prometheus.GaugeValue, float64(snapshot.QueueBatches), labels...)
	if age := snapshot.UnacknowledgedSeconds; age != nil {
		metrics <- prometheus.MustNewConstMetric(c.unacknowledged, prometheus.GaugeValue, float64(*age), labels...)
	}
	if discarded := snapshot.DiscardedRecords; discarded != nil {
		metrics <- prometheus.MustNewConstMetric(c.discarded, prometheus.CounterValue, float64(*discarded), labels...)
	}
}

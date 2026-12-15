package telemetry

import (
	"context"
	"net/http"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/collectors"
	"github.com/prometheus/client_golang/prometheus/promauto"
	"github.com/prometheus/client_golang/prometheus/promhttp"

	"cargowatch/internal/detection"
	"cargowatch/internal/ingest"
	"cargowatch/internal/ingest/service"
)

type Metrics struct {
	broker     string
	registry   *prometheus.Registry
	intake     *prometheus.CounterVec
	processed  *prometheus.CounterVec
	retries    prometheus.Counter
	quarantine prometheus.Counter
	latency    *prometheus.HistogramVec
	alerts     *prometheus.CounterVec
	failures   *prometheus.CounterVec
	requests   *prometheus.CounterVec
	response   *prometheus.HistogramVec
	inFlight   prometheus.Gauge
}

func New(broker string) *Metrics {
	registry := prometheus.NewRegistry()
	registry.MustRegister(collectors.NewGoCollector(), collectors.NewProcessCollector(collectors.ProcessCollectorOpts{}))
	factory := promauto.With(registry)
	brokerLabel := prometheus.Labels{"broker": broker}

	return &Metrics{
		broker:   broker,
		registry: registry,
		intake: factory.NewCounterVec(prometheus.CounterOpts{
			Name: "cargowatch_ingest_received_batches_total",
			Help: "Validated gRPC envelopes sent to the intake service, by outcome.",
		}, []string{"source", "outcome"}),
		processed: factory.NewCounterVec(prometheus.CounterOpts{
			Name: "cargowatch_ingest_processed_batches_total",
			Help: "Batches that completed event persistence and detection, before broker acknowledgment.",
		}, []string{"source"}),
		retries: factory.NewCounter(prometheus.CounterOpts{
			Name:        "cargowatch_broker_retries_total",
			Help:        "Retries scheduled by the broker consumer.",
			ConstLabels: brokerLabel,
		}),
		quarantine: factory.NewCounter(prometheus.CounterOpts{
			Name:        "cargowatch_broker_quarantine_publications_total",
			Help:        "Successful publications to broker quarantine.",
			ConstLabels: brokerLabel,
		}),
		latency: factory.NewHistogramVec(prometheus.HistogramOpts{
			Name:    "cargowatch_ingest_persistence_seconds",
			Help:    "Time from broker publication to successful event persistence or an alert write.",
			Buckets: []float64{0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1, 2.5, 5, 10, 30, 60, 300, 900, 3600, 86400},
		}, []string{"source", "stage"}),
		alerts: factory.NewCounterVec(prometheus.CounterOpts{
			Name: "cargowatch_detection_alert_writes_total",
			Help: "Alert rows in successful writes, including updates and replays.",
		}, []string{"source", "rule"}),
		failures: factory.NewCounterVec(prometheus.CounterOpts{
			Name: "cargowatch_detection_failures_total",
			Help: "Detection failures by stage. Evaluation counts failed records and interrupted batches.",
		}, []string{"source", "stage"}),
		requests: factory.NewCounterVec(prometheus.CounterOpts{
			Name: "cargowatch_http_requests_total",
			Help: "Completed HTTP requests by route, method and response status class.",
		}, []string{"route", "method", "status_class"}),
		response: factory.NewHistogramVec(prometheus.HistogramOpts{
			Name:    "cargowatch_http_request_duration_seconds",
			Help:    "HTTP request handling time from entry to handler completion.",
			Buckets: prometheus.DefBuckets,
		}, []string{"route", "method"}),
		inFlight: factory.NewGauge(prometheus.GaugeOpts{
			Name: "cargowatch_http_requests_in_flight",
			Help: "HTTP requests currently being handled, excluding scrapes and health probes.",
		}),
	}
}

func (m *Metrics) Handler(lag func(context.Context) (float64, error), timeout time.Duration) http.Handler {
	m.registry.MustRegister(newBrokerLag(m.broker, lag, timeout))
	return promhttp.HandlerFor(m.registry, promhttp.HandlerOpts{})
}

type measuredAcceptor struct {
	next   ingest.BatchAcceptor
	intake *prometheus.CounterVec
}

func (m *Metrics) MeasureAcceptance(next ingest.BatchAcceptor) ingest.BatchAcceptor {
	return measuredAcceptor{next: next, intake: m.intake}
}

func (m measuredAcceptor) Accept(ctx context.Context, agent service.AgentID, batch service.Batch) (bool, error) {
	duplicate, err := m.next.Accept(ctx, agent, batch)
	outcome := "accepted"
	switch {
	case err != nil:
		outcome = "failed"
	case duplicate:
		outcome = "duplicate"
	}
	m.intake.WithLabelValues(string(batch.Source), outcome).Inc()
	return duplicate, err
}

type publicationKey struct{}

type publication struct {
	source service.Source
	at     time.Time
}

func (m *Metrics) MeasureProcessing(next func(context.Context, service.AcceptedBatch) error) func(context.Context, service.AcceptedBatch) error {
	return func(ctx context.Context, batch service.AcceptedBatch) error {
		ctx = context.WithValue(ctx, publicationKey{}, publication{source: batch.Batch.Source, at: batch.PublishedAt})
		if err := next(ctx, batch); err != nil {
			return err
		}
		m.processed.WithLabelValues(string(batch.Batch.Source)).Inc()
		return nil
	}
}

func (m *Metrics) Retry()       { m.retries.Inc() }
func (m *Metrics) Quarantined() { m.quarantine.Inc() }

func (m *Metrics) EventsStored(batch service.AcceptedBatch) {
	m.observeLatency(batch.Batch.Source, "events", batch.PublishedAt)
}

func (m *Metrics) AlertsStored(ctx context.Context, alerts []detection.Alert) {
	for _, alert := range alerts {
		m.alerts.WithLabelValues(string(alert.Source), alert.RuleID).Inc()
	}
	if batch, ok := ctx.Value(publicationKey{}).(publication); ok {
		m.observeLatency(batch.source, "alerts", batch.at)
	}
}

func (m *Metrics) DetectionFailed(source detection.Source, stage detection.FailureStage, count int) {
	m.failures.WithLabelValues(string(source), string(stage)).Add(float64(count))
}

func (m *Metrics) observeLatency(source service.Source, stage string, publishedAt time.Time) {
	// Clock skew between the broker and backend can produce a negative duration.
	if elapsed := time.Since(publishedAt); !publishedAt.IsZero() && elapsed >= 0 {
		m.latency.WithLabelValues(string(source), stage).Observe(elapsed.Seconds())
	}
}

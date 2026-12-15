package telemetry

import (
	"context"
	"time"

	"github.com/prometheus/client_golang/prometheus"
)

type brokerLag struct {
	read      func(context.Context) (float64, error)
	timeout   time.Duration
	backlog   *prometheus.Desc
	available *prometheus.Desc
}

func newBrokerLag(broker string, read func(context.Context) (float64, error), timeout time.Duration) brokerLag {
	labels := prometheus.Labels{"broker": broker}
	return brokerLag{
		read:      read,
		timeout:   timeout,
		backlog:   prometheus.NewDesc("cargowatch_broker_lag_batches", "Batches pending or unacknowledged in the ingest consumer.", nil, labels),
		available: prometheus.NewDesc("cargowatch_broker_lag_available", "Whether the current broker lag sample was collected successfully.", nil, labels),
	}
}

func (c brokerLag) Describe(descriptions chan<- *prometheus.Desc) {
	descriptions <- c.backlog
	descriptions <- c.available
}

func (c brokerLag) Collect(metrics chan<- prometheus.Metric) {
	ctx, cancel := context.WithTimeout(context.Background(), c.timeout)
	defer cancel()

	lag, err := c.read(ctx)
	if err != nil {
		metrics <- prometheus.MustNewConstMetric(c.available, prometheus.GaugeValue, 0)
		return
	}
	metrics <- prometheus.MustNewConstMetric(c.available, prometheus.GaugeValue, 1)
	metrics <- prometheus.MustNewConstMetric(c.backlog, prometheus.GaugeValue, lag)
}

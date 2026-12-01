package clusterregistry

import (
	"context"
	"time"

	"go.uber.org/zap"
)

type Registry interface {
	ListImageClusters(context.Context) ([]Cluster, error)
}

type worker struct {
	cluster Cluster
	cancel  context.CancelFunc
	done    chan struct{}
}

func Watch(
	ctx context.Context,
	registry Registry,
	run func(context.Context, Cluster) error,
	logger *zap.Logger,
) {
	workers := make(map[string]worker)
	defer func() {
		for _, w := range workers {
			w.cancel()
		}
		for _, w := range workers {
			<-w.done
		}
	}()

	ticker := time.NewTicker(5 * time.Second)
	defer ticker.Stop()
	for ctx.Err() == nil {
		syncWorkers(
			ctx,
			registry,
			run,
			logger,
			workers,
		)
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
		}
	}
}

func syncWorkers(
	ctx context.Context,
	registry Registry,
	run func(context.Context, Cluster) error,
	logger *zap.Logger,
	workers map[string]worker,
) {
	queryCtx, cancel := context.WithTimeout(ctx, 3*time.Second)
	clusters, err := registry.ListImageClusters(queryCtx)
	cancel()
	if err != nil {
		if ctx.Err() == nil {
			logger.Warn("could not load Kubernetes clusters", zap.Error(err))
		}
		return
	}

	desired := make(map[string]Cluster, len(clusters))
	for _, cluster := range clusters {
		desired[cluster.ID] = cluster
	}
	for id, w := range workers {
		if desired[id] != w.cluster {
			w.cancel()
		}
		select {
		case <-w.done:
			w.cancel()
			delete(workers, id)
		default:
		}
	}
	for _, cluster := range clusters {
		if _, exists := workers[cluster.ID]; exists || ctx.Err() != nil {
			continue
		}
		workerCtx, stop := context.WithCancel(ctx)
		done := make(chan struct{})
		workers[cluster.ID] = worker{cluster: cluster, cancel: stop, done: done}
		go func() {
			defer close(done)
			err := run(workerCtx, cluster)
			if err != nil && workerCtx.Err() == nil {
				logger.Warn(
					"cluster worker stopped",
					zap.String("clusterId", cluster.ID),
					zap.String("organizationId", cluster.OrganizationID),
					zap.Error(err),
				)
			}
		}()
	}
}

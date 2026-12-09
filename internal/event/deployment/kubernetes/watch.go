package kubernetes

import (
	"context"
	"errors"
	"strings"
	"sync"
	"time"

	"go.uber.org/zap"
	appsv1 "k8s.io/api/apps/v1"
	"k8s.io/apimachinery/pkg/util/validation"
	appinformers "k8s.io/client-go/informers/apps/v1"
	"k8s.io/client-go/kubernetes"
	"k8s.io/client-go/tools/cache"
	"k8s.io/client-go/util/workqueue"

	"cargowatch/internal/event"
	"cargowatch/internal/event/deployment"
	"cargowatch/internal/secret"
)

func Run(
	ctx context.Context,
	client kubernetes.Interface,
	namespaces []string,
	publish func(context.Context, deployment.Transition) error,
	now func() time.Time,
	logger *zap.Logger,
) error {
	if len(namespaces) == 0 {
		return errors.New("at least one Deployment watcher namespace is required")
	}

	queue := workqueue.NewTypedRateLimitingQueue(workqueue.NewTypedItemExponentialFailureRateLimiter[*deployment.Transition](time.Second, time.Minute))
	defer queue.ShutDown()

	informers := make(map[string]appinformers.DeploymentIndexInformer, len(namespaces))
	for _, input := range namespaces {
		namespace := strings.TrimSpace(input)
		if len(validation.IsDNS1123Label(namespace)) != 0 {
			return errors.New("deployment watcher namespaces must be nonempty Kubernetes namespace names")
		}
		if _, exists := informers[namespace]; exists {
			continue
		}

		informer := appinformers.NewTypedDeploymentInformer(client, namespace, 0, nil)
		if err := informer.SetWatchErrorHandlerWithContext(func(_ context.Context, _ *cache.Reflector, err error) {
			logger.Warn("Deployment watch interrupted", zap.String("namespace", namespace), zap.Error(secret.RedactError(err)))
		}); err != nil {
			return err
		}
		if _, err := informer.AddTypedEventHandler(appinformers.DeploymentHandlerFuncs{
			UpdateFunc: func(previous, current *appsv1.Deployment) {
				if change, ok := Compare(previous, current, now().UTC()); ok {
					queue.Add(&change)
				}
			},
		}); err != nil {
			return err
		}
		informers[namespace] = informer
	}

	var workers sync.WaitGroup
	var synced []cache.InformerSynced
	for _, informer := range informers {
		workers.Go(func() { informer.RunWithContext(ctx) })
		synced = append(synced, informer.HasSynced)
	}
	workers.Go(func() {
		if cache.WaitForCacheSync(ctx.Done(), synced...) {
			logger.Info("Deployment watches synchronized", zap.Int("namespaces", len(informers)))
		}
	})
	defer workers.Wait()

	stop := context.AfterFunc(ctx, queue.ShutDown)
	defer stop()
	for ctx.Err() == nil {
		change, shutdown := queue.Get()
		if shutdown {
			break
		}
		deliver(ctx, queue, change, publish, logger)
	}
	return nil
}

func deliver(
	ctx context.Context,
	queue workqueue.TypedRateLimitingInterface[*deployment.Transition],
	change *deployment.Transition,
	publish func(context.Context, deployment.Transition) error,
	logger *zap.Logger,
) {
	defer queue.Done(change)

	if err := publish(ctx, *change); err != nil && ctx.Err() == nil {
		retry := !errors.Is(err, event.ErrInvalidPayload)
		logger.Warn(
			"Deployment change delivery failed",
			zap.String("namespace", change.Namespace),
			zap.String("deployment", change.Deployment),
			zap.Int64("previousGeneration", change.PreviousGeneration),
			zap.Int64("generation", change.Generation),
			zap.Bool("retry", retry),
			zap.Error(err),
		)
		if retry {
			queue.AddRateLimited(change)
			return
		}
	}
	queue.Forget(change)
}

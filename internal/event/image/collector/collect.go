package collector

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"time"

	"go.uber.org/zap"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/equality"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/fields"
	coreinformers "k8s.io/client-go/informers/core/v1"
	"k8s.io/client-go/kubernetes"
	corelisters "k8s.io/client-go/listers/core/v1"
	"k8s.io/client-go/tools/cache"
	"k8s.io/client-go/util/workqueue"

	"cargowatch/internal/event"
	"cargowatch/internal/event/image/observation"
)

func Run(
	ctx context.Context,
	client kubernetes.Interface,
	ingest func(context.Context, observation.Input) error,
	logger *zap.Logger,
) error {
	queue := workqueue.NewTypedRateLimitingQueue(workqueue.NewTypedItemExponentialFailureRateLimiter[*observation.Input](time.Second, time.Minute))
	defer queue.ShutDown()

	pods := coreinformers.NewTypedPodInformer(client, corev1.NamespaceAll, 0, nil)
	events := coreinformers.NewTypedFilteredEventInformer(
		client,
		corev1.NamespaceAll,
		0,
		nil,
		func(options *metav1.ListOptions) {
			options.FieldSelector = fields.OneTermEqualSelector("involvedObject.kind", "Pod").String()
		},
	)
	podLister := corelisters.NewPodLister(pods.GetIndexer())

	if err := pods.SetTransform(func(obj any) (any, error) {
		pod, ok := obj.(*corev1.Pod)
		if !ok || pod == nil {
			return nil, fmt.Errorf("expected a Pod in informer transform, got %T", obj)
		}
		return snapshot(pod), nil
	}); err != nil {
		return err
	}

	addPod := func(pod *corev1.Pod) {
		if pod.Spec.NodeName != "" &&
			(len(pod.Status.ContainerStatuses) > 0 ||
				len(pod.Status.InitContainerStatuses) > 0 ||
				len(pod.Status.EphemeralContainerStatuses) > 0) {
			queue.Add(&observation.Input{Pod: pod})
		}
	}
	if _, err := pods.AddTypedEventHandler(coreinformers.PodHandlerFuncs{
		AddFunc: addPod,
		UpdateFunc: func(previous, current *corev1.Pod) {
			oldPod, newPod := *previous, *current
			oldPod.ResourceVersion, newPod.ResourceVersion = "", ""
			if !equality.Semantic.DeepEqualWithNilDifferentFromEmpty(oldPod, newPod) {
				addPod(current)
			}
		},
	}); err != nil {
		return err
	}

	addEvent := func(event *corev1.Event) {
		if evidence, ok := observation.PullEvidence(event); ok {
			queue.Add(&observation.Input{Events: []corev1.Event{evidence}})
		}
	}
	if _, err := events.AddTypedEventHandler(coreinformers.EventHandlerFuncs{
		AddFunc: addEvent,
		UpdateFunc: func(previous, current *corev1.Event) {
			oldEvidence, oldOK := observation.PullEvidence(previous)
			newEvidence, newOK := observation.PullEvidence(current)
			if newOK && (!oldOK || !equality.Semantic.DeepEqualWithNilDifferentFromEmpty(oldEvidence, newEvidence)) {
				queue.Add(&observation.Input{Events: []corev1.Event{newEvidence}})
			}
		},
	}); err != nil {
		return err
	}

	var informers sync.WaitGroup
	informers.Go(func() { pods.RunWithContext(ctx) })
	informers.Go(func() { events.RunWithContext(ctx) })
	defer informers.Wait()
	if !cache.WaitForCacheSync(ctx.Done(), pods.HasSynced, events.HasSynced) {
		return ctx.Err()
	}
	stop := context.AfterFunc(ctx, queue.ShutDown)
	defer stop()

	for ctx.Err() == nil {
		input, shutdown := queue.Get()
		if shutdown {
			return nil
		}
		process(ctx, queue, input, podLister, ingest, logger)
	}
	return nil
}

func process(
	ctx context.Context,
	queue workqueue.TypedRateLimitingInterface[*observation.Input],
	input *observation.Input,
	pods corelisters.PodLister,
	ingest func(context.Context, observation.Input) error,
	logger *zap.Logger,
) {
	defer queue.Done(input)

	if input.Pod == nil {
		ref := input.Events[0].InvolvedObject
		pod, err := pods.Pods(ref.Namespace).Get(ref.Name)
		if err != nil || pod.UID != ref.UID || pod.Spec.NodeName == "" {
			if queue.NumRequeues(input) < 10 {
				queue.AddRateLimited(input)
			} else {
				queue.Forget(input)
				logger.Warn(
					"image event has no matching scheduled pod",
					zap.String("namespace", ref.Namespace),
					zap.String("pod", ref.Name),
					zap.String("uid", string(ref.UID)),
				)
			}
			return
		}
		// Keep the matched snapshot for retries even if the pod disappears.
		input.Pod = pod
	}

	err := ingest(ctx, *input)
	if err != nil && ctx.Err() == nil {
		retry := !errors.Is(err, event.ErrInvalidPayload)
		logger.Warn(
			"image observation ingestion failed",
			zap.Bool("retry", retry),
			zap.Error(err),
		)
		if retry {
			queue.AddRateLimited(input)
			return
		}
	}
	queue.Forget(input)
}

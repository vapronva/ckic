package controller

import (
	"context"
	"errors"

	"github.com/rs/zerolog/log"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/labels"

	"git.horse/vapronva/ckic/pkg/caddy"
)

func (c *Controller) processNextItem(ctx context.Context) bool {
	key, shutdown := c.queue.Get()
	if shutdown {
		return false
	}
	defer c.queue.Done(key)
	if err := c.reconcile(ctx, key); err != nil {
		c.queue.AddRateLimited(key)
		logReconcileError(key, err, c.queue.NumRequeues(key))
		return true
	}
	c.queue.Forget(key)
	return true
}

func logReconcileError(key string, err error, requeues int) {
	logger := log.With().Str("key", key).Int("requeues", requeues).Logger()
	if errors.Is(err, context.Canceled) {
		logger.Debug().Err(err).Msg("Reconcile canceled")
		return
	}
	logger.Warn().Err(err).Msg("Reconcile failed; requeueing")
}

func (c *Controller) reconcile(ctx context.Context, key string) error {
	ctx, cancel := context.WithTimeout(ctx, reconcileTimeout)
	defer cancel()
	if key == mirrorKey {
		return c.aggregator.PublishMirror(ctx)
	}
	return c.reconcileNode(ctx, key)
}

func (c *Controller) podsOn(node string) ([]*corev1.Pod, error) {
	pods, err := c.podLister.List(labels.Everything())
	if err != nil {
		return nil, err
	}
	var found []*corev1.Pod
	for _, pod := range pods {
		if pod.Spec.NodeName == node {
			found = append(found, pod)
		}
	}
	return found, nil
}

func (c *Controller) reconcileNode(ctx context.Context, node string) error {
	pods, err := c.podsOn(node)
	if err != nil {
		return err
	}
	pod, found := caddy.Serving(pods)
	if !found {
		c.pushState.Delete(node)
		return nil
	}
	snapshot, isLoadable := c.aggregator.CurrentMerged()
	if !isLoadable {
		return nil
	}
	record := pushRecord{digest: snapshot.Digest, containerID: pod.ContainerID, generations: len(pods)}
	if pushed, _ := c.pushState.Load(node); pushed == record {
		return nil
	}
	err = c.pushFn(ctx, pod, snapshot.Caddyfile)
	if errors.Is(err, caddy.ErrConfigRejected) {
		log.Error().Err(err).Str("node", node).Str("pod", pod.Name).
			Msg("Caddy rejected the configuration; retrying on the next change or resync")
		return nil
	}
	if err != nil {
		c.pushState.Delete(node)
		if errors.Is(err, caddy.ErrLoadUncertain) {
			c.uncertain.Store(true)
		}
		return err
	}
	log.Info().Str("node", node).Str("pod", pod.Name).Msg("Updated Caddy configuration")
	c.pushState.Store(node, record)
	if c.aggregator.Accept(snapshot) {
		c.queue.Add(mirrorKey)
	}
	return nil
}

func (c *Controller) Settled() bool {
	return !c.uncertain.Load()
}

func (c *Controller) forceConfigResync() {
	c.pushState.Clear()
	c.enqueueNodes()
}

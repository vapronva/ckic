package controller

import (
	"context"
	"errors"
	"strings"

	"github.com/rs/zerolog/log"
	apierrors "k8s.io/apimachinery/pkg/api/errors"

	"git.horse/vapronva/ckic/pkg/aggregator"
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
	logger := log.With().
		Str("key", key).
		Int("requeues", requeues).
		Logger()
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
	nodeName, isRollout := strings.CutPrefix(key, rolloutKeyPrefix)
	if !isRollout {
		return c.reconcileNode(ctx, key)
	}
	node, err := c.nodeLister.Get(nodeName)
	if apierrors.IsNotFound(err) {
		return nil
	}
	if err != nil {
		return err
	}
	return c.applyCaddy(ctx, node)
}

func (c *Controller) reconcileNode(ctx context.Context, nodeName string) error {
	_, pending := c.pendingApply.LoadAndDelete(nodeName)
	node, err := c.nodeLister.Get(nodeName)
	if apierrors.IsNotFound(err) {
		c.pushState.Delete(nodeName)
		c.templateHashes.Delete(nodeName)
		return caddy.Teardown(ctx, c.config.Deploy, nodeName)
	}
	if err == nil && pending {
		err = c.applyCaddy(ctx, node)
	}
	if err != nil {
		c.pendingApply.Store(nodeName, struct{}{})
		return err
	}
	snapshot, isLoadable := c.aggregator.CurrentMerged()
	if !isLoadable {
		return nil
	}
	pod, err := caddy.FindStartedPod(ctx, c.config.Deploy, nodeName)
	if err != nil {
		return err
	}
	return c.loadConfig(ctx, nodeName, pod, snapshot)
}

func (c *Controller) loadConfig(ctx context.Context, nodeName string, pod caddy.Pod, snapshot aggregator.Snapshot) error {
	if pod.ContainerID == "" {
		log.Debug().Str("node", nodeName).Msg("No started Caddy container to push to yet")
		return nil
	}
	record := pushRecord{digest: snapshot.Digest, containerID: pod.ContainerID}
	if pushed, _ := c.pushState.Load(nodeName); pushed != record {
		err := c.pushFn(ctx, pod.IP, snapshot.Caddyfile)
		if errors.Is(err, caddy.ErrConfigRejected) {
			log.Error().Err(err).Str("node", nodeName).Str("pod", pod.Name).
				Msg("Caddy rejected the configuration; retrying on the next change or resync")
			return nil
		}
		if err != nil {
			c.pushState.Delete(nodeName)
			return err
		}
		log.Info().Str("node", nodeName).Str("pod", pod.Name).Msg("Updated Caddy configuration")
		c.pushState.Store(nodeName, record)
	}
	if c.aggregator.Accept(snapshot) {
		c.queue.Add(mirrorKey)
	}
	return nil
}

func (c *Controller) forceConfigResync() {
	c.pushState.Clear()
	c.enqueueManagedNodes()
}

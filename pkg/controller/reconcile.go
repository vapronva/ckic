package controller

import (
	"context"
	"errors"

	"github.com/rs/zerolog/log"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/labels"
	"k8s.io/apimachinery/pkg/util/sets"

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
		allow := false
		if c.aggregator.PendingCompression() {
			var err error
			allow, err = c.allSupportCompression()
			if err != nil {
				return err
			}
		}
		return c.aggregator.PublishMirror(ctx, allow)
	}
	if key == rolloutKey {
		return c.admitRollout(ctx)
	}
	return c.reconcileNode(ctx, key)
}

func (c *Controller) allSupportCompression() (bool, error) {
	managed := sets.New(c.nodes.GetStore().ListKeys()...)
	for name := range managed {
		deployment, err := c.deployLister.Get(caddy.DeploymentName(name))
		if err != nil && !apierrors.IsNotFound(err) {
			return false, err
		}
		if deployment != nil && deployment.DeletionTimestamp == nil && caddy.ManagedNodeName(deployment) == name && !caddy.SupportsOverlap(&deployment.Spec.Template.Spec) {
			return false, nil
		}
	}
	pods, err := c.podLister.List(labels.Everything())
	if err != nil {
		return false, err
	}
	for _, pod := range pods {
		name := caddy.ManagedNodeName(pod)
		if managed.Has(name) && caddy.IsActivePod(pod) && !caddy.IsPrePullPod(pod, name) && !caddy.SupportsOverlap(&pod.Spec) {
			return false, nil
		}
	}
	return true, nil
}

func (c *Controller) reconcileNode(ctx context.Context, nodeName string) error {
	_, pending := c.pendingApply.LoadAndDelete(nodeName)
	node, err := c.nodeLister.Get(nodeName)
	if apierrors.IsNotFound(err) {
		c.pushState.Range(func(key, _ any) bool {
			if key.(pushTarget).node == nodeName {
				c.pushState.Delete(key)
			}
			return true
		})
		c.templateHashes.Delete(templateKey{nodeName, true})
		c.templateHashes.Delete(templateKey{nodeName, false})
		return caddy.Teardown(ctx, c.config.Deploy, nodeName)
	}
	if err != nil {
		c.pendingApply.Store(nodeName, struct{}{})
		return err
	}
	if pending {
		err = c.applyCaddy(ctx, node)
		if err != nil {
			c.pendingApply.Store(nodeName, struct{}{})
		}
	}
	snapshot, isLoadable := c.aggregator.CurrentMerged()
	if !isLoadable {
		return err
	}
	pods, listErr := caddy.FindStartedPods(ctx, c.config.Deploy, nodeName)
	if listErr != nil {
		return errors.Join(err, listErr)
	}
	for _, pod := range pods {
		err = errors.Join(err, c.loadConfig(ctx, nodeName, pod, snapshot))
	}
	return err
}

func (c *Controller) loadConfig(ctx context.Context, nodeName string, pod caddy.Pod, snapshot aggregator.Snapshot) error {
	if !pod.Overlap && len(snapshot.Caddyfile) > corev1.MaxSecretSize {
		log.Warn().Str("pod", pod.Name).Msg("Large configurations require a Caddy image with compressed boot support")
		return nil
	}
	target := pushTarget{nodeName, pod.AdminPort}
	record := pushRecord{digest: snapshot.Digest, containerID: pod.ContainerID}
	if pushed, _ := c.pushState.Load(target); pushed != record {
		err := c.pushFn(ctx, pod, snapshot.Caddyfile)
		if errors.Is(err, caddy.ErrConfigRejected) {
			log.Error().Err(err).Str("node", nodeName).Str("pod", pod.Name).
				Msg("Caddy rejected the configuration; retrying on the next change or resync")
			return nil
		}
		if err != nil {
			c.pushState.Delete(target)
			return err
		}
		log.Info().Str("node", nodeName).Str("pod", pod.Name).Msg("Updated Caddy configuration")
		c.pushState.Store(target, record)
	}
	if c.aggregator.RecordLoad(snapshot) {
		c.queue.Add(mirrorKey)
	}
	return nil
}

func (c *Controller) forceConfigResync() {
	c.pushState.Clear()
	c.enqueueManagedNodes()
}

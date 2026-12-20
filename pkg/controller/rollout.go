package controller

import (
	"context"
	"time"

	"github.com/rs/zerolog"
	"github.com/rs/zerolog/log"
	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/labels"

	"git.horse/vapronva/ckic/pkg/caddy"
)

var stuckRolloutSampler = &zerolog.BurstSampler{Burst: 1, Period: time.Minute}

type nodeRollout struct {
	name         string
	isInService  bool
	isPending    bool
	isAvailable  bool
	needsPrePull bool
	overlap      bool
	unbootable   bool
	hostNetwork  bool
	prePull      *corev1.Pod
	deployment   *appsv1.Deployment
}

func (c *Controller) applyCaddy(ctx context.Context, node *corev1.Node) error {
	isHeld, err := c.syncRollout(ctx, node)
	if err != nil {
		return err
	}
	opts, externalIPs := c.config.Deploy, c.config.ExternalEndpoints[node.Name]
	if isHeld && !opts.EnableCiliumLB {
		return nil
	}
	if err := caddy.EnsureLoadBalancerService(ctx, opts, node.Name, externalIPs); err != nil || isHeld {
		return err
	}
	return caddy.DeleteStaleDeployments(ctx, opts, node.Name)
}

func (c *Controller) syncRollout(ctx context.Context, node *corev1.Node) (bool, error) {
	deployment, err := c.deployLister.Get(caddy.DeploymentName(node.Name))
	if err != nil && !apierrors.IsNotFound(err) {
		return false, err
	}
	self := c.nodeRollout(node, deployment)
	if err := c.syncPrePullPod(ctx, self, time.Now()); err != nil {
		return false, err
	}
	if self.needsPrePull && !self.hasPrePulled(c.config.Deploy.CaddyImage) {
		c.warnBlocked(&self)
		return true, nil
	}
	if !self.isPending {
		return false, self.apply(ctx, c.config.Deploy)
	}
	if self.isInService {
		c.queue.Add(rolloutKey)
	}
	return true, nil
}

func (r nodeRollout) apply(ctx context.Context, opts caddy.DeployOptions) error {
	opts.HostNetworkOverlap = r.overlap
	return caddy.ApplyDeployment(ctx, opts, r.name, r.deployment)
}

func (c *Controller) admitRollout(ctx context.Context) error {
	fleet, err := c.listRollouts(ctx)
	if err != nil {
		return err
	}
	image := c.config.Deploy.CaddyImage
	selected, blocker := nextRollout(fleet, image)
	if blocker != nil {
		c.warnBlocked(blocker)
		c.queue.AddAfter(rolloutKey, rolloutPollInterval)
	}
	if selected == nil {
		return nil
	}
	log.Info().Str("node", selected.name).Msg("Rolling out Caddy")
	c.queue.AddAfter(rolloutKey, rolloutPollInterval)
	return selected.apply(ctx, c.config.Deploy)
}

func nextRollout(fleet []nodeRollout, image string) (*nodeRollout, *nodeRollout) {
	var pending, repair, unavailable *nodeRollout
	for i := range fleet {
		node := &fleet[i]
		if node.deployment == nil {
			continue
		}
		if node.needsPrePull && !node.hasPrePulled(image) || node.unbootable {
			return nil, node
		}
		if !node.isAvailable {
			unavailable = node
			if node.isPending && (repair == nil || node.name < repair.name) {
				repair = node
			}
			continue
		}
		if !node.isPending {
			continue
		}
		terminating := node.deployment.Status.TerminatingReplicas
		if node.overlap && terminating != nil && *terminating > 0 {
			continue
		}
		if pending == nil || node.name < pending.name {
			pending = node
		}
	}
	if repair != nil {
		return repair, nil
	}
	if pending != nil && unavailable != nil {
		return nil, unavailable
	}
	return pending, nil
}

func (c *Controller) warnBlocked(node *nodeRollout) {
	problem := c.blockerProblem(node, c.config.Deploy.CaddyImage)
	if problem == "" {
		return
	}
	sampled := log.Logger.Sample(stuckRolloutSampler)
	sampled.Warn().Str("node", node.name).Str("status", problem).Msg("Caddy rollout is stuck; fix or cordon the blocking node")
}

func (c *Controller) blockerProblem(blocker *nodeRollout, image string) string {
	if blocker.needsPrePull && !blocker.hasPrePulled(image) {
		if !blocker.matchesPrePull(image) {
			return ""
		}
		if blocker.hostNetwork && blocker.prePull.Status.Phase == corev1.PodFailed {
			return "Caddy pre-pull capability check failed"
		}
		return caddy.PodProblem(blocker.prePull)
	}
	if blocker.unbootable {
		return "the configuration is over 1 MiB and this node's new Caddy template cannot boot it compressed"
	}
	return c.caddyProblem(*blocker)
}

func (r nodeRollout) matchesPrePull(image string) bool {
	return r.prePull != nil && caddy.PrePullTarget(r.prePull) == image && caddy.ChecksOverlap(r.prePull) == r.hostNetwork
}

func (r nodeRollout) hasPrePulled(image string) bool {
	return r.matchesPrePull(image) && caddy.IsImagePrePulled(r.prePull) && (!r.overlap || caddy.PrePullSupportsOverlap(r.prePull))
}

func (c *Controller) caddyProblem(rollout nodeRollout) string {
	pods, err := c.podLister.List(labels.ValidatedSetSelector(caddy.ManagedLabels(rollout.name)))
	if err != nil {
		return ""
	}
	for _, pod := range pods {
		if !caddy.IsActivePod(pod) {
			continue
		}
		if problem := caddy.PodProblem(pod); problem != "" {
			return problem
		}
	}
	return caddy.DeploymentProblem(rollout.deployment, time.Now())
}

func (c *Controller) listRollouts(ctx context.Context) ([]nodeRollout, error) {
	nodes, err := c.nodeLister.List(labels.Everything())
	if err != nil {
		return nil, err
	}
	deployments, err := caddy.ListDeployments(ctx, c.config.Deploy)
	if err != nil {
		return nil, err
	}
	fleet := make([]nodeRollout, 0, len(nodes))
	for _, node := range nodes {
		if isInService(node) {
			fleet = append(fleet, c.nodeRollout(node, deployments[caddy.DeploymentName(node.Name)]))
		}
	}
	return fleet, nil
}

func (c *Controller) nodeRollout(node *corev1.Node, deployment *appsv1.Deployment) nodeRollout {
	opts := c.config.Deploy
	rollout := nodeRollout{name: node.Name, isInService: isInService(node), isAvailable: true, deployment: deployment, hostNetwork: opts.UseHostNetwork}
	if prePull, err := c.podLister.Get(caddy.PrePullPodName(node.Name)); err == nil && caddy.IsPrePullPod(prePull, node.Name) {
		rollout.prePull = prePull
	}
	probe := rollout.matchesPrePull(opts.CaddyImage) && caddy.PrePullSupportsOverlap(rollout.prePull)
	if deployment == nil {
		rollout.needsPrePull = opts.UseHostNetwork && opts.PrePullImage
		rollout.overlap = rollout.needsPrePull && probe
		return rollout
	}
	installed := caddy.SupportsOverlap(&deployment.Spec.Template.Spec)
	imageChanged := caddyImageOf(deployment) != opts.CaddyImage && caddy.AppliedTemplateHash(deployment) != c.templateHash(node.Name, installed)
	if opts.UseHostNetwork {
		rollout.overlap = installed && !imageChanged || imageChanged && opts.PrePullImage && probe
	}
	rollout.unbootable = installed && !rollout.overlap && c.aggregator.NeedsCompressedBoot()
	rollout.isPending = caddy.AppliedTemplateHash(deployment) != c.templateHash(node.Name, rollout.overlap)
	rollout.isAvailable = isRolledOut(deployment)
	rollout.needsPrePull = rollout.isPending && rollout.isInService && opts.PrePullImage && (imageChanged || rollout.overlap && !installed)
	return rollout
}

type templateKey struct {
	name    string
	overlap bool
}

func (c *Controller) templateHash(nodeName string, overlap bool) string {
	key := templateKey{nodeName, overlap}
	if hash, ok := c.templateHashes.Load(key); ok {
		return hash.(string)
	}
	opts := c.config.Deploy
	opts.HostNetworkOverlap = overlap
	hash := caddy.TemplateHash(opts, nodeName)
	c.templateHashes.Store(key, hash)
	return hash
}

func isInService(node *corev1.Node) bool {
	if node.Spec.Unschedulable {
		return false
	}
	for _, condition := range node.Status.Conditions {
		if condition.Type == corev1.NodeReady {
			return condition.Status == corev1.ConditionTrue
		}
	}
	return false
}

func (c *Controller) syncPrePullPod(ctx context.Context, rollout nodeRollout, now time.Time) error {
	opts := c.config.Deploy
	pod := rollout.prePull
	isKept := rollout.needsPrePull && rollout.matchesPrePull(opts.CaddyImage) && !isRetryablePrePull(pod, now)
	switch {
	case pod != nil && !isKept:
		return caddy.DeletePrePullPod(ctx, opts, pod)
	case pod == nil && rollout.needsPrePull:
		return caddy.CreatePrePullPod(ctx, opts, rollout.name)
	case isKept && pod.Status.Phase == corev1.PodFailed:
		c.pendingApply.Store(rollout.name, struct{}{})
		c.queue.AddAfter(rollout.name, prePullRetryInterval-now.Sub(pod.CreationTimestamp.Time))
	}
	return nil
}

func isRetryablePrePull(pod *corev1.Pod, now time.Time) bool {
	return pod.Status.Phase == corev1.PodFailed && !caddy.IsImagePrePulled(pod) &&
		now.Sub(pod.CreationTimestamp.Time) >= prePullRetryInterval
}

func isRolledOut(deployment *appsv1.Deployment) bool {
	replicas := int32(1)
	if deployment.Spec.Replicas != nil {
		replicas = *deployment.Spec.Replicas
	}
	status := deployment.Status
	return (status.TerminatingReplicas == nil || *status.TerminatingReplicas == 0 || caddy.SupportsOverlap(&deployment.Spec.Template.Spec)) &&
		status.ObservedGeneration >= deployment.Generation &&
		status.Replicas == replicas && status.UpdatedReplicas == replicas && status.AvailableReplicas == replicas
}

func caddyImageOf(deployment *appsv1.Deployment) string {
	for _, container := range deployment.Spec.Template.Spec.Containers {
		if container.Name == "caddy" {
			return container.Image
		}
	}
	return ""
}

package controller

import (
	"context"
	"errors"
	"time"

	"github.com/rs/zerolog/log"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	"git.horse/vapronva/ckic/pkg/caddy"
)

const replacementSettles = 40 * time.Second

func (c *Controller) retireDeployments(ctx context.Context) {
	for {
		remaining, err := c.retireReplaced(ctx)
		if err != nil {
			log.Warn().Err(err).Msg("Removing a per-node Caddy Deployment failed; retrying")
		} else if remaining == 0 {
			return
		}
		select {
		case <-ctx.Done():
			return
		case <-time.After(2 * time.Second):
		}
	}
}

func (c *Controller) retireReplaced(ctx context.Context) (int, error) {
	owned := metav1.ListOptions{LabelSelector: caddy.ManagedLabel + "," + caddy.InstanceLabel}
	deployments, err := c.client.AppsV1().Deployments(c.config.Namespace).List(ctx, owned)
	if err != nil {
		return 0, err
	}
	for _, deployment := range deployments.Items {
		node := deployment.Labels[caddy.InstanceLabel]
		pods, listErr := c.podsOn(node)
		if listErr != nil || !hasSettled(pods) {
			err = errors.Join(err, listErr)
			continue
		}
		log.Info().Str("node", node).Str("deployment", deployment.Name).Msg("Removing the per-node Deployment that the DaemonSet replaced")
		err = errors.Join(err, c.retireNode(ctx, node, deployment.Name))
	}
	return len(deployments.Items), err
}

func hasSettled(pods []*corev1.Pod) bool {
	for _, pod := range pods {
		for _, condition := range pod.Status.Conditions {
			if caddy.IsInstance(pod) && pod.DeletionTimestamp == nil && condition.Type == corev1.PodReady && condition.Status == corev1.ConditionTrue && time.Since(condition.LastTransitionTime.Time) > replacementSettles {
				return true
			}
		}
	}
	return false
}

func (c *Controller) retireNode(ctx context.Context, node, deployment string) error {
	core := c.client.CoreV1()
	owned := metav1.ListOptions{LabelSelector: caddy.ManagedLabel + "," + caddy.InstanceLabel + "=" + node}
	services, err := core.Services(c.config.Namespace).List(ctx, owned)
	if err != nil {
		return err
	}
	for _, service := range services.Items {
		if err := core.Services(c.config.Namespace).Delete(ctx, service.Name, metav1.DeleteOptions{}); err != nil {
			return err
		}
	}
	return c.client.AppsV1().Deployments(c.config.Namespace).Delete(ctx, deployment, metav1.DeleteOptions{})
}

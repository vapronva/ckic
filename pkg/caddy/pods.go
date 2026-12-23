package caddy

import (
	"fmt"
	"strings"

	corev1 "k8s.io/api/core/v1"
)

const (
	CaddyfileKey  = "Caddyfile"
	ManagedLabel  = "ckic.cmld.ru/caddy-managed=true"
	InstanceLabel = "instance"

	labelType     = "ckic.cmld.ru/type"
	typeCaddy     = "caddy"
	containerName = "caddy"
	originEnv     = "CADDY_ADMIN_ORIGIN"
)

type Pod struct {
	Name        string
	IP          string
	Origin      string
	ContainerID string
}

func BootConfigLabels() map[string]string {
	return map[string]string{"ckic.cmld.ru/caddy-managed": "true", labelType: "aggregated-config"}
}

func IsInstance(pod *corev1.Pod) bool {
	return pod.Labels[labelType] == typeCaddy
}

func IsReady(pod *corev1.Pod) bool {
	for _, condition := range pod.Status.Conditions {
		if condition.Type == corev1.PodReady {
			return condition.Status == corev1.ConditionTrue
		}
	}
	return false
}

func Serving(pods []*corev1.Pod) (Pod, bool) {
	var chosen *corev1.Pod
	for _, pod := range pods {
		if pod.DeletionTimestamp != nil || pod.Status.PodIP == "" || runningContainer(pod) == "" {
			continue
		}
		if chosen == nil || IsReady(pod) && !IsReady(chosen) || IsReady(pod) == IsReady(chosen) && chosen.CreationTimestamp.Before(&pod.CreationTimestamp) {
			chosen = pod
		}
	}
	if chosen == nil {
		return Pod{}, false
	}
	return Pod{Name: chosen.Name, IP: chosen.Status.PodIP, Origin: originOf(chosen), ContainerID: runningContainer(chosen)}, true
}

func originOf(pod *corev1.Pod) string {
	for _, container := range pod.Spec.Containers {
		for _, variable := range container.Env {
			if container.Name == containerName && variable.Name == originEnv {
				return variable.Value
			}
		}
	}
	return ""
}

func runningContainer(pod *corev1.Pod) string {
	for _, status := range pod.Status.ContainerStatuses {
		if status.Name == containerName && status.State.Running != nil {
			return status.ContainerID
		}
	}
	return ""
}

func ValidateName(kind, name string, check func(string) []string) error {
	if errs := check(name); len(errs) > 0 {
		return fmt.Errorf("invalid %s %q: %s", kind, name, strings.Join(errs, "; "))
	}
	return nil
}

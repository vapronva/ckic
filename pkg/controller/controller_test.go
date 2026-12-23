package controller

import (
	"context"
	"errors"
	"strings"
	"testing"
	"time"

	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/util/wait"
	"k8s.io/client-go/kubernetes"
	"k8s.io/client-go/kubernetes/fake"
	clienttesting "k8s.io/client-go/testing"

	"git.horse/vapronva/ckic/pkg/caddy"
)

func newTestController(t *testing.T, client kubernetes.Interface) *Controller {
	t.Helper()
	c, err := NewController(client, Config{BaseConfigMapName: "caddy-config", Namespace: "caddy-system", BootConfigMapName: "merged"})
	if err != nil {
		t.Fatalf("NewController: %v", err)
	}
	t.Cleanup(c.queue.ShutDown)
	return c
}

func startedPod(namespace string) *corev1.Pod {
	return &corev1.Pod{
		Name: "caddy", Namespace: namespace, Labels: map[string]string{"ckic.cmld.ru/caddy-managed": "true", "ckic.cmld.ru/type": "caddy"},
		Spec: corev1.PodSpec{NodeName: "node1"},
		Status: corev1.PodStatus{
			PodIP:             "192.0.2.1",
			ContainerStatuses: []corev1.ContainerStatus{{Name: "caddy", State: corev1.ContainerState{Running: &corev1.ContainerStateRunning{}}, ContainerID: "container-1"}},
		},
	}
}

func TestReconcileNodePushesOnlyWhenNeeded(t *testing.T) {
	t.Parallel()
	pod := startedPod("caddy-system")
	client := fake.NewClientset(pod)
	c := newTestController(t, client)
	if err := c.pods.GetStore().Add(pod); err != nil {
		t.Fatal(err)
	}
	var pushes []string
	c.pushFn = func(_ context.Context, _ caddy.Pod, merged string) error {
		pushes = append(pushes, merged)
		if merged == "timeout\n" {
			return caddy.ErrLoadUncertain
		}
		if merged == "rejected\n" {
			return caddy.ErrConfigRejected
		}
		return nil
	}
	reconcile := func(step string, wantPushes int) {
		t.Helper()
		if err := c.reconcileNode(t.Context(), "node1"); err != nil {
			t.Fatalf("%s: %v", step, err)
		}
		if len(pushes) != wantPushes {
			t.Fatalf("%s: pushes = %d, want %d", step, len(pushes), wantPushes)
		}
	}
	reconcile("missing base", 0)
	c.aggregator.UpdateBase("base\n")
	reconcile("first push", 1)
	reconcile("same digest and container", 1)
	c.aggregator.UpdateBase("changed\n")
	reconcile("config change", 2)
	restart := func(id string) {
		t.Helper()
		pod.Status.ContainerStatuses[0].ContainerID = id
	}
	restart("")
	reconcile("container restarting", 2)
	restart("container-2")
	reconcile("container restarted", 3)
	c.forceConfigResync()
	reconcile("forced resync", 4)
	if pushes[3] != "changed\n" {
		t.Fatalf("pushed %q", pushes[3])
	}
	c.aggregator.UpdateBase("rejected\n")
	reconcile("rejected config", 5)
	reconcile("rejected config on the next trigger", 6)
	if err := c.aggregator.PublishMirror(t.Context()); err != nil {
		t.Fatal(err)
	}
	oversized := strings.Repeat("x", corev1.MaxSecretSize)
	c.aggregator.SetExternal("team/large", oversized)
	reconcile("config that cannot be saved for boot", 7)
	if err := c.aggregator.PublishMirror(t.Context()); err != nil {
		t.Fatal(err)
	}
	mirror, err := client.CoreV1().ConfigMaps(c.config.Namespace).Get(t.Context(), "merged", metav1.GetOptions{})
	if err != nil {
		t.Fatal(err)
	}
	if mirror.Data[caddy.CaddyfileKey] != pushes[3] {
		t.Fatal("rejected or oversized config replaced the last loaded boot snapshot")
	}
	c.aggregator.RemoveExternal("team/large")
	if !c.Settled() {
		t.Fatal("not settled although every load was answered")
	}
	c.aggregator.UpdateBase("timeout")
	if err := c.reconcileNode(t.Context(), "node1"); !errors.Is(err, caddy.ErrLoadUncertain) {
		t.Fatalf("load error = %v", err)
	}
	c.aggregator.UpdateBase("changed")
	reconcile("restore previous config after uncertain load", 9)
	if c.Settled() {
		t.Fatal("an unanswered load was forgotten")
	}
}

func TestRunWaitsForBaseAndPushesAllConfigFragments(t *testing.T) {
	t.Parallel()
	client := fake.NewClientset(
		startedPod("system"),
		&corev1.ConfigMap{Name: "external", Namespace: "team", Labels: map[string]string{"aggregate": "true"}, Data: map[string]string{caddy.CaddyfileKey: "external"}},
	)
	c, err := NewController(client, Config{
		Namespace: "system", BaseConfigMapName: "base", BootConfigMapName: "merged",
		ExternalEnable: true, ExternalLabel: "aggregate=true", ExternalAllowNamespaces: []string{"team", "system"},
	})
	if err != nil {
		t.Fatal(err)
	}
	pushed := make(chan string, 1)
	c.pushFn = func(_ context.Context, _ caddy.Pod, config string) error {
		select {
		case pushed <- config:
		default:
		}
		return nil
	}
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	done := make(chan error, 1)
	go func() { done <- c.Run(ctx) }()
	if _, err := client.CoreV1().ConfigMaps("system").Create(ctx, &corev1.ConfigMap{
		Name: "base", Namespace: "system", Data: map[string]string{caddy.CaddyfileKey: "base"},
	}, metav1.CreateOptions{}); err != nil {
		t.Fatal(err)
	}
	var loaded string
	select {
	case loaded = <-pushed:
	case err := <-done:
		t.Fatalf("Run exited: %v", err)
	case <-time.After(5 * time.Second):
		t.Fatal("initial config was not pushed")
	}
	if !strings.HasPrefix(loaded, "base\n") || !strings.Contains(loaded, "external") {
		t.Fatalf("initial config omitted informer data: %q", loaded)
	}
	if err := wait.PollUntilContextCancel(ctx, time.Millisecond, true, func(ctx context.Context) (bool, error) {
		mirror, err := client.CoreV1().ConfigMaps("system").Get(ctx, "merged", metav1.GetOptions{})
		return err == nil && mirror.Data[caddy.CaddyfileKey] == loaded, nil
	}); err != nil {
		t.Fatal("loaded config was not published as the boot snapshot")
	}
	cancel()
	select {
	case err := <-done:
		if err != nil {
			t.Fatal(err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("controller did not stop")
	}
}

func TestBootSnapshotKeepsLoadedConfigAcrossWriteFailures(t *testing.T) {
	t.Parallel()
	pod := startedPod("caddy-system")
	client := fake.NewClientset(pod)
	c := newTestController(t, client)
	if err := c.pods.GetStore().Add(pod); err != nil {
		t.Fatal(err)
	}
	if err := c.aggregator.InitializeMirror(t.Context()); err != nil {
		t.Fatal(err)
	}
	pushes := 0
	c.pushFn = func(_ context.Context, _ caddy.Pod, merged string) error {
		pushes++
		if merged != "loaded\n" {
			return caddy.ErrConfigRejected
		}
		c.aggregator.UpdateBase("broken\n")
		return nil
	}
	writeError := apierrors.NewServiceUnavailable("etcd unavailable")
	isWriteFailing := true
	client.PrependReactor("patch", "configmaps", func(clienttesting.Action) (bool, runtime.Object, error) {
		if isWriteFailing {
			return true, nil, writeError
		}
		return false, nil, nil
	})
	c.aggregator.UpdateBase("loaded\n")
	if err := c.reconcileNode(t.Context(), "node1"); err != nil {
		t.Fatal(err)
	}
	if err := c.reconcile(t.Context(), mirrorKey); !errors.Is(err, writeError) {
		t.Fatalf("boot snapshot write = %v", err)
	}
	if err := c.reconcileNode(t.Context(), "node1"); err != nil {
		t.Fatalf("reconcile of rejected config = %v", err)
	}
	isWriteFailing = false
	if err := c.reconcile(t.Context(), mirrorKey); err != nil {
		t.Fatal(err)
	}
	mirror, err := client.CoreV1().ConfigMaps(c.config.Namespace).Get(t.Context(), "merged", metav1.GetOptions{})
	if err != nil {
		t.Fatal(err)
	}
	if got := mirror.Data[caddy.CaddyfileKey]; got != "loaded\n" {
		t.Fatalf("boot snapshot = %q, want the config Caddy loaded", got)
	}
	if pushes != 2 {
		t.Fatalf("pushes = %d, want 2: boot snapshot retries must not reload Caddy", pushes)
	}
}

func TestServingFollowsTheReadyGeneration(t *testing.T) {
	t.Parallel()
	generation := func(name string, age time.Duration, ready, terminating bool) *corev1.Pod {
		pod := startedPod("caddy-system")
		pod.Name, pod.Status.ContainerStatuses[0].ContainerID = name, name
		pod.CreationTimestamp = metav1.NewTime(time.Now().Add(-age))
		if ready {
			pod.Status.Conditions = []corev1.PodCondition{{Type: corev1.PodReady, Status: corev1.ConditionTrue}}
		}
		if terminating {
			pod.DeletionTimestamp = new(metav1.Now())
		}
		return pod
	}
	for name, test := range map[string]struct {
		pods []*corev1.Pod
		want string
	}{
		"booting successor":        {[]*corev1.Pod{generation("old", time.Hour, true, false), generation("new", time.Second, false, false)}, "old"},
		"both ready":               {[]*corev1.Pod{generation("new", time.Second, true, false), generation("old", time.Hour, true, false)}, "new"},
		"deleted before a new one": {[]*corev1.Pod{generation("old", time.Hour, true, true), generation("new", time.Second, false, false)}, "new"},
		"only a terminating one":   {[]*corev1.Pod{generation("old", time.Hour, true, true)}, ""},
		"first boot, never ready":  {[]*corev1.Pod{generation("new", time.Second, false, false)}, "new"},
	} {
		if got, _ := caddy.Serving(test.pods); got.Name != test.want {
			t.Errorf("%s: push goes to %q, want %q", name, got.Name, test.want)
		}
	}
}

func TestDeploymentsStayUntilReplaced(t *testing.T) {
	t.Parallel()
	owned := map[string]string{"app": "caddy", "instance": "node1", "ckic.cmld.ru/caddy-managed": "true"}
	client := fake.NewClientset(
		&appsv1.Deployment{Name: "caddy-node1", Namespace: "caddy-system", Labels: owned},
		&corev1.Service{Name: "caddy-node1-loadbalancer", Namespace: "caddy-system", Labels: owned},
		&corev1.Service{Name: "someone-else", Namespace: "caddy-system"},
	)
	c := newTestController(t, client)
	pod := startedPod("caddy-system")
	if err := c.pods.GetStore().Add(pod); err != nil {
		t.Fatal(err)
	}
	left := func() (int, int) {
		t.Helper()
		if _, err := c.retireReplaced(t.Context()); err != nil {
			t.Fatal(err)
		}
		deployments, _ := client.AppsV1().Deployments("caddy-system").List(t.Context(), metav1.ListOptions{})
		services, _ := client.CoreV1().Services("caddy-system").List(t.Context(), metav1.ListOptions{})
		return len(deployments.Items), len(services.Items)
	}
	if deployments, services := left(); deployments != 1 || services != 2 {
		t.Fatalf("removed before a replacement was ready: %d deployments, %d services", deployments, services)
	}
	pod.Status.Conditions = []corev1.PodCondition{{Type: corev1.PodReady, Status: corev1.ConditionTrue, LastTransitionTime: metav1.NewTime(time.Now().Add(-time.Minute))}}
	if deployments, services := left(); deployments != 0 || services != 1 {
		t.Fatalf("after the replacement settled: %d deployments, %d services", deployments, services)
	}
}

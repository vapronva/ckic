package controller

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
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
	appsv1listers "k8s.io/client-go/listers/apps/v1"
	corev1listers "k8s.io/client-go/listers/core/v1"
	clienttesting "k8s.io/client-go/testing"
	"k8s.io/client-go/tools/cache"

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
		Name: "caddy", Namespace: namespace, Labels: caddy.ManagedLabels("node1"),
		Status: corev1.PodStatus{
			PodIP:             "192.0.2.1",
			ContainerStatuses: []corev1.ContainerStatus{{Name: "caddy", Started: new(true), ContainerID: "container-1"}},
		},
	}
}

func TestReconcileNodePushesOnlyWhenNeeded(t *testing.T) {
	t.Parallel()
	pod := startedPod("caddy-system")
	client := fake.NewClientset(pod)
	c := newTestController(t, client)
	if err := c.nodes.GetStore().Add(&corev1.Node{Name: "node1"}); err != nil {
		t.Fatal(err)
	}
	var pushes []string
	c.pushFn = func(_ context.Context, _ caddy.Pod, merged string) error {
		pushes = append(pushes, merged)
		if merged == "timeout\n" {
			return context.DeadlineExceeded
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
		if _, err := client.CoreV1().Pods(pod.Namespace).UpdateStatus(t.Context(), pod, metav1.UpdateOptions{}); err != nil {
			t.Fatal(err)
		}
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
	if err := c.aggregator.PublishMirror(t.Context(), true); err != nil {
		t.Fatal(err)
	}
	oversized := strings.Repeat("x", corev1.MaxSecretSize)
	c.aggregator.SetExternal("team/large", oversized)
	reconcile("config that cannot be saved for boot", 6)
	mirror, err := client.CoreV1().ConfigMaps(c.config.Namespace).Get(t.Context(), "merged", metav1.GetOptions{})
	if err != nil {
		t.Fatal(err)
	}
	if mirror.Data[caddy.CaddyfileKey] != pushes[3] {
		t.Fatal("rejected or oversized config replaced the last loaded boot snapshot")
	}
	c.aggregator.RemoveExternal("team/large")
	c.aggregator.UpdateBase("timeout")
	if err := c.reconcileNode(t.Context(), "node1"); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("load error = %v", err)
	}
	c.aggregator.UpdateBase("changed")
	reconcile("restore previous config after uncertain load", 8)
}

func TestPushesEachHostGenerationUntilTermination(t *testing.T) {
	t.Parallel()
	first := startedPod("caddy-system")
	second := first.DeepCopy()
	second.Name = "caddy-new"
	second.Status.ContainerStatuses[0].ContainerID = "container-2"
	second.Spec.Containers = []corev1.Container{{Name: "caddy", Ports: []corev1.ContainerPort{{Name: "admin", ContainerPort: 2020}}}}
	client := fake.NewClientset(first, second)
	c := newTestController(t, client)
	if err := c.nodes.GetStore().Add(&corev1.Node{Name: "node1"}); err != nil {
		t.Fatal(err)
	}
	pushes := make(map[int32]int)
	c.pushFn = func(_ context.Context, pod caddy.Pod, _ string) error {
		pushes[pod.AdminPort]++
		return nil
	}
	check := func(config string, oldCount, newCount int) {
		t.Helper()
		c.aggregator.UpdateBase(config)
		if err := c.reconcileNode(t.Context(), "node1"); err != nil {
			t.Fatal(err)
		}
		if pushes[2019] != oldCount || pushes[2020] != newCount {
			t.Fatalf("pushes = %v, want %d old and %d new", pushes, oldCount, newCount)
		}
	}
	check("initial", 1, 1)
	check("initial", 1, 1)
	check("revoked", 2, 2)
	first.DeletionTimestamp = new(metav1.Now())
	if _, err := client.CoreV1().Pods(first.Namespace).Update(t.Context(), first, metav1.UpdateOptions{}); err != nil {
		t.Fatal(err)
	}
	check("draining", 2, 3)
}

func TestCompressedMirrorWaitsForLegacyRetirement(t *testing.T) {
	t.Parallel()
	client := fake.NewClientset()
	c := newTestController(t, client)
	pods := cache.NewIndexer(cache.MetaNamespaceKeyFunc, cache.Indexers{cache.NamespaceIndex: cache.MetaNamespaceIndexFunc})
	c.podLister = corev1listers.NewPodLister(pods).Pods(c.config.Namespace)
	old := startedPod(c.config.Namespace)
	node := &corev1.Node{Name: "node1", Spec: corev1.NodeSpec{Unschedulable: true}}
	orphan := &corev1.Pod{Name: "orphan", Namespace: old.Namespace, Labels: caddy.ManagedLabels("removed")}
	if err := errors.Join(c.nodes.GetStore().Add(node), pods.Add(old), pods.Add(orphan)); err != nil {
		t.Fatal(err)
	}
	c.pushFn = func(context.Context, caddy.Pod, string) error { return nil }
	check := func(compressed bool) {
		t.Helper()
		if err := c.reconcile(t.Context(), mirrorKey); err != nil {
			t.Fatal(err)
		}
		cm, err := client.CoreV1().ConfigMaps(c.config.Namespace).Get(t.Context(), "merged", metav1.GetOptions{})
		if err != nil {
			t.Fatal(err)
		}
		if (len(cm.BinaryData) > 0) != compressed || !compressed && cm.Data[caddy.CaddyfileKey] != "previous\n" {
			t.Fatal("boot config does not match the live generations")
		}
	}
	for _, value := range []string{"previous", strings.Repeat("x", corev1.MaxSecretSize)} {
		c.aggregator.UpdateBase(value)
		snapshot, _ := c.aggregator.CurrentMerged()
		if err := c.loadConfig(t.Context(), "node1", caddy.Pod{Overlap: true, AdminPort: 2020}, snapshot); err != nil {
			t.Fatal(err)
		}
		check(false)
	}
	retiring := old.DeepCopy()
	retiring.DeletionTimestamp = new(metav1.Now())
	if err := pods.Update(retiring); err != nil {
		t.Fatal(err)
	}
	check(true)
	c.config.Deploy.UseHostNetwork = true
	c.config.Deploy.CaddyImage = "caddy:legacy"
	installed := &appsv1.Deployment{Name: caddy.DeploymentName("node1"), Namespace: c.config.Namespace}
	installed.Spec.Template.Spec = corev1.PodSpec{HostNetwork: true, Containers: []corev1.Container{{Name: "caddy", Image: "caddy:streams", Env: []corev1.EnvVar{{Name: "CADDY_DRAIN_DIR", Value: "/run/caddy-drain"}}}}}
	next, blocker := nextRollout([]nodeRollout{c.nodeRollout(node, installed)}, "caddy:legacy")
	if next != nil || blocker == nil || c.blockerProblem(blocker, "caddy:legacy") == "" {
		t.Fatal("a compressed boot snapshot must hold the move to an image that cannot read it")
	}
}

func TestOverlapRetriesRejectedLoadUntilReady(t *testing.T) {
	t.Parallel()
	var loads atomic.Int32
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/adapt" {
			_, _ = io.WriteString(w, `{"result":{"admin":{"listen":":2019"}}}`)
			return
		}
		if loads.Add(1) != 2 {
			http.Error(w, "storage unavailable", http.StatusBadRequest)
		}
	}))
	defer server.Close()
	pod := startedPod("caddy-system")
	pod.Spec.HostNetwork = true
	pod.Spec.Containers = []corev1.Container{{Name: "caddy", Env: []corev1.EnvVar{{Name: "CADDY_DRAIN_DIR", Value: "/run/caddy-drain"}}}}
	client := fake.NewClientset(pod)
	c := newTestController(t, client)
	if err := c.nodes.GetStore().Add(&corev1.Node{Name: "node1"}); err != nil {
		t.Fatal(err)
	}
	admin := caddy.NewAdmin("", false)
	c.pushFn = func(ctx context.Context, target caddy.Pod, config string) error {
		target.IP = "127.0.0.1"
		target.AdminPort = int32(server.Listener.Addr().(*net.TCPAddr).Port)
		return admin.Load(ctx, target, config)
	}
	c.aggregator.UpdateBase("initial")
	c.queue.Add("node1")
	c.processNextItem(t.Context())
	if c.queue.NumRequeues("node1") != 1 {
		t.Fatal("successor was left unready without a retry")
	}
	if err := wait.PollUntilContextTimeout(t.Context(), time.Millisecond, time.Second, true, func(context.Context) (bool, error) {
		return c.queue.Len() > 0, nil
	}); err != nil {
		t.Fatal(err)
	}
	c.processNextItem(t.Context())
	if loads.Load() != 2 || c.queue.NumRequeues("node1") != 0 {
		t.Fatal("retry did not load the unchanged config")
	}
	pod.Status.Conditions = []corev1.PodCondition{{Type: corev1.PodReady, Status: corev1.ConditionTrue}}
	if _, err := client.CoreV1().Pods(pod.Namespace).UpdateStatus(t.Context(), pod, metav1.UpdateOptions{}); err != nil {
		t.Fatal(err)
	}
	c.aggregator.UpdateBase("changed")
	if err := c.reconcileNode(t.Context(), "node1"); err != nil || loads.Load() != 3 {
		t.Fatalf("rejection on a ready pod should wait for another change, got %d loads and %v", loads.Load(), err)
	}
}

func TestReconcileNodeTearsDownUnmanagedNode(t *testing.T) {
	t.Parallel()
	foreign := &corev1.Pod{Name: caddy.PrePullPodName("gone"), Namespace: "caddy-system", Labels: map[string]string{"owner": "someone-else"}}
	client := fake.NewClientset(&appsv1.Deployment{Name: "caddy-gone", Namespace: "caddy-system", Labels: caddy.ManagedLabels("gone")}, foreign)
	c := newTestController(t, client)
	if err := c.reconcileNode(t.Context(), "gone"); err != nil {
		t.Fatalf("reconcileNode: %v", err)
	}
	if _, err := client.AppsV1().Deployments("caddy-system").Get(t.Context(), "caddy-gone", metav1.GetOptions{}); !apierrors.IsNotFound(err) {
		t.Fatalf("expected deployment torn down, got %v", err)
	}
	if _, err := client.CoreV1().Pods("caddy-system").Get(t.Context(), foreign.Name, metav1.GetOptions{}); err != nil {
		t.Fatalf("teardown deleted a pod it does not own: %v", err)
	}
}

func TestRunWaitsForBaseAndPushesAllConfigFragments(t *testing.T) {
	t.Parallel()
	client := fake.NewClientset(
		&corev1.Node{Name: "node1"},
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
	if err := wait.PollUntilContextCancel(ctx, time.Millisecond, true, func(ctx context.Context) (bool, error) {
		_, err := client.AppsV1().Deployments("system").Get(ctx, "caddy-node1", metav1.GetOptions{})
		return err == nil, nil
	}); err != nil {
		t.Fatal("node was not deployed while the base ConfigMap was missing")
	}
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

func TestManagedResourceEventsEnqueueNode(t *testing.T) {
	t.Parallel()
	labels := caddy.ManagedLabels("node1")
	for _, object := range []runtime.Object{
		&corev1.Pod{Name: "caddy", Labels: labels},
		&corev1.Service{Name: "caddy", Labels: labels},
		&appsv1.Deployment{Name: "caddy", Labels: labels},
	} {
		t.Run(fmt.Sprintf("%T", object), func(t *testing.T) {
			t.Parallel()
			c := newTestController(t, nil)
			handler := c.managedObjectHandler()
			unlabeled := object.DeepCopyObject()
			unlabeled.(metav1.Object).SetLabels(nil)
			for _, event := range []func(){
				func() { handler.OnAdd(object, true) },
				func() { handler.OnUpdate(object, object) },
				func() { handler.OnUpdate(object, unlabeled) },
				func() { handler.OnDelete(object) },
				func() { handler.OnDelete(cache.DeletedFinalStateUnknown{Obj: object}) },
			} {
				event()
				if c.queue.Len() != 1 {
					t.Fatal("expected one managed node")
				}
				key, _ := c.queue.Get()
				c.queue.Done(key)
				if _, pending := c.pendingApply.LoadAndDelete(key); !pending || key != "node1" {
					t.Fatalf("event enqueued %q", key)
				}
			}
		})
	}
}

func TestBootSnapshotKeepsLoadedConfigAcrossWriteFailures(t *testing.T) {
	t.Parallel()
	client := fake.NewClientset(startedPod("caddy-system"))
	c := newTestController(t, client)
	if err := c.nodes.GetStore().Add(&corev1.Node{Name: "node1"}); err != nil {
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

func TestRolloutPrePullsEverywhereThenRollsOneNodeAtATime(t *testing.T) {
	t.Parallel()
	client := fake.NewClientset()
	c, err := NewController(client, Config{
		Namespace: "system", BaseConfigMapName: "base", BootConfigMapName: "merged",
		Deploy: caddy.DeployOptions{CaddyImage: "caddy:new", PrePullImage: true},
	})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(c.queue.ShutDown)
	nodes := c.nodes.GetStore()
	deployments := cache.NewIndexer(cache.MetaNamespaceKeyFunc, nil)
	pods := cache.NewIndexer(cache.MetaNamespaceKeyFunc, nil)
	c.deployLister = appsv1listers.NewDeploymentLister(deployments).Deployments("system")
	c.podLister = corev1listers.NewPodLister(pods).Pods("system")
	setAPIDeployment := func(node, image string, isAvailable bool) *appsv1.Deployment {
		t.Helper()
		opts := c.config.Deploy
		opts.CaddyImage = image
		deployment := &appsv1.Deployment{
			Name: caddy.DeploymentName(node), Namespace: "system", Generation: 2, Labels: caddy.ManagedLabels(node),
			Annotations: map[string]string{"ckic.cmld.ru/template-hash": caddy.TemplateHash(opts, node)},
		}
		deployment.Spec.Template.Spec.Containers = []corev1.Container{{Name: "sidecar", Image: "caddy:new"}, {Name: "caddy", Image: image}}
		deployment.Status = appsv1.DeploymentStatus{ObservedGeneration: 2, Replicas: 1, UpdatedReplicas: 1, AvailableReplicas: 1}
		if !isAvailable {
			deployment.Generation = 3
		}
		api := client.AppsV1().Deployments("system")
		_, err := api.Update(t.Context(), deployment.DeepCopy(), metav1.UpdateOptions{})
		if apierrors.IsNotFound(err) {
			_, err = api.Create(t.Context(), deployment.DeepCopy(), metav1.CreateOptions{})
		}
		if err != nil {
			t.Fatal(err)
		}
		return deployment
	}
	setDeployment := func(node, image string, isAvailable bool) {
		t.Helper()
		if err := deployments.Update(setAPIDeployment(node, image, isAvailable)); err != nil {
			t.Fatal(err)
		}
	}
	setNode := func(name string, isReady bool) {
		t.Helper()
		ready := corev1.NodeCondition{Type: corev1.NodeReady, Status: corev1.ConditionFalse}
		if isReady {
			ready.Status = corev1.ConditionTrue
		}
		if err := nodes.Update(&corev1.Node{Name: name, Status: corev1.NodeStatus{Conditions: []corev1.NodeCondition{ready}}}); err != nil {
			t.Fatal(err)
		}
	}
	syncPrePulls := func() {
		t.Helper()
		list, err := client.CoreV1().Pods("system").List(t.Context(), metav1.ListOptions{})
		if err != nil {
			t.Fatal(err)
		}
		for _, pod := range pods.List() {
			if err := pods.Delete(pod); err != nil {
				t.Fatal(err)
			}
		}
		for i := range list.Items {
			list.Items[i].Spec.Containers[0].Image = "mirror.example/caddy:pinned"
			list.Items[i].Status.Phase = corev1.PodSucceeded
			list.Items[i].Status.ContainerStatuses = []corev1.ContainerStatus{{
				Name: "prepull", ContainerID: "containerd://prepull",
				State: corev1.ContainerState{Terminated: &corev1.ContainerStateTerminated{}},
			}}
			if err := pods.Add(&list.Items[i]); err != nil {
				t.Fatal(err)
			}
		}
	}
	isHeld := func(name string) bool {
		t.Helper()
		node, err := c.nodeLister.Get(name)
		if err != nil {
			t.Fatal(err)
		}
		held, err := c.syncRollout(t.Context(), node)
		if err != nil {
			t.Fatal(err)
		}
		if !held {
			return false
		}
		fleet, err := c.listRollouts(t.Context())
		if err != nil {
			t.Fatal(err)
		}
		next, _ := nextRollout(fleet, c.config.Deploy.CaddyImage)
		return next == nil || next.name != name
	}
	for _, node := range []string{"a", "b", "c"} {
		setNode(node, node != "a")
		setDeployment(node, "caddy:old", node != "a")
	}
	if !isHeld("a") || !isHeld("b") || !isHeld("c") {
		t.Fatal("a node rolled out before every node pre-pulled the image")
	}
	syncPrePulls()
	if len(pods.List()) != 2 {
		t.Fatalf("pre-pull pods = %d, want one per pending node in service", len(pods.List()))
	}
	if !isHeld("a") {
		t.Fatal("a node that is not ready was rolled out")
	}
	if !isHeld("c") || isHeld("b") {
		t.Fatal("pending nodes in service must roll out one at a time in name order")
	}
	setAPIDeployment("b", "caddy:new", false)
	setNode("a", true)
	setDeployment("a", "caddy:old", true)
	isHeld("a")
	syncPrePulls()
	if !isHeld("a") {
		t.Fatal("a node returning to service rolled out while the cache still hid the rollout of b")
	}
	setDeployment("b", "caddy:new", false)
	if !isHeld("c") {
		t.Fatal("c rolled out while b was still rolling out")
	}
	if isHeld("b") {
		t.Fatal("a rolled out node must not be held")
	}
	syncPrePulls()
	if len(pods.List()) != 2 {
		t.Fatal("rolled out node kept its pre-pull pod")
	}
	setDeployment("b", "caddy:new", true)
	if !isHeld("c") || isHeld("a") {
		t.Fatal("a returned node must take its turn in name order")
	}
	setDeployment("a", "caddy:new", false)
	c.config.Deploy.CaddyImage = "caddy:newest"
	c.templateHashes.Clear()
	for range 2 {
		isHeld("a")
		isHeld("b")
		isHeld("c")
		syncPrePulls()
	}
	if !isHeld("b") || isHeld("a") {
		t.Fatal("a target change mid-rollout must finish the unavailable node before touching available ones")
	}
}

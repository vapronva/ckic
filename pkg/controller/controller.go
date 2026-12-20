package controller

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/rs/zerolog/log"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/validate/content"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/fields"
	"k8s.io/apimachinery/pkg/labels"
	"k8s.io/apimachinery/pkg/selection"
	appsinformers "k8s.io/client-go/informers/apps/v1"
	coreinformers "k8s.io/client-go/informers/core/v1"
	"k8s.io/client-go/kubernetes"
	appsv1listers "k8s.io/client-go/listers/apps/v1"
	corev1listers "k8s.io/client-go/listers/core/v1"
	"k8s.io/client-go/tools/cache"
	"k8s.io/client-go/util/workqueue"

	"git.horse/vapronva/ckic/pkg/aggregator"
	"git.horse/vapronva/ckic/pkg/caddy"
)

type Config struct {
	Deploy                  caddy.DeployOptions
	NodeLabel               string
	BaseConfigMapName       string
	BootConfigMapName       string
	Namespace               string
	ConfigResyncInterval    time.Duration
	ForceReload             bool
	ExternalEndpoints       map[string][]string
	ExternalEnable          bool
	ExternalLabel           string
	ExternalAllowNamespaces []string
	ExternalDenyNamespaces  []string
}

const (
	mirrorKey            = "mirror/publish"
	rolloutKey           = "rollout/next"
	workerCount          = 4
	reconcileTimeout     = 5 * time.Minute
	informerResync       = 10 * time.Minute
	rolloutPollInterval  = 5 * time.Second
	prePullRetryInterval = time.Minute
	namespaceField       = "metadata.namespace"
)

type pushTarget struct {
	node string
	port int32
}

type pushRecord struct {
	digest      string
	containerID string
}

type Controller struct {
	config         Config
	aggregator     *aggregator.Aggregator
	informers      []cache.SharedIndexInformer
	nodes          cache.SharedIndexInformer
	nodeLister     corev1listers.NodeLister
	deployLister   appsv1listers.DeploymentNamespaceLister
	podLister      corev1listers.PodNamespaceLister
	cacheSyncs     []cache.DoneChecker
	synced         atomic.Bool
	queue          workqueue.TypedRateLimitingInterface[string]
	pendingApply   sync.Map
	templateHashes sync.Map
	pushState      sync.Map
	pushFn         func(ctx context.Context, pod caddy.Pod, caddyfile string) error
}

func NewController(clientset kubernetes.Interface, config Config) (*Controller, error) {
	config, selector, err := validateConfig(config)
	if err != nil {
		return nil, err
	}
	warnAboutExposure(config, selector)
	config.Deploy.Clientset = clientset
	config.Deploy.Namespace = config.Namespace
	config.Deploy.BootConfigMapName = config.BootConfigMapName
	admin := caddy.NewAdmin(config.Deploy.CaddyAdminOriginKey, config.ForceReload)
	c := &Controller{
		config: config,
		queue:  workqueue.NewTypedRateLimitingQueue(workqueue.DefaultTypedControllerRateLimiter[string]()),
		pushFn: admin.Load,
	}
	c.aggregator = aggregator.New(clientset, config.Namespace, config.BootConfigMapName, admin, c.enqueueManagedNodes)
	if err := c.setupInformers(clientset, selector.String()); err != nil {
		c.queue.ShutDown()
		return nil, err
	}
	return c, nil
}

func validateConfig(config Config) (Config, labels.Selector, error) {
	selector, err := labels.Parse(config.NodeLabel)
	if err != nil {
		return config, nil, fmt.Errorf("invalid node label selector %q: %w", config.NodeLabel, err)
	}
	if config.ConfigResyncInterval < 0 {
		return config, nil, errors.New("config resync interval cannot be negative")
	}
	if err := config.Deploy.Validate(); err != nil {
		return config, nil, err
	}
	if config.ExternalEnable {
		externalSelector, err := labels.Parse(config.ExternalLabel)
		if err != nil {
			return config, nil, fmt.Errorf("invalid external label selector %q: %w", config.ExternalLabel, err)
		}
		if externalSelector.Empty() {
			return config, nil, errors.New("external label selector must not be empty")
		}
		config.ExternalLabel = externalSelector.String()
		for _, namespace := range slices.Concat(config.ExternalAllowNamespaces, config.ExternalDenyNamespaces) {
			if err := caddy.ValidateName("external namespace", namespace, content.IsDNS1123Label); err != nil {
				return config, nil, err
			}
		}
		if len(externalNamespaces(config)) == 0 {
			return config, nil, errors.New("every allowed external namespace is denied or is the manager namespace")
		}
	}
	if err := errors.Join(
		caddy.ValidateName("namespace", config.Namespace, content.IsDNS1123Label),
		caddy.ValidateName("base ConfigMap name", config.BaseConfigMapName, content.IsDNS1123Subdomain),
		caddy.ValidateName("boot ConfigMap name", config.BootConfigMapName, content.IsDNS1123Subdomain),
	); err != nil {
		return config, nil, err
	}
	if config.BootConfigMapName == config.BaseConfigMapName {
		return config, nil, errors.New("external aggregated config name must differ from the base config-map name")
	}
	return config, selector, nil
}

func warnAboutExposure(config Config, selector labels.Selector) {
	if !config.Deploy.UseHostNetwork && config.Deploy.CaddyAdminOriginKey == "" {
		log.Warn().Msg("The Caddy admin API on :2019 has no origin key; only a NetworkPolicy keeps other pods from replacing its configuration")
	}
	if canNodeSelfEnroll(selector) {
		log.Warn().Str("selector", selector.String()).
			Msg("Kubelets can set this node selector's labels on their own Node; select on a node-restriction.kubernetes.io label so a compromised node cannot enroll itself")
	}
}

func canNodeSelfEnroll(selector labels.Selector) bool {
	requirements, _ := selector.Requirements()
	if len(requirements) == 0 {
		return false
	}
	for _, requirement := range requirements {
		switch requirement.Operator() {
		case selection.NotEquals, selection.NotIn, selection.DoesNotExist:
			continue
		}
		if isNodeRestrictionLabel(requirement.Key()) {
			return false
		}
	}
	return true
}

func isNodeRestrictionLabel(key string) bool {
	domain, _, hasDomain := strings.Cut(key, "/")
	return hasDomain && (domain == corev1.LabelNamespaceNodeRestriction || strings.HasSuffix(domain, "."+corev1.LabelNamespaceNodeRestriction))
}

func externalNamespaces(config Config) []string {
	if len(config.ExternalAllowNamespaces) == 0 {
		return []string{metav1.NamespaceAll}
	}
	var namespaces []string
	for _, namespace := range config.ExternalAllowNamespaces {
		isExcluded := namespace == config.Namespace || slices.Contains(config.ExternalDenyNamespaces, namespace)
		if !isExcluded && !slices.Contains(namespaces, namespace) {
			namespaces = append(namespaces, namespace)
		}
	}
	return namespaces
}

func externalFieldSelector(config Config) string {
	excluded := []fields.Selector{fields.OneTermNotEqualSelector(namespaceField, config.Namespace)}
	for _, namespace := range config.ExternalDenyNamespaces {
		excluded = append(excluded, fields.OneTermNotEqualSelector(namespaceField, namespace))
	}
	return fields.AndSelectors(excluded...).String()
}

func (c *Controller) setupInformers(client kubernetes.Interface, selector string) error {
	ns := c.config.Namespace
	c.nodes = coreinformers.NewFilteredNodeInformer(client, informerResync, nil, func(opts *metav1.ListOptions) {
		opts.LabelSelector = selector
	})
	deployments := appsinformers.NewDeploymentInformer(client, ns, informerResync, nil)
	pods := coreinformers.NewPodInformer(client, ns, informerResync, cache.Indexers{cache.NamespaceIndex: cache.MetaNamespaceIndexFunc})
	c.nodeLister = corev1listers.NewNodeLister(c.nodes.GetIndexer())
	c.deployLister = appsv1listers.NewDeploymentLister(deployments.GetIndexer()).Deployments(ns)
	c.podLister = corev1listers.NewPodLister(pods.GetIndexer()).Pods(ns)
	managed := c.managedObjectHandler()
	configs := c.configMapHandler()
	err := errors.Join(
		c.register(c.nodes, managed),
		c.register(coreinformers.NewConfigMapInformer(client, ns, informerResync, nil), configs),
		c.register(deployments, managed),
		c.register(pods, managed),
		c.register(coreinformers.NewServiceInformer(client, ns, informerResync, nil), managed),
	)
	if err != nil || !c.config.ExternalEnable {
		return err
	}
	fieldSelector := externalFieldSelector(c.config)
	for _, namespace := range externalNamespaces(c.config) {
		informer := coreinformers.NewFilteredConfigMapInformer(client, namespace, informerResync, nil, func(opts *metav1.ListOptions) {
			opts.LabelSelector = c.config.ExternalLabel
			opts.FieldSelector = fieldSelector
		})
		if err := errors.Join(informer.SetTransform(keepCaddyfile), c.register(informer, configs)); err != nil {
			return err
		}
	}
	return nil
}

func keepCaddyfile(obj any) (any, error) {
	cm, ok := obj.(*corev1.ConfigMap)
	if !ok {
		return obj, nil
	}
	kept := &corev1.ConfigMap{Name: cm.Name, Namespace: cm.Namespace, UID: cm.UID, ResourceVersion: cm.ResourceVersion}
	if fragment, exists := cm.Data[caddy.CaddyfileKey]; exists {
		kept.Data = map[string]string{caddy.CaddyfileKey: fragment}
	}
	return kept, nil
}

func (c *Controller) register(informer cache.SharedIndexInformer, handler cache.ResourceEventHandler) error {
	registration, err := informer.AddEventHandler(handler)
	if err != nil {
		return err
	}
	c.informers = append(c.informers, informer)
	c.cacheSyncs = append(c.cacheSyncs, registration.HasSyncedChecker())
	return nil
}

func (c *Controller) enqueueApply(name string) {
	if name == "" {
		return
	}
	c.pendingApply.Store(name, struct{}{})
	c.queue.Add(name)
	if c.aggregator.PendingCompression() {
		c.queue.Add(mirrorKey)
	}
}

func (c *Controller) configMapHandler() cache.ResourceEventHandler {
	handle := func(obj any) {
		cm, ok := obj.(*corev1.ConfigMap)
		if !ok {
			return
		}
		switch {
		case cm.Namespace != c.config.Namespace:
			c.aggregator.SetExternal(cm.Namespace+"/"+cm.Name, cm.Data[caddy.CaddyfileKey])
		case cm.Name == c.config.BootConfigMapName:
			if !c.aggregator.IsMirrorCurrent(cm) {
				c.queue.Add(mirrorKey)
			}
		case cm.Name == c.config.BaseConfigMapName:
			data, exists := cm.Data[caddy.CaddyfileKey]
			if !exists {
				log.Warn().Str("configmap", cm.Name).Msg("Base ConfigMap has no Caddyfile; ignoring update")
				return
			}
			c.aggregator.UpdateBase(data)
		}
	}
	return cache.ResourceEventHandlerFuncs{
		AddFunc:    handle,
		UpdateFunc: func(_, newObj any) { handle(newObj) },
		DeleteFunc: func(obj any) {
			name, err := cache.DeletionHandlingObjectToName(obj)
			if err != nil {
				return
			}
			switch {
			case name.Namespace != c.config.Namespace:
				c.aggregator.RemoveExternal(name.String())
			case name.Name == c.config.BaseConfigMapName:
				log.Warn().Str("configmap", name.Name).Msg("Base ConfigMap deleted; keeping last known configuration")
			case name.Name == c.config.BootConfigMapName:
				c.queue.Add(mirrorKey)
			}
		},
	}
}

func (c *Controller) managedObjectHandler() cache.ResourceEventHandler {
	owner := func(obj any) string {
		if deleted, ok := obj.(cache.DeletedFinalStateUnknown); ok {
			if deleted.Obj == nil && !strings.Contains(deleted.Key, "/") {
				return deleted.Key
			}
			obj = deleted.Obj
		}
		switch object := obj.(type) {
		case *corev1.Node:
			return object.Name
		case metav1.Object:
			return caddy.ManagedNodeName(object)
		}
		return ""
	}
	enqueue := func(obj any) { c.enqueueApply(owner(obj)) }
	return cache.ResourceEventHandlerFuncs{
		AddFunc: enqueue,
		UpdateFunc: func(old, obj any) {
			previous, current := owner(old), owner(obj)
			if previous != current {
				c.enqueueApply(previous)
			}
			c.enqueueApply(current)
		},
		DeleteFunc: enqueue,
	}
}

func (c *Controller) Run(ctx context.Context) error {
	defer c.queue.ShutDown()
	logger := log.With().Str("component", "controller").Logger()
	if err := c.aggregator.InitializeMirror(ctx); err != nil {
		return err
	}
	stopCh := ctx.Done()
	for _, informer := range c.informers {
		go informer.RunWithContext(ctx)
	}
	logger.Info().Msg("Waiting for informer caches to sync")
	if !cache.WaitFor(ctx, "", c.cacheSyncs...) {
		return fmt.Errorf("shutting down before informer caches synced: %w", ctx.Err())
	}
	c.synced.Store(true)
	logger.Info().Msg("Caches synced; starting reconcile workers")
	var wg sync.WaitGroup
	for range workerCount {
		wg.Go(func() {
			for c.processNextItem(ctx) {
			}
		})
	}
	if c.config.ConfigResyncInterval > 0 {
		logger.Info().Dur("interval", c.config.ConfigResyncInterval).Msg("Periodic config re-push enabled")
		wg.Go(func() { c.runConfigResync(stopCh) })
	}
	<-stopCh
	logger.Info().Msg("Controller shutting down; waiting for workers")
	c.queue.ShutDown()
	wg.Wait()
	logger.Info().Msg("Controller stopped")
	return nil
}

func (c *Controller) runConfigResync(stopCh <-chan struct{}) {
	ticker := time.NewTicker(c.config.ConfigResyncInterval)
	defer ticker.Stop()
	for {
		select {
		case <-stopCh:
			return
		case <-ticker.C:
			c.forceConfigResync()
		}
	}
}

func (c *Controller) enqueueManagedNodes() {
	if !c.synced.Load() {
		return
	}
	for _, name := range c.nodes.GetStore().ListKeys() {
		c.queue.Add(name)
	}
}

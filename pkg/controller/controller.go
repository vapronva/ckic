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
	coreinformers "k8s.io/client-go/informers/core/v1"
	"k8s.io/client-go/kubernetes"
	corev1listers "k8s.io/client-go/listers/core/v1"
	"k8s.io/client-go/tools/cache"
	"k8s.io/client-go/util/workqueue"

	"git.horse/vapronva/ckic/pkg/aggregator"
	"git.horse/vapronva/ckic/pkg/caddy"
)

type Config struct {
	CaddyAdminOriginKey     string
	BaseConfigMapName       string
	BootConfigMapName       string
	Namespace               string
	ConfigResyncInterval    time.Duration
	ForceReload             bool
	ExternalEnable          bool
	ExternalLabel           string
	ExternalAllowNamespaces []string
	ExternalDenyNamespaces  []string
}

const (
	mirrorKey        = "mirror/publish"
	workerCount      = 4
	reconcileTimeout = time.Minute
	informerResync   = 10 * time.Minute
	namespaceField   = "metadata.namespace"
)

type pushRecord struct {
	digest      string
	containerID string
	generations int
}

type Controller struct {
	config     Config
	client     kubernetes.Interface
	aggregator *aggregator.Aggregator
	informers  []cache.SharedIndexInformer
	pods       cache.SharedIndexInformer
	podLister  corev1listers.PodNamespaceLister
	cacheSyncs []cache.DoneChecker
	synced     atomic.Bool
	queue      workqueue.TypedRateLimitingInterface[string]
	pushState  sync.Map
	uncertain  atomic.Bool
	pushFn     func(ctx context.Context, pod caddy.Pod, caddyfile string) error
}

func NewController(client kubernetes.Interface, config Config) (*Controller, error) {
	config, err := validateConfig(config)
	if err != nil {
		return nil, err
	}
	if config.CaddyAdminOriginKey == "" {
		log.Warn().Msg("The Caddy admin API on :2019 has no origin key; only a NetworkPolicy keeps other pods from replacing its configuration")
	}
	admin := caddy.NewAdmin(config.CaddyAdminOriginKey, config.ForceReload)
	c := &Controller{
		config: config,
		client: client,
		queue:  workqueue.NewTypedRateLimitingQueue(workqueue.NewTypedItemExponentialFailureRateLimiter[string](5*time.Millisecond, 2*time.Second)),
		pushFn: admin.Load,
	}
	c.aggregator = aggregator.New(client, config.Namespace, config.BootConfigMapName, admin.BootstrapCaddyfile(), c.enqueueNodes)
	if err := c.setupInformers(client); err != nil {
		c.queue.ShutDown()
		return nil, err
	}
	return c, nil
}

func validateConfig(config Config) (Config, error) {
	if config.ConfigResyncInterval < 0 {
		return config, errors.New("config resync interval cannot be negative")
	}
	if config.CaddyAdminOriginKey != "" {
		if errs := content.IsDNS1123Subdomain(strings.ToLower(config.CaddyAdminOriginKey)); len(errs) > 0 {
			return config, fmt.Errorf("invalid admin origin key: %s", strings.Join(errs, "; "))
		}
	}
	if config.ExternalEnable {
		externalSelector, err := labels.Parse(config.ExternalLabel)
		if err != nil {
			return config, fmt.Errorf("invalid external label selector %q: %w", config.ExternalLabel, err)
		}
		if externalSelector.Empty() {
			return config, errors.New("external label selector must not be empty")
		}
		config.ExternalLabel = externalSelector.String()
		for _, namespace := range slices.Concat(config.ExternalAllowNamespaces, config.ExternalDenyNamespaces) {
			if err := caddy.ValidateName("external namespace", namespace, content.IsDNS1123Label); err != nil {
				return config, err
			}
		}
		if len(externalNamespaces(config)) == 0 {
			return config, errors.New("every allowed external namespace is denied or is the manager namespace")
		}
	}
	if err := errors.Join(
		caddy.ValidateName("namespace", config.Namespace, content.IsDNS1123Label),
		caddy.ValidateName("base ConfigMap name", config.BaseConfigMapName, content.IsDNS1123Subdomain),
		caddy.ValidateName("boot ConfigMap name", config.BootConfigMapName, content.IsDNS1123Subdomain),
	); err != nil {
		return config, err
	}
	if config.BootConfigMapName == config.BaseConfigMapName {
		return config, errors.New("external aggregated config name must differ from the base config-map name")
	}
	return config, nil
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

func (c *Controller) setupInformers(client kubernetes.Interface) error {
	ns := c.config.Namespace
	c.pods = coreinformers.NewFilteredPodInformer(client, ns, informerResync, cache.Indexers{cache.NamespaceIndex: cache.MetaNamespaceIndexFunc}, func(opts *metav1.ListOptions) {
		opts.LabelSelector = caddy.ManagedLabel
	})
	c.podLister = corev1listers.NewPodLister(c.pods.GetIndexer()).Pods(ns)
	configs := c.configMapHandler()
	err := errors.Join(
		c.register(c.pods, c.podHandler()),
		c.register(coreinformers.NewConfigMapInformer(client, ns, informerResync, nil), configs),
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

func (c *Controller) podHandler() cache.ResourceEventHandler {
	enqueue := func(obj any) {
		if deleted, ok := obj.(cache.DeletedFinalStateUnknown); ok {
			obj = deleted.Obj
		}
		if pod, ok := obj.(*corev1.Pod); ok && pod.Spec.NodeName != "" {
			c.queue.Add(pod.Spec.NodeName)
		}
	}
	return cache.ResourceEventHandlerFuncs{AddFunc: enqueue, UpdateFunc: func(_, obj any) { enqueue(obj) }, DeleteFunc: enqueue}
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
	wg.Go(func() { c.retireDeployments(ctx) })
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

func (c *Controller) enqueueNodes() {
	if !c.synced.Load() {
		return
	}
	pods, err := c.podLister.List(labels.Everything())
	if err != nil {
		return
	}
	for _, pod := range pods {
		if pod.Spec.NodeName != "" {
			c.queue.Add(pod.Spec.NodeName)
		}
	}
}

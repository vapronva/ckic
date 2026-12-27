package main

import (
	"cmp"
	"context"
	"crypto/sha256"
	"errors"
	"fmt"
	"maps"
	"os"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/rs/zerolog/log"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/fields"
	"k8s.io/apimachinery/pkg/labels"
	coreinformers "k8s.io/client-go/informers/core/v1"
	"k8s.io/client-go/kubernetes"
	"k8s.io/client-go/rest"
	"k8s.io/client-go/tools/cache"
)

const (
	base          = ""
	namespaceFile = "/var/run/secrets/kubernetes.io/serviceaccount/namespace"
	eventTimeout  = 10 * time.Second
	eventLength   = 1000
	refusedFor    = time.Minute
)

type fragment struct {
	Caddyfile string
	Created   int64
}

type fragments map[string]fragment

func (f fragments) String() string {
	var merged strings.Builder
	for _, name := range slices.Sorted(maps.Keys(f)) {
		merged.WriteString(f[name].Caddyfile + "\n")
	}
	return merged.String()
}

func (f fragments) older(a, b string) int {
	return cmp.Or(cmp.Compare(f[a].Created, f[b].Created), cmp.Compare(a, b))
}

type source struct {
	configMap, label string
	allow, deny      []string
}

type collector struct {
	sync.Mutex
	fragments
	base    string
	client  kubernetes.Interface
	objects map[string]corev1.ObjectReference
	synced  bool
	changed chan fragments
}

func (s source) check() error {
	selector, err := labels.Parse(s.label)
	if err != nil {
		return fmt.Errorf("--label: %w", err)
	}
	if selector.Empty() {
		return errors.New("--label must not be empty")
	}
	if len(s.namespaces()) == 0 {
		return errors.New("--deny-namespaces names every namespace of --allow-namespaces")
	}
	return nil
}

func (s source) watch() (*collector, error) {
	namespace, err := os.ReadFile(namespaceFile)
	if err != nil {
		return nil, err
	}
	config, err := rest.InClusterConfig()
	if err != nil {
		return nil, err
	}
	client, err := kubernetes.NewForConfig(config)
	if err != nil {
		return nil, err
	}
	return s.collect(context.Background(), client, string(namespace))
}

func (s source) collect(ctx context.Context, client kubernetes.Interface, namespace string) (*collector, error) {
	c := &collector{client: client, base: namespace + "/" + s.configMap, fragments: fragments{}, objects: map[string]corev1.ObjectReference{}, changed: make(chan fragments, 1)}
	var denied []fields.Selector
	for _, name := range s.deny {
		denied = append(denied, fields.OneTermNotEqualSelector("metadata.namespace", name))
	}
	var lists sync.WaitGroup
	for i, name := range append([]string{namespace}, s.namespaces()...) {
		informer := coreinformers.NewFilteredConfigMapInformer(client, name, 0, nil, func(o *metav1.ListOptions) {
			if i == 0 {
				o.FieldSelector = fields.OneTermEqualSelector(metav1.ObjectNameField, s.configMap).String()
				return
			}
			o.LabelSelector, o.FieldSelector = s.label, fields.AndSelectors(denied...).String()
		})
		handled, err := informer.AddEventHandler(cache.ResourceEventHandlerFuncs{
			AddFunc:    c.set,
			UpdateFunc: func(_, obj any) { c.set(obj) },
			DeleteFunc: c.remove,
		})
		if err != nil {
			return nil, err
		}
		readable, skip := context.WithCancel(ctx)
		if err := informer.SetWatchErrorHandlerWithContext(skipRefused(name, skip)); err != nil {
			return nil, err
		}
		lists.Go(func() {
			if !cache.WaitFor(readable, "", handled.HasSyncedChecker()) {
				log.Error().Str("namespace", name).Msg("Going on without this namespace, because its ConfigMaps may not be read")
			}
		})
		go informer.RunWithContext(ctx)
	}
	go func() {
		lists.Wait()
		c.update(func() { c.synced = true })
	}()
	return c, nil
}

func skipRefused(namespace string, skip func()) cache.WatchErrorHandlerWithContext {
	var since time.Time
	return func(ctx context.Context, r *cache.Reflector, err error) {
		cache.DefaultWatchErrorHandler(ctx, r, err)
		if namespace == metav1.NamespaceAll || !apierrors.IsForbidden(err) {
			since = time.Time{}
			return
		}
		if since.IsZero() {
			since = time.Now()
		}
		if time.Since(since) > refusedFor {
			skip()
		}
	}
}

func (s source) namespaces() []string {
	if len(s.allow) == 0 {
		return []string{metav1.NamespaceAll}
	}
	return slices.DeleteFunc(slices.Clone(s.allow), func(name string) bool { return slices.Contains(s.deny, name) })
}

func (c *collector) set(obj any) {
	cm := obj.(*corev1.ConfigMap)
	name, content := cm.Namespace+"/"+cm.Name, fragment{strings.TrimSpace(cm.Data["Caddyfile"]), cm.CreationTimestamp.Unix()}
	if name == c.base {
		name, content.Created = base, 0
	}
	if name == base && content.Caddyfile == "" {
		log.Warn().Str("configmap", c.base).Msg("The base ConfigMap has no Caddyfile; going on with the last one")
		return
	}
	c.update(func() {
		c.fragments[name] = content
		c.objects[name] = corev1.ObjectReference{APIVersion: "v1", Kind: "ConfigMap", Namespace: cm.Namespace, Name: cm.Name, UID: cm.UID}
	})
}

func (c *collector) remove(obj any) {
	name, err := cache.DeletionHandlingObjectToName(obj)
	if err != nil {
		return
	}
	if name.String() == c.base {
		log.Warn().Str("configmap", c.base).Msg("The base ConfigMap is gone; going on with the last one")
		return
	}
	c.update(func() {
		delete(c.fragments, name.String())
		delete(c.objects, name.String())
	})
}

func (c *collector) update(change func()) {
	c.Lock()
	defer c.Unlock()
	change()
	if !c.synced || c.fragments[base].Caddyfile == "" {
		return
	}
	select {
	case <-c.changed:
	default:
	}
	c.changed <- maps.Clone(c.fragments)
}

func (c *collector) report(name, fragment string, rejected error) {
	c.Lock()
	object, known := c.objects[name]
	c.Unlock()
	if !known {
		return
	}
	ctx, cancel := context.WithTimeout(context.Background(), eventTimeout)
	defer cancel()
	now := metav1.Now()
	message := "Caddy rejected this change, so it is not in use: " + rejected.Error()
	_, err := c.client.CoreV1().Events(object.Namespace).Create(ctx, &corev1.Event{
		Name:           fmt.Sprintf("ckic-%x", sha256.Sum224([]byte(name+string(object.UID)+fragment+rejected.Error()))),
		InvolvedObject: object, Type: corev1.EventTypeWarning, Reason: "Rejected", Message: message[:min(len(message), eventLength)],
		Source: corev1.EventSource{Component: "ckic", Host: os.Getenv("CKIC_NODE_NAME")}, FirstTimestamp: now, LastTimestamp: now, Count: 1,
	}, metav1.CreateOptions{})
	if err != nil && !apierrors.IsAlreadyExists(err) {
		log.Warn().Err(err).Str("configmap", object.Namespace+"/"+object.Name).Msg("Reporting a rejected configuration as an Event")
	}
}

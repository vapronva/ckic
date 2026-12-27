package main

import (
	"errors"
	"testing"
	"testing/synctest"
	"time"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	utilruntime "k8s.io/apimachinery/pkg/util/runtime"
	"k8s.io/apimachinery/pkg/watch"
	"k8s.io/client-go/kubernetes/fake"
	clienttesting "k8s.io/client-go/testing"
)

func configMap(namespace, name, caddyfile string) *corev1.ConfigMap {
	return &corev1.ConfigMap{Namespace: namespace, Name: name, UID: "1", Labels: map[string]string{"merge": "yes"}, Data: map[string]string{"Caddyfile": caddyfile}}
}

func TestUnusableSelections(t *testing.T) {
	for name, from := range map[string]source{
		"no selector":            {label: "a b"},
		"selects everything":     {label: " "},
		"every namespace denied": {label: "merge=yes", allow: []string{"web"}, deny: []string{"web"}},
	} {
		if from.check() == nil {
			t.Errorf("%s: accepted", name)
		}
	}
}

func TestNoConfigurationBeforeAllListsAreComplete(t *testing.T) {
	c := &collector{base: "caddy/base", fragments: fragments{}, objects: map[string]corev1.ObjectReference{}, changed: make(chan fragments, 1)}
	c.set(configMap("caddy", "base", "{ base }"))
	c.set(configMap("web", "b", "b"))
	if len(c.changed) > 0 {
		t.Errorf("configuration %q before every list was complete", (<-c.changed).String())
	}
	c.update(func() { c.synced = true })
	if got := (<-c.changed).String(); got != "{ base }\nb\n" {
		t.Errorf("merged %q", got)
	}
}

func TestARefusedNamespaceIsLeftOutAfterAMinute(t *testing.T) {
	utilruntime.ErrorHandlers = nil
	for name, tt := range map[string]struct {
		allow   []string
		refused string
		want    string
	}{
		"one of the allowed": {[]string{"web", "gone"}, "gone", "{ base }\nb\n"},
		"the whole cluster":  {nil, metav1.NamespaceAll, ""},
	} {
		t.Run(name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				client := fake.NewClientset(configMap("caddy", "base", "{ base }"), configMap("web", "b", "b"))
				started := time.Now()
				answer := func(action clienttesting.Action) (bool, error) {
					if time.Since(started) < 2*refusedFor {
						return action.GetNamespace() == tt.refused, apierrors.NewServiceUnavailable("")
					}
					return action.GetNamespace() == tt.refused, apierrors.NewForbidden(corev1.Resource("configmaps"), "", nil)
				}
				client.PrependReactor("list", "configmaps", func(action clienttesting.Action) (bool, runtime.Object, error) {
					refused, err := answer(action)
					return refused, nil, err
				})
				client.PrependWatchReactor("configmaps", func(action clienttesting.Action) (bool, watch.Interface, error) {
					refused, err := answer(action)
					return refused, nil, err
				})
				c, err := source{configMap: "base", label: "merge=yes", allow: tt.allow}.collect(t.Context(), client, "caddy")
				if err != nil {
					t.Fatal(err)
				}
				time.Sleep(3*refusedFor - time.Second)
				if len(c.changed) > 0 {
					t.Error("configuration before the namespace was refused for a minute")
				}
				time.Sleep(3 * refusedFor)
				synctest.Wait()
				got := ""
				if len(c.changed) > 0 {
					got = (<-c.changed).String()
				}
				if got != tt.want {
					t.Errorf("merged %q, want %q", got, tt.want)
				}
			})
		})
	}
}

func TestMergedConfiguration(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		client := fake.NewClientset(configMap("caddy", "base", "{ base }"), configMap("web", "b", "b"), configMap("shop", "a", " a\n"), configMap("secret", "denied", "denied"), configMap("other", "unlisted", "unlisted"))
		from := source{configMap: "base", label: "merge=yes", allow: []string{"web", "shop", "secret"}, deny: []string{"secret"}}
		c, err := from.collect(t.Context(), client, "caddy")
		if err != nil {
			t.Fatal(err)
		}
		expect := func(want string) {
			t.Helper()
			synctest.Wait()
			select {
			case got := <-c.changed:
				if got.String() != want {
					t.Errorf("merged %q, want %q", got.String(), want)
				}
			default:
				if want != "" {
					t.Errorf("no configuration, want %q", want)
				}
			}
		}
		expect("{ base }\na\nb\n")
		if err := client.CoreV1().ConfigMaps("web").Delete(t.Context(), "b", metav1.DeleteOptions{}); err != nil {
			t.Fatal(err)
		}
		expect("{ base }\na\n")
		if err := client.CoreV1().ConfigMaps("caddy").Delete(t.Context(), "base", metav1.DeleteOptions{}); err != nil {
			t.Fatal(err)
		}
		expect("")
		for _, changed := range []*corev1.ConfigMap{configMap("caddy", "base", " "), configMap("web", "c", "c")} {
			if _, err := client.CoreV1().ConfigMaps(changed.Namespace).Create(t.Context(), changed, metav1.CreateOptions{}); err != nil {
				t.Fatal(err)
			}
		}
		expect("{ base }\na\nc\n")
		for range 2 {
			c.report("shop/a", "a", errors.New("unknown directive"))
		}
		events, err := client.CoreV1().Events("shop").List(t.Context(), metav1.ListOptions{})
		if err != nil || len(events.Items) != 1 || events.Items[0].InvolvedObject.Name != "a" {
			t.Errorf("events %v, %v, want one about shop/a", events, err)
		}
	})
}

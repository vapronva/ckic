package aggregator_test

import (
	"bytes"
	"compress/gzip"
	"io"
	"strings"
	"sync/atomic"
	"testing"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/kubernetes/fake"

	"git.horse/vapronva/ckic/pkg/aggregator"
	"git.horse/vapronva/ckic/pkg/caddy"
)

func TestCurrentMergedSortsExternalsAfterBase(t *testing.T) {
	t.Parallel()
	agg := aggregator.New(nil, "caddy-system", "", caddy.NewAdmin("", false), nil)
	if _, isLoadable := agg.CurrentMerged(); isLoadable {
		t.Fatal("missing base was accepted")
	}
	agg.UpdateBase(":80 {\n  respond \"base\"\n}")
	agg.SetExternal("team-b/cm", "b.example.com {\n  respond \"b\"\n}")
	agg.SetExternal("team-a/cm", "a.example.com {\n  respond \"a\"\n}")
	agg.SetExternal("team-c/cm", "   ")
	snapshot, isLoadable := agg.CurrentMerged()
	if !isLoadable {
		t.Fatal("merged config is not loadable")
	}
	merged := snapshot.Caddyfile
	if !strings.HasPrefix(merged, ":80 {\n  respond \"base\"\n}\n") {
		t.Fatalf("base not followed by newline:\n%s", merged)
	}
	aIdx := strings.Index(merged, "# ---- Begin external from team-a/cm ----")
	bIdx := strings.Index(merged, "# ---- Begin external from team-b/cm ----")
	if aIdx == -1 || bIdx == -1 || aIdx > bIdx {
		t.Fatalf("externals missing or unsorted:\n%s", merged)
	}
	if strings.Contains(merged, "team-c/cm") {
		t.Fatalf("whitespace-only fragment was included:\n%s", merged)
	}
}

func TestBootMirrorKeepsAcceptedSnapshot(t *testing.T) {
	t.Parallel()
	client := fake.NewClientset()
	const bootstrap = "{\n\tadmin :2019\n}\n"
	agg := aggregator.New(client, "system", "accepted", caddy.NewAdmin("", false), nil)
	if err := agg.InitializeMirror(t.Context()); err != nil {
		t.Fatal(err)
	}
	checkMirror := func(want string) {
		t.Helper()
		mirror, err := client.CoreV1().ConfigMaps("system").Get(t.Context(), "accepted", metav1.GetOptions{})
		if err != nil {
			t.Fatal(err)
		}
		if got := mirror.Data[caddy.CaddyfileKey]; got != want {
			t.Fatalf("boot snapshot = %q, want %q", got, want)
		}
	}
	updateBase := func(base string) aggregator.Snapshot {
		t.Helper()
		agg.UpdateBase(base)
		snapshot, isLoadable := agg.CurrentMerged()
		if !isLoadable {
			t.Fatal("merged config is not loadable")
		}
		return snapshot
	}
	publish := func() {
		t.Helper()
		if err := agg.PublishMirror(t.Context(), true); err != nil {
			t.Fatal(err)
		}
	}
	checkMirror(bootstrap)
	candidate := updateBase("candidate\n")
	publish()
	checkMirror(bootstrap)
	if !agg.RecordLoad(candidate) {
		t.Fatal("first loaded snapshot was not accepted")
	}
	publish()
	checkMirror("candidate\n")
	if agg.RecordLoad(candidate) {
		t.Fatal("unchanged accepted snapshot was accepted again")
	}
	newer := updateBase("newer\n")
	updateBase("rejected-by-caddy\n")
	agg.RecordLoad(newer)
	if agg.RecordLoad(candidate) {
		t.Fatal("older snapshot replaced a newer accepted one")
	}
	publish()
	checkMirror("newer\n")
	restarted := aggregator.New(client, "system", "accepted", caddy.NewAdmin("", false), nil)
	if err := restarted.InitializeMirror(t.Context()); err != nil {
		t.Fatal(err)
	}
	restarted.UpdateBase("invalid\n")
	if err := restarted.PublishMirror(t.Context(), true); err != nil {
		t.Fatal(err)
	}
	checkMirror("newer\n")
	if err := client.CoreV1().ConfigMaps("system").Delete(t.Context(), "accepted", metav1.DeleteOptions{}); err != nil {
		t.Fatal(err)
	}
	if err := restarted.PublishMirror(t.Context(), true); err != nil {
		t.Fatal(err)
	}
	checkMirror("newer\n")
	mirror, err := client.CoreV1().ConfigMaps("system").Get(t.Context(), "accepted", metav1.GetOptions{})
	if err != nil {
		t.Fatal(err)
	}
	mirror.Data[caddy.CaddyfileKey] = "edited\n"
	if _, err := client.CoreV1().ConfigMaps("system").Update(t.Context(), mirror, metav1.UpdateOptions{}); err != nil {
		t.Fatal(err)
	}
	if err := aggregator.New(client, "system", "accepted", caddy.NewAdmin("", false), nil).InitializeMirror(t.Context()); err != nil {
		t.Fatal(err)
	}
	checkMirror(bootstrap)
	rotated := caddy.NewAdmin("key", false)
	if err := aggregator.New(client, "system", "accepted", rotated, nil).InitializeMirror(t.Context()); err != nil {
		t.Fatal(err)
	}
	checkMirror(rotated.BootstrapCaddyfile())
}

func TestBootMirrorResetsToBootstrap(t *testing.T) {
	t.Parallel()
	for _, data := range []map[string]string{nil, {caddy.CaddyfileKey: ""}, {caddy.CaddyfileKey: " \n"}, {caddy.CaddyfileKey: "unstamped\n"}} {
		client := fake.NewClientset(&corev1.ConfigMap{Name: "accepted", Namespace: "system", Data: data})
		const bootstrap = "{\n\tadmin :2019\n}\n"
		agg := aggregator.New(client, "system", "accepted", caddy.NewAdmin("", false), nil)
		if err := agg.InitializeMirror(t.Context()); err != nil {
			t.Fatal(err)
		}
		mirror, err := client.CoreV1().ConfigMaps("system").Get(t.Context(), "accepted", metav1.GetOptions{})
		if err != nil {
			t.Fatal(err)
		}
		if got := mirror.Data[caddy.CaddyfileKey]; got != bootstrap {
			t.Fatalf("boot snapshot = %q, want %q", got, bootstrap)
		}
	}
}

func TestEnqueueFiresOnlyOnChange(t *testing.T) {
	t.Parallel()
	var enqueues atomic.Int32
	agg := aggregator.New(nil, "caddy-system", "", caddy.NewAdmin("", false), func() { enqueues.Add(1) })
	steps := []struct {
		name string
		do   func()
		want int32
	}{
		{"base set", func() { agg.UpdateBase("a") }, 1},
		{"base unchanged", func() { agg.UpdateBase("a") }, 1},
		{"external set", func() { agg.SetExternal("ns/cm", "frag") }, 2},
		{"external unchanged", func() { agg.SetExternal("ns/cm", "frag") }, 2},
		{"external removed", func() { agg.RemoveExternal("ns/cm") }, 3},
		{"external remove missing", func() { agg.RemoveExternal("ns/cm") }, 3},
	}
	for _, step := range steps {
		step.do()
		if got := enqueues.Load(); got != step.want {
			t.Fatalf("%s: enqueues = %d, want %d", step.name, got, step.want)
		}
	}
}

func TestLargeBootMirrorSurvivesRestartAndShrinks(t *testing.T) {
	t.Parallel()
	client := fake.NewClientset()
	bootstrap := caddy.NewAdmin("", false).BootstrapCaddyfile()
	agg := aggregator.New(client, "system", "accepted", caddy.NewAdmin("", false), nil)
	update := func(value string) *corev1.ConfigMap {
		t.Helper()
		agg.UpdateBase(value)
		snapshot, ok := agg.CurrentMerged()
		if !ok || !agg.RecordLoad(snapshot) {
			t.Fatal("snapshot was not accepted")
		}
		if err := agg.PublishMirror(t.Context(), true); err != nil {
			t.Fatal(err)
		}
		mirror, err := client.CoreV1().ConfigMaps("system").Get(t.Context(), "accepted", metav1.GetOptions{})
		if err != nil {
			t.Fatal(err)
		}
		return mirror
	}
	large := strings.Repeat("example.test { respond hi }\n", 50000)
	mirror := update(large)
	r, err := gzip.NewReader(bytes.NewReader(mirror.BinaryData["Caddyfile.gz"]))
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = r.Close() }()
	if body, err := io.ReadAll(r); err != nil || string(body) != large || mirror.Data[caddy.CaddyfileKey] != bootstrap {
		t.Fatal("boot payload changed")
	}
	agg = aggregator.New(client, "system", "accepted", caddy.NewAdmin("", false), nil)
	if err := agg.InitializeMirror(t.Context()); err != nil || !agg.IsMirrorCurrent(mirror) {
		t.Fatalf("compressed boot snapshot lost after restart: %v", err)
	}
	if small := update("small\n"); len(small.BinaryData) > 0 || small.Data[caddy.CaddyfileKey] != "small\n" {
		t.Fatal("compressed snapshot survived a shrink")
	}
}

package aggregator

import (
	"bytes"
	"compress/gzip"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"maps"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/rs/zerolog/log"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	corev1ac "k8s.io/client-go/applyconfigurations/core/v1"
	"k8s.io/client-go/kubernetes"

	"git.horse/vapronva/ckic/pkg/caddy"
)

const (
	mirrorPublishTimeout   = 30 * time.Second
	mirrorFieldManager     = "ckic-aggregator"
	gzipKey                = caddy.CaddyfileKey + ".gz"
	annotationSnapshotHash = "ckic.cmld.ru/snapshot-hash"
)

type Snapshot struct {
	Caddyfile string
	Digest    string
	Revision  uint64
	boot      bootSnapshot
}

type bootSnapshot struct {
	caddyfile  string
	compressed []byte
	hash       string
	revision   uint64
}

type Aggregator struct {
	mu         sync.Mutex
	base       string
	hasBase    bool
	revision   uint64
	merged     *Snapshot
	loaded     bootSnapshot
	accepted   bootSnapshot
	externals  map[string]string
	clientset  kubernetes.Interface
	namespace  string
	mirrorName string
	bootstrap  string
	admin      string
	enqueue    func()
}

func New(
	clientset kubernetes.Interface,
	namespace string,
	mirrorName string,
	admin *caddy.Admin,
	enqueue func(),
) *Aggregator {
	return &Aggregator{
		externals:  make(map[string]string),
		clientset:  clientset,
		namespace:  namespace,
		mirrorName: mirrorName,
		bootstrap:  admin.BootstrapCaddyfile(),
		admin:      admin.BootstrapAdmin(),
		enqueue:    enqueue,
	}
}

func (a *Aggregator) update(mutate func() bool) {
	a.mu.Lock()
	changed := mutate()
	if changed {
		a.revision++
		a.merged = nil
	}
	a.mu.Unlock()
	if changed && a.enqueue != nil {
		a.enqueue()
	}
}

func (a *Aggregator) UpdateBase(base string) {
	a.update(func() bool {
		changed := !a.hasBase || a.base != base
		a.base = base
		a.hasBase = true
		return changed
	})
}

func (a *Aggregator) SetExternal(source, fragment string) {
	fragment = strings.TrimSpace(fragment)
	a.update(func() bool {
		if a.externals[source] == fragment {
			return false
		}
		if fragment == "" {
			delete(a.externals, source)
		} else {
			a.externals[source] = fragment
		}
		return true
	})
}

func (a *Aggregator) RemoveExternal(source string) {
	a.SetExternal(source, "")
}

func (a *Aggregator) CurrentMerged() (Snapshot, bool) {
	a.mu.Lock()
	defer a.mu.Unlock()
	if a.merged == nil {
		snapshot, err := a.merge()
		if err != nil {
			log.Warn().Err(err).Uint64("revision", a.revision).Msg("No loadable Caddy configuration; keeping the last loaded one until a ConfigMap changes")
		}
		a.merged = &snapshot
	}
	return *a.merged, a.merged.Digest != ""
}

func (a *Aggregator) merge() (Snapshot, error) {
	if !a.hasBase {
		return Snapshot{}, errors.New("base ConfigMap has not supplied a Caddyfile")
	}
	parts := make([]string, 1, 2+7*len(a.externals))
	parts[0] = a.base
	if !strings.HasSuffix(a.base, "\n") {
		parts = append(parts, "\n")
	}
	for _, source := range slices.Sorted(maps.Keys(a.externals)) {
		parts = append(parts,
			"\n\n# ---- Begin external from ", source, " ----\n",
			a.externals[source],
			"\n# ---- End external from ", source, " ----\n",
		)
	}
	size := 0
	for _, part := range parts {
		size += len(part)
	}
	if size > 100<<20 {
		return Snapshot{}, fmt.Errorf("merged Caddyfile would be %d bytes, exceeding the Caddy admin limit", size)
	}
	merged := strings.Join(parts, "")
	boot := bootSnapshot{caddyfile: merged, revision: a.revision}
	if size > corev1.MaxSecretSize {
		var buf bytes.Buffer
		writer := gzip.NewWriter(&buf)
		if _, err := strings.NewReader(merged).WriteTo(writer); err != nil {
			return Snapshot{}, err
		}
		if err := writer.Close(); err != nil {
			return Snapshot{}, err
		}
		if buf.Len()+len(a.bootstrap) > corev1.MaxSecretSize {
			return Snapshot{}, fmt.Errorf("compressed boot snapshot would exceed the ConfigMap limit of %d bytes", corev1.MaxSecretSize)
		}
		boot.caddyfile = a.bootstrap
		boot.compressed = buf.Bytes()
	}
	boot.hash = a.snapshotHash(boot)
	digest := sha256.Sum256([]byte(merged))
	return Snapshot{Caddyfile: merged, Digest: hex.EncodeToString(digest[:]), Revision: a.revision, boot: boot}, nil
}

func (a *Aggregator) InitializeMirror(ctx context.Context) error {
	ctx, cancel := context.WithTimeout(ctx, mirrorPublishTimeout)
	defer cancel()
	mirror, err := a.clientset.CoreV1().ConfigMaps(a.namespace).Get(ctx, a.mirrorName, metav1.GetOptions{})
	if err != nil && !apierrors.IsNotFound(err) {
		return fmt.Errorf("failed to read boot ConfigMap %s: %w", a.mirrorName, err)
	}
	var accepted bootSnapshot
	if err == nil {
		accepted.caddyfile = mirror.Data[caddy.CaddyfileKey]
		accepted.compressed = mirror.BinaryData[gzipKey]
		accepted.hash = mirror.Annotations[annotationSnapshotHash]
	}
	unfiltered := accepted.caddyfile == a.admin && a.bootstrap != a.admin && len(accepted.compressed) == 0
	if unfiltered || accepted.caddyfile == "" || accepted.hash != a.snapshotHash(accepted) {
		accepted = bootSnapshot{caddyfile: a.bootstrap}
		accepted.hash = a.snapshotHash(accepted)
		if err := a.publishMirror(ctx, accepted); err != nil {
			return err
		}
		log.Info().Str("configmap", a.mirrorName).Msg("Published the bootstrap Caddyfile as the boot snapshot")
	}
	a.mu.Lock()
	a.accepted = accepted
	a.mu.Unlock()
	return nil
}

func (a *Aggregator) snapshotHash(snapshot bootSnapshot) string {
	h := sha256.New()
	h.Write([]byte(a.admin + "\x00" + snapshot.caddyfile))
	h.Write(snapshot.compressed)
	return hex.EncodeToString(h.Sum(nil)[:8])
}

func (a *Aggregator) IsMirrorCurrent(mirror *corev1.ConfigMap) bool {
	accepted := a.currentAccepted()
	for key, value := range caddy.BootConfigLabels() {
		if mirror.Labels[key] != value {
			return false
		}
	}
	return mirror.Annotations[annotationSnapshotHash] == accepted.hash && mirror.Data[caddy.CaddyfileKey] == accepted.caddyfile && bytes.Equal(mirror.BinaryData[gzipKey], accepted.compressed)
}

func (a *Aggregator) currentAccepted() bootSnapshot {
	a.mu.Lock()
	defer a.mu.Unlock()
	return a.accepted
}

func (a *Aggregator) RecordLoad(snapshot Snapshot) bool {
	a.mu.Lock()
	defer a.mu.Unlock()
	if snapshot.Revision <= a.loaded.revision {
		return false
	}
	a.loaded = snapshot.boot
	if len(a.loaded.compressed) == 0 {
		a.accepted = a.loaded
	}
	return true
}

func (a *Aggregator) NeedsCompressedBoot() bool {
	a.mu.Lock()
	defer a.mu.Unlock()
	return len(a.loaded.compressed)+len(a.accepted.compressed) > 0
}

func (a *Aggregator) PendingCompression() bool {
	a.mu.Lock()
	defer a.mu.Unlock()
	return a.loaded.revision > a.accepted.revision
}

func (a *Aggregator) PublishMirror(ctx context.Context, allowCompressed bool) error {
	a.mu.Lock()
	if allowCompressed && a.loaded.revision > a.accepted.revision {
		a.accepted = a.loaded
	}
	accepted := a.accepted
	a.mu.Unlock()
	if accepted.caddyfile == "" {
		return fmt.Errorf("boot ConfigMap %s has not been initialized", a.mirrorName)
	}
	return a.publishMirror(ctx, accepted)
}

func (a *Aggregator) publishMirror(ctx context.Context, accepted bootSnapshot) error {
	apply := corev1ac.ConfigMap(a.mirrorName, a.namespace).
		WithLabels(caddy.BootConfigLabels()).
		WithAnnotations(map[string]string{annotationSnapshotHash: accepted.hash}).
		WithData(map[string]string{caddy.CaddyfileKey: accepted.caddyfile})
	if len(accepted.compressed) > 0 {
		apply.WithBinaryData(map[string][]byte{gzipKey: accepted.compressed})
	}
	ctx, cancel := context.WithTimeout(ctx, mirrorPublishTimeout)
	defer cancel()
	if _, err := a.clientset.CoreV1().ConfigMaps(a.namespace).Apply(
		ctx, apply, metav1.ApplyOptions{FieldManager: mirrorFieldManager, Force: true},
	); err != nil {
		return fmt.Errorf("failed to publish boot ConfigMap %s: %w", a.mirrorName, err)
	}
	return nil
}

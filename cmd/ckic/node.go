package main

import (
	"cmp"
	"context"
	"crypto/rand"
	"encoding/json"
	"errors"
	"maps"
	"os"
	"path/filepath"
	"slices"
	"time"

	"github.com/rs/zerolog/log"
)

const (
	stateDir   = "/var/lib/ckic"
	tick       = 200 * time.Millisecond
	noAPI      = 5 * time.Second
	countEvery = 2 * time.Second
	handshakes = time.Second
	alone      = time.Minute
	retryLimit = time.Minute
)

var memory = filepath.Join(stateDir, "accepted.json")

type node struct {
	command          []string
	manual           bool
	closeStreamsOver time.Duration
	drain            time.Duration
	configs          <-chan fragments
	report           func(name, fragment string, rejected error)
	caddy            *caddy
	present          *presence
	wanted           fragments
	good             fragments
	crashers         fragments
	startedAt        time.Time
	retryAt          time.Time
	backoff          time.Duration
	leavingAt        time.Time
	countedAt        time.Time
	aloneSince       time.Time
	turnedAt         time.Time
	quietAt          time.Time
	closeAt          time.Time
	quiet, done      bool
}

func (n *node) run(ctx context.Context) error {
	if n.manual {
		if err := awaitDeletion(ctx); err != nil || ctx.Err() != nil {
			return err
		}
	}
	select {
	case n.wanted = <-n.configs:
	case <-time.After(noAPI):
		log.Warn().Msg("No complete configuration from the Kubernetes API yet; starting with the last accepted one")
		n.wanted = n.remembered()
	case <-ctx.Done():
		return nil
	}
	if err := n.start(n.wanted, n.remembered()); err != nil {
		return err
	}
	n.publish()
	terminated := ctx.Done()
	ticker := time.NewTicker(tick)
	for {
		select {
		case n.wanted = <-n.configs:
			n.backoff = 0
			n.apply()
		case <-terminated:
			if n.present == nil {
				return nil
			}
			terminated, n.leavingAt, n.aloneSince = nil, time.Now(), time.Now()
			n.present.leave()
			log.Info().Msg("Leaving once another Caddy serves this node")
		case <-n.caddy.exited:
			if n.done {
				return nil
			}
			last := n.good
			if last == nil {
				last = n.remembered()
			}
			if err := n.restart(last); err != nil {
				return err
			}
			n.publish()
		case <-ticker.C:
			if len(n.changed()) > 0 && time.Now().After(n.retryAt) {
				n.apply()
			} else if n.present == nil && n.good != nil {
				var err error
				if n.present, err = announce(); err != nil {
					return err
				}
			}
			if !n.leavingAt.IsZero() && !n.done {
				n.leave()
			}
		}
	}
}

func (n *node) restart(last fragments) error {
	_ = os.Remove(readyFile)
	if n.present != nil && n.present.other() != "" {
		return errors.New("another Caddy serves this node, so this one stays dead")
	}
	time.Sleep(time.Until(n.startedAt.Add(time.Second)))
	return n.start(last)
}

func (n *node) start(configs ...fragments) error {
	var orphans []socket
	if n.caddy != nil {
		orphans = n.caddy.sockets
	}
	n.startedAt = time.Now()
	next, err := startCaddy(n.command)
	if err != nil {
		return err
	}
	n.caddy, n.good = next, nil
	for _, config := range configs {
		if len(config) > 0 && n.load(config) == nil {
			n.good = config
			break
		}
	}
	release(orphans)
	return nil
}

func (n *node) apply() {
	maps.DeleteFunc(n.crashers, func(name string, crasher fragment) bool { return crasher != n.wanted[name] })
	names := n.changed()
	if n.done || len(names) == 0 {
		return
	}
	before, startedAt := n.good, n.startedAt
	n.good = n.usable(before, names)
	if !maps.Equal(n.good, before) || n.startedAt != startedAt {
		n.publish()
	}
	if len(n.changed()) > 0 {
		n.backoff = min(max(2*n.backoff, time.Second), retryLimit)
		n.retryAt = time.Now().Add(n.backoff)
	}
}

func (n *node) changed() (names []string) {
	for _, name := range slices.Sorted(maps.Keys(n.good)) {
		if _, exists := n.wanted[name]; !exists {
			names = append(names, name)
		}
	}
	for _, name := range slices.SortedFunc(maps.Keys(n.wanted), n.wanted.older) {
		if n.wanted[name] != n.good[name] {
			names = append(names, name)
		}
	}
	return slices.DeleteFunc(names, func(name string) bool {
		crasher, known := n.crashers[name]
		return known && crasher == n.wanted[name]
	})
}

func (n *node) usable(good fragments, names []string) fragments {
	trial := maps.Clone(good)
	if trial == nil {
		trial = fragments{}
	}
	for _, name := range names {
		if fragment, exists := n.wanted[name]; exists {
			trial[name] = fragment
		} else {
			delete(trial, name)
		}
	}
	if trial[base].Caddyfile == "" {
		return good
	}
	err := n.load(trial)
	if err == nil {
		return trial
	}
	_, rejected := errors.AsType[rejection](err)
	crashed := !rejected && n.caddy.crashed()
	if crashed && len(names) == 1 {
		if n.restart(trial) != nil || maps.Equal(n.good, trial) {
			return n.good
		}
		if !n.caddy.crashed() {
			_ = n.caddy.Process.Kill()
			return nil
		}
	}
	if crashed {
		if n.restart(good) != nil || !maps.Equal(n.good, good) {
			return n.good
		}
		err = rejection("it makes Caddy crash, see the log of its pod")
	}
	if !rejected && !crashed {
		log.Warn().Err(err).Msg("Caddy did not take the configuration; trying again")
		return good
	}
	if len(names) < 2 {
		for _, name := range names {
			log.Error().Err(err).Str("configmap", cmp.Or(name, "base")).Msg("Leaving out a change that Caddy rejects")
			go n.report(name, n.wanted[name].Caddyfile, err)
			if crashed {
				n.crashers[name] = n.wanted[name]
			}
		}
		return good
	}
	half := len(names) / 2
	return n.usable(n.usable(good, names[:half]), names[half:])
}

func (n *node) load(config fragments) error {
	merged := config.String()
	if err := n.caddy.load(merged); err != nil {
		return err
	}
	log.Info().Int("bytes", len(merged)).Msg("Caddy accepted the configuration")
	if n.quiet {
		n.caddy.stopListening()
	} else if n.present == nil {
		n.caddy.preferOldest()
	}
	return nil
}

func (n *node) remembered() (config fragments) {
	saved, err := os.ReadFile(memory)
	if err != nil || json.Unmarshal(saved, &config) != nil {
		return nil
	}
	return config
}

func (n *node) publish() {
	if len(n.good) == 0 {
		return
	}
	saved, err := json.Marshal(n.good)
	if err == nil {
		err = replaceFile(memory, saved)
	}
	if err := errors.Join(err, os.WriteFile(readyFile, nil, 0o600)); err != nil {
		log.Warn().Err(err).Msg("Remembering the accepted configuration")
	}
}

func replaceFile(path string, content []byte) error {
	next := path + rand.Text()
	if err := os.WriteFile(next, content, 0o600); err != nil {
		return errors.Join(err, os.Remove(next))
	}
	return os.Rename(next, path)
}

func (n *node) leave() {
	other := n.present.other()
	if other == "" {
		n.turnedAt = time.Time{}
	}
	switch {
	case other != "":
		n.aloneSince = time.Now()
		n.handOver(other > n.present.id)
	case time.Since(n.aloneSince) > alone:
		n.stopListening()
	case n.quiet && !n.caddy.anyoneListens():
		n.listenAgain()
	}
	if !n.quiet {
		return
	}
	n.closeStreams()
	if time.Since(n.countedAt) < countEvery {
		return
	}
	n.countedAt = time.Now()
	if time.Since(n.leavingAt) > n.drain || n.caddy.clients() == 0 {
		n.done = true
		n.caddy.terminate()
	}
}

func (n *node) closeStreams() {
	for !time.Now().Before(n.closeAt) {
		left, err := n.caddy.closeStream()
		if left > 0 {
			n.closeAt = n.closeAt.Add(n.quietAt.Add(n.closeStreamsOver).Sub(n.closeAt) / time.Duration(left))
			continue
		}
		n.closeAt = time.Now().Add(countEvery)
		if _, unknown := errors.AsType[rejection](err); unknown {
			log.Warn().Err(err).Msg("This Caddy cannot close its WebSockets one by one, so they all end with this pod")
			n.closeAt = n.closeAt.Add(n.drain)
		}
	}
}

func (n *node) handOver(newer bool) {
	if newer && n.turnedAt.IsZero() {
		n.turnedAt = time.Now()
		n.caddy.preferNewest()
	}
	if time.Since(n.turnedAt) > handshakes {
		n.stopListening()
	}
}

func (n *node) stopListening() {
	if n.quiet {
		return
	}
	n.quiet, n.quietAt = true, time.Now()
	n.closeAt = n.quietAt
	n.caddy.stopListening()
	log.Info().Msg("Stopped listening")
}

func (n *node) listenAgain() {
	n.quiet = false
	n.caddy.listenAgain()
	_ = n.load(n.good)
}

package main

import (
	"context"
	"errors"
	"fmt"
	"io"
	"maps"
	"net"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"syscall"
	"testing"
	"testing/synctest"
	"time"
)

type fakeCaddy struct {
	running string
	dead    bool
	early   bool
	streams int
	closed  []time.Duration
	started time.Time
}

func (f *fakeCaddy) RoundTrip(r *http.Request) (*http.Response, error) {
	if f.dead {
		return nil, errors.New("connection refused")
	}
	if r.Method == http.MethodHead {
		return &http.Response{StatusCode: http.StatusOK, Body: http.NoBody}, nil
	}
	if r.Method == http.MethodDelete {
		if f.streams > 0 {
			f.streams--
			f.closed = append(f.closed, time.Since(f.started))
		}
		return &http.Response{StatusCode: http.StatusOK, Body: io.NopCloser(strings.NewReader(fmt.Sprintf(`{"open":%d}`, f.streams)))}, nil
	}
	body, _ := io.ReadAll(r.Body)
	config := string(body)
	if _, err := os.Stat(readyFile); err == nil {
		f.early = true
	}
	if strings.Contains(config, "panic") {
		return nil, io.EOF
	}
	if strings.Contains(config, "broken") || strings.Count(config, "twin") > 1 {
		return &http.Response{StatusCode: http.StatusBadRequest, Body: http.NoBody}, nil
	}
	f.running = config
	return &http.Response{StatusCode: http.StatusOK, Body: http.NoBody}, nil
}

func sites(contents map[string]string) fragments {
	all := fragments{}
	for name, content := range contents {
		all[name] = fragment{Caddyfile: content}
	}
	return all
}

func TestOnlyRejectedFragmentsAreLeftOut(t *testing.T) {
	readyFile = filepath.Join(t.TempDir(), "ready")
	memory = filepath.Join(t.TempDir(), "accepted.json")
	process, _ := os.FindProcess(os.Getpid())
	old := sites(map[string]string{base: "old", "a/kept": "kept", "a/gone": "gone", "a/damaged": "fine", "z/moved": "twin"})
	wanted := sites(map[string]string{base: "new", "a/kept": "kept", "a/damaged": "broken", "b/moved": "twin", "c/new": "added"})
	conflict := fragments{base: {"new", 0}, "a/later": {"twin", 2}, "b/first": {"twin", 1}}
	for name, tt := range map[string]struct {
		good, wanted, want fragments
		rejected           string
	}{
		"running node":             {old, wanted, sites(map[string]string{base: "new", "a/kept": "kept", "a/damaged": "fine", "b/moved": "twin", "c/new": "added"}), "a/damaged"},
		"new node":                 {nil, wanted, sites(map[string]string{base: "new", "a/kept": "kept", "b/moved": "twin", "c/new": "added"}), "a/damaged"},
		"new node, one host twice": {nil, conflict, fragments{base: {"new", 0}, "b/first": {"twin", 1}}, "a/later"},
		"a site makes Caddy panic": {old, sites(map[string]string{base: "new", "a/kept": "panic", "c/new": "added"}), sites(map[string]string{base: "new", "a/kept": "kept", "c/new": "added"}), "a/kept"},
		"broken base":              {old, sites(map[string]string{base: "broken", "a/kept": "new", "a/gone": "gone", "a/damaged": "fine", "z/moved": "twin"}), sites(map[string]string{base: "old", "a/kept": "new", "a/gone": "gone", "a/damaged": "fine", "z/moved": "twin"}), base},
	} {
		t.Run(name, func(t *testing.T) {
			fake := &fakeCaddy{}
			admin = &http.Client{Transport: fake}
			reported := make(chan string, 9)
			n := &node{caddy: &caddy{Cmd: &exec.Cmd{Process: process}}, good: tt.good, wanted: tt.wanted, report: func(name, _ string, _ error) { reported <- name }}
			_ = os.Remove(readyFile)
			n.apply()
			if _, err := os.Stat(readyFile); err != nil || fake.early {
				t.Errorf("ready before the result was complete: %v, ready after it: %v", fake.early, err == nil)
			}
			if !maps.Equal(n.good, tt.want) || !maps.Equal(n.remembered(), tt.want) || fake.running != tt.want.String() {
				t.Errorf("accepted %v, running %q, want %v", n.good, fake.running, tt.want)
			}
			select {
			case name := <-reported:
				if name != tt.rejected || len(reported) > 0 {
					t.Errorf("reported %q and %d more, want only %q", name, len(reported), tt.rejected)
				}
			case <-time.After(time.Second):
				t.Errorf("never reported %q", tt.rejected)
			}
		})
	}
}

func TestNewNodeWithoutAUsableBaseServesNothing(t *testing.T) {
	readyFile = filepath.Join(t.TempDir(), "ready")
	memory = filepath.Join(t.TempDir(), "accepted.json")
	fake := &fakeCaddy{}
	admin = &http.Client{Transport: fake}
	n := &node{wanted: sites(map[string]string{base: "broken", "a/site": "site"}), report: func(string, string, error) {}}
	n.apply()
	if _, err := os.Stat(readyFile); err == nil || fake.running != "" || len(n.good) > 0 {
		t.Errorf("runs %q and accepted %v without the base configuration", fake.running, n.good)
	}
}

func TestMain(m *testing.M) {
	if socket, isCaddy := strings.CutPrefix(os.Getenv("CADDY_ADMIN"), "unix/"); isCaddy {
		listener, err := new(net.ListenConfig).Listen(context.Background(), "unix", socket)
		if err != nil {
			os.Exit(1)
		}
		_ = http.Serve(listener, http.HandlerFunc(func(_ http.ResponseWriter, r *http.Request) {
			config, _ := io.ReadAll(r.Body)
			ready := os.Getenv("READY_FILE")
			if _, err := os.Stat(ready); err == nil {
				_ = os.WriteFile(ready+".early", nil, 0o600)
			}
			if strings.Contains(string(config), "crash") {
				os.Exit(2)
			}
			if strings.Contains(string(config), "kill") {
				_ = syscall.Kill(os.Getpid(), syscall.SIGKILL)
			}
		}))
	}
	os.Exit(m.Run())
}

func TestOnlyASiteThatCrashesCaddyIsLeftOut(t *testing.T) {
	admin = &http.Client{Transport: &http.Transport{DisableKeepAlives: true, DialContext: dialAdmin}}
	with := func(name, content string) fragments {
		return sites(map[string]string{base: "base", "a/site": "site", name: content})
	}
	good := with("a/site", "site")
	crasher := with("b/site", "crash")
	crasher["c/site"] = fragment{Caddyfile: "new"}
	for name, tt := range map[string]struct {
		good, wanted, want fragments
		alreadyCrashed     bool
		reported           string
	}{
		"running node":            {good: good, wanted: crasher, want: with("c/site", "new"), reported: "b/site"},
		"nothing but the crash":   {good: good, wanted: with("b/site", "crash"), want: good, reported: "b/site"},
		"new node":                {wanted: crasher, want: with("c/site", "new"), reported: "b/site"},
		"crash before the change": {good: good, wanted: with("b/site", "new"), want: with("b/site", "new"), alreadyCrashed: true},
		"kill":                    {good: good, wanted: with("b/site", "kill"), want: good},
		"crash, then kill":        {good: good, wanted: with("b/site", "kill"), alreadyCrashed: true},
	} {
		t.Run(name, func(t *testing.T) {
			adminSocket, readyFile, memory = filepath.Join(t.TempDir(), "admin"), filepath.Join(t.TempDir(), "ready"), filepath.Join(t.TempDir(), "accepted.json")
			t.Setenv("READY_FILE", readyFile)
			reported := make(chan string, 9)
			n := &node{command: []string{os.Args[0]}, crashers: fragments{}, wanted: tt.wanted, report: func(name, _ string, _ error) { reported <- name }}
			if err := n.start(tt.good); err != nil {
				t.Fatal(err)
			}
			defer func() { _ = n.caddy.Process.Kill() }()
			n.publish()
			if tt.alreadyCrashed {
				_, _ = call(t.Context(), http.MethodPost, "/load", []byte("crash"))
				<-n.caddy.exited
			}
			n.apply()
			if _, err := os.Stat(readyFile + ".early"); err == nil && tt.good == nil {
				t.Error("ready before the result was complete")
			}
			if _, err := os.Stat(readyFile); err == nil != (len(tt.want) > 0) {
				t.Errorf("ready: %v, while it runs %v", err == nil, n.good)
			}
			process := n.caddy.Process
			if tt.reported != "" {
				n.apply()
			}
			if !maps.Equal(n.good, tt.want) || n.caddy.Process != process {
				t.Errorf("runs %v, want %v", n.good, tt.want)
			}
			if len(n.changed()) == 0 != maps.Equal(n.wanted, tt.want) != (tt.reported != "") {
				t.Errorf("waiting to try %v again", n.changed())
			}
			var name string
			select {
			case name = <-reported:
			case <-time.After(100 * time.Millisecond):
			}
			if name != tt.reported || len(reported) > 0 {
				t.Errorf("reported %q and %d more, want only %q", name, len(reported), tt.reported)
			}
			n.wanted = good
			n.apply()
			if len(n.crashers) > 0 {
				t.Errorf("still leaves out %v after an edit", n.crashers)
			}
		})
	}
}

func TestADeadCaddyRejectsNothing(t *testing.T) {
	readyFile = filepath.Join(t.TempDir(), "ready")
	memory = filepath.Join(t.TempDir(), "accepted.json")
	admin = &http.Client{Transport: &fakeCaddy{dead: true}}
	reported := make(chan string, 9)
	n := &node{caddy: &caddy{}, good: sites(map[string]string{base: "old"}), wanted: sites(map[string]string{base: "new", "a/site": "site"}), report: func(name, _ string, _ error) { reported <- name }}
	n.apply()
	time.Sleep(10 * time.Millisecond)
	if len(reported) > 0 || n.good[base].Caddyfile != "old" || n.retryAt.IsZero() {
		t.Errorf("reported %d changes and accepted %v while Caddy was dead", len(reported), n.good)
	}
}

func TestStreamsCloseOneByOne(t *testing.T) {
	for _, streams := range []int{0, 1, 4, 5000} {
		t.Run(fmt.Sprint(streams), func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				const over = 10 * time.Minute
				fake := &fakeCaddy{streams: streams, started: time.Now()}
				admin = &http.Client{Transport: fake}
				n := &node{caddy: &caddy{}, quiet: true, quietAt: time.Now(), closeAt: time.Now(), closeStreamsOver: over}
				for time.Since(fake.started) < over+2*tick {
					n.closeStreams()
					time.Sleep(tick)
				}
				if len(fake.closed) != streams {
					t.Fatalf("closed %d of %d streams", len(fake.closed), streams)
				}
				for i, at := range fake.closed {
					if want := over * time.Duration(i) / time.Duration(max(streams-1, 1)); (at - want).Abs() > 2*tick {
						t.Fatalf("stream %d closed after %v, want %v", i+1, at, want)
					}
				}
			})
		})
	}
}

package main

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"os"
	"os/signal"
	"path/filepath"
	"syscall"
	"time"

	"github.com/rs/zerolog/log"
	"github.com/spf13/pflag"
)

const (
	migrateTCP = "/proc/sys/net/ipv4/tcp_migrate_req"
	usage      = `ckic runs Caddy in a pod, loads the merged Caddyfile of labelled ConfigMaps into it and hands its connections over when the pod is replaced.

Usage:
  ckic run --config-map NAME [flags] -- caddy run   start Caddy and keep it configured
  ckic install DIRECTORY                            copy ckic there and set net.ipv4.tcp_migrate_req (init container)
  ckic admin [PATH]                                 read Caddy's admin API, by default /config/

Examples:
  kubectl exec ds/caddy -- /opt/ckic/ckic admin | jq .apps.http
  kubectl exec ds/caddy -- /opt/ckic/ckic admin /debug/pprof/heap > heap.pb.gz

Flags of "ckic run":
%s`
)

var adminSocket, readyFile = "/run/ckic/admin.sock", "/run/ckic/ready"

func main() {
	var from source
	var closeStreamsOver, drain time.Duration
	var manual bool
	pflag.StringVar(&from.configMap, "config-map", "", "ConfigMap in the pod's namespace with the base Caddyfile")
	pflag.StringVar(&from.label, "label", "ckic.cmld.ru/aggregate=true", "label of the ConfigMaps merged into it")
	pflag.StringSliceVar(&from.allow, "allow-namespaces", nil, "take labelled ConfigMaps only from these namespaces (default all)")
	pflag.StringSliceVar(&from.deny, "deny-namespaces", nil, "never take labelled ConfigMaps from these namespaces")
	pflag.BoolVar(&manual, "manual", false, "start Caddy only after the pod that serves this node is deleted")
	pflag.DurationVar(&closeStreamsOver, "close-streams-over", 10*time.Minute, "time over which a leaving Caddy closes its WebSockets and other upgraded connections, one by one")
	pflag.DurationVar(&drain, "drain", 55*time.Minute, "how long a leaving Caddy may finish other requests")
	pflag.Usage = func() { fmt.Fprintf(os.Stderr, usage, pflag.CommandLine.FlagUsages()) }
	pflag.Parse()
	args := pflag.Args()
	switch {
	case len(args) > 1 && args[0] == "run" && from.configMap != "":
		if err := from.check(); err != nil {
			exit(err)
		}
		run(from, &node{command: args[1:], crashers: fragments{}, manual: manual, closeStreamsOver: min(closeStreamsOver, drain), drain: drain})
	case len(args) > 0 && args[0] == "run":
		exit(errors.New("\"ckic run\" needs --config-map and a command after --"))
	case len(args) == 2 && args[0] == "install":
		exit(install(args[1]))
	case len(args) == 1 && args[0] == "admin":
		exit(printAdmin("/config/"))
	case len(args) == 2 && args[0] == "admin":
		exit(printAdmin(args[1]))
	}
	pflag.Usage()
	os.Exit(2)
}

func exit(err error) {
	if err != nil {
		fmt.Fprintln(os.Stderr, "ckic:", err)
		os.Exit(1)
	}
	os.Exit(0)
}

func install(dir string) error {
	self, err := os.ReadFile("/proc/self/exe")
	if err != nil {
		return err
	}
	if err := os.WriteFile(filepath.Join(dir, "ckic"), self, 0o755); err != nil {
		return err
	}
	if err := os.WriteFile(migrateTCP, []byte("1"), 0o644); err != nil {
		return fmt.Errorf("letting a listener pass on its waiting connections: %w", err)
	}
	return nil
}

func printAdmin(path string) error {
	req, err := http.NewRequestWithContext(context.Background(), http.MethodGet, adminAddress+path, nil)
	if err != nil {
		return err
	}
	resp, err := admin.Do(req)
	if err != nil {
		return err
	}
	defer func() { _ = resp.Body.Close() }()
	if _, err := io.Copy(os.Stdout, resp.Body); err != nil {
		return err
	}
	if resp.StatusCode >= http.StatusBadRequest {
		return errors.New(resp.Status)
	}
	return nil
}

func run(from source, n *node) {
	startLogs()
	err := serve(from, n)
	if err != nil {
		log.Error().Err(err).Msg("Stopped")
	}
	_ = stdout.Close()
	if err != nil {
		os.Exit(1)
	}
	os.Exit(0)
}

func serve(from source, n *node) error {
	if err := os.MkdirAll(filepath.Dir(adminSocket), 0o700); err != nil {
		return err
	}
	collected, err := from.watch()
	if err != nil {
		return err
	}
	n.configs, n.report = collected.changed, collected.report
	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGTERM, syscall.SIGINT)
	defer stop()
	return n.run(ctx)
}

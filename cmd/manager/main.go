package main

import (
	"context"
	"errors"
	"fmt"
	"io"
	"math"
	"net"
	"net/http"
	"os"
	"os/signal"
	"strings"
	"sync/atomic"
	"syscall"
	"time"

	"github.com/rs/zerolog"
	"github.com/rs/zerolog/log"
	"github.com/spf13/pflag"
	"k8s.io/apimachinery/pkg/api/validate/content"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/kubernetes"
	"k8s.io/client-go/tools/clientcmd"
	"k8s.io/client-go/tools/leaderelection"
	"k8s.io/client-go/tools/leaderelection/resourcelock"

	"git.horse/vapronva/ckic/pkg/controller"
)

const (
	probeTimeout        = 10 * time.Second
	leaderRunErrTimeout = 30 * time.Second
	releaseTimeout      = 5 * time.Second
)

var errLeaderElectionLost = errors.New("leader election lost")

type options struct {
	kubeconfigPath    string
	logLevel          string
	healthBindAddress string
	leaderElection    leaderElectionOptions
	controller        controller.Config
}

type leaderElectionOptions struct {
	enabled       bool
	leaseName     string
	leaseDuration time.Duration
	renewDeadline time.Duration
	retryPeriod   time.Duration
}

func main() {
	opts := parseFlags()
	if err := setupLogger(opts.logLevel); err != nil {
		log.Fatal().Err(err).Msg("Invalid log level")
	}
	if err := run(opts); err != nil {
		log.Fatal().Err(err).Msg("CKIC manager failed")
	}
}

func run(opts options) error {
	cfg := opts.controller
	var err error
	if cfg.Namespace, err = resolveNamespace(cfg.Namespace); err != nil {
		return err
	}
	clientset, err := kubernetesClient(opts.kubeconfigPath)
	if err != nil {
		return err
	}
	ctrl, err := controller.NewController(clientset, cfg)
	if err != nil {
		return fmt.Errorf("failed to initialize controller: %w", err)
	}
	ctx, cancel := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer cancel()
	if err := serveHealthProbes(ctx, opts.healthBindAddress); err != nil {
		return err
	}
	log.Info().Msg("Starting CKIC manager")
	err = runWithLeaderElection(ctx, clientset, opts.leaderElection, cfg.Namespace, ctrl)
	if errors.Is(err, context.Canceled) {
		return nil
	}
	return err
}

func parseFlags() options {
	var opts options
	cfg := &opts.controller
	le := &opts.leaderElection
	pflag.StringVar(&opts.kubeconfigPath, "kubeconfig", "", "Path to kubeconfig file")
	pflag.StringVar(&cfg.BaseConfigMapName, "config-map", "caddy-config", "ConfigMap containing Caddy configuration")
	pflag.StringVar(&cfg.Namespace, "namespace", "", "Namespace for managed Caddy resources, ConfigMaps and leases (defaults to CKIC_NAMESPACE or the in-cluster service account namespace)")
	pflag.DurationVar(&cfg.ConfigResyncInterval, "config-resync-interval", 0, "Periodically re-push the merged Caddyfile to all instances even when unchanged (0 disables; e.g. 5m)")
	pflag.BoolVar(&cfg.ForceReload, "force-reload", false, "Force Caddy to reload on every push even when the config is unchanged")
	pflag.StringVar(&opts.healthBindAddress, "health-bind-address", ":8081", "Address where health and readiness probes are served (set empty to disable)")
	pflag.StringVar(&opts.logLevel, "log-level", "info", "Log level (trace, debug, info, warn, error, fatal, panic, disabled)")
	pflag.StringVar(&cfg.CaddyAdminOriginKey, "caddy-admin-origin-key", "", "Origin the Caddy admin API requires on every request")
	pflag.BoolVar(&cfg.ExternalEnable, "external-enable", false, "Enable external namespace ConfigMap aggregation")
	pflag.StringVar(&cfg.ExternalLabel, "external-label", "ckic.cmld.ru/aggregate=true", "Label selector for external ConfigMaps")
	pflag.StringSliceVar(&cfg.ExternalAllowNamespaces, "external-allow-namespaces", nil, "Only aggregate ConfigMaps from these namespaces (empty allows all)")
	pflag.StringSliceVar(&cfg.ExternalDenyNamespaces, "external-deny-namespaces", nil, "Never aggregate ConfigMaps from these namespaces")
	pflag.StringVar(&cfg.BootConfigMapName, "external-aggregated-config-name", "ckic-caddy-config-working", "Name of the ConfigMap holding the last accepted boot Caddyfile")
	pflag.BoolVar(&le.enabled, "leader-elect", true, "Enable leader election so only one manager instance reconciles resources")
	pflag.StringVar(&le.leaseName, "leader-election-lease-name", "ckic-manager-leader", "Name of the Lease resource used for leader election")
	pflag.DurationVar(&le.leaseDuration, "leader-election-lease-duration", 15*time.Second, "Duration non-leaders wait before forcing a leader election")
	pflag.DurationVar(&le.renewDeadline, "leader-election-renew-deadline", 10*time.Second, "Duration the acting leader retries refreshing leadership before giving up")
	pflag.DurationVar(&le.retryPeriod, "leader-election-retry-period", 2*time.Second, "Time between attempts by clients to acquire or renew leadership")
	pflag.Parse()
	if pflag.NArg() != 0 {
		log.Fatal().Msg("Unexpected positional argument. Use --flag=false to disable a boolean flag")
	}
	return opts
}

func setupLogger(level string) error {
	parsedLevel, err := zerolog.ParseLevel(level)
	if err != nil {
		return fmt.Errorf("invalid log level %q: %w", level, err)
	}
	if parsedLevel == zerolog.NoLevel {
		return fmt.Errorf("invalid log level %q", level)
	}
	zerolog.SetGlobalLevel(parsedLevel)
	var output io.Writer = os.Stdout
	if os.Getenv("LOG_FORMAT") != "json" {
		stat, err := os.Stdout.Stat()
		isTerminal := err == nil && stat.Mode()&os.ModeCharDevice != 0
		output = zerolog.SyncWriter(zerolog.ConsoleWriter{Out: os.Stdout, TimeFormat: time.RFC3339, NoColor: !isTerminal})
	}
	log.Logger = log.Output(output).With().Str("service", "ckic-manager").Logger()
	return nil
}

func kubernetesClient(kubeconfigPath string) (*kubernetes.Clientset, error) {
	rules := clientcmd.NewDefaultClientConfigLoadingRules()
	rules.ExplicitPath = kubeconfigPath
	config, err := clientcmd.NewNonInteractiveDeferredLoadingClientConfig(rules, &clientcmd.ConfigOverrides{}).ClientConfig()
	if err != nil {
		return nil, fmt.Errorf("failed to build kubernetes config: %w", err)
	}
	config.QPS = -1
	clientset, err := kubernetes.NewForConfig(config)
	if err != nil {
		return nil, fmt.Errorf("failed to create kubernetes client: %w", err)
	}
	return clientset, nil
}

func runWithLeaderElection(
	ctx context.Context,
	clientset kubernetes.Interface,
	le leaderElectionOptions,
	namespace string,
	ctrl *controller.Controller,
) error {
	if !le.enabled {
		return ctrl.Run(ctx)
	}
	if errs := content.IsDNS1123Subdomain(le.leaseName); len(errs) > 0 {
		return fmt.Errorf("invalid leader election lease name %q: %s", le.leaseName, strings.Join(errs, "; "))
	}
	le.leaseDuration = le.leaseDuration.Truncate(time.Second)
	if le.leaseDuration > math.MaxInt32*time.Second {
		return errors.New("leader election lease duration exceeds the Kubernetes limit")
	}
	identity := leaderElectionIdentity()
	electionCtx, cancel := context.WithCancel(ctx)
	defer cancel()
	var leading atomic.Bool
	runErrCh := make(chan error, 1)
	lease := &resourcelock.LeaseLock{
		LeaseMeta:  metav1.ObjectMeta{Name: le.leaseName, Namespace: namespace},
		Client:     clientset.CoordinationV1(),
		LockConfig: resourcelock.ResourceLockConfig{Identity: identity},
	}
	elector, err := leaderelection.NewLeaderElector(leaderelection.LeaderElectionConfig{
		Lock:          lease,
		LeaseDuration: le.leaseDuration,
		RenewDeadline: le.renewDeadline,
		RetryPeriod:   le.retryPeriod,
		Callbacks: leaderelection.LeaderCallbacks{
			OnStartedLeading: func(leadCtx context.Context) {
				leading.Store(true)
				log.Info().Str("identity", identity).Msg("Acquired leadership")
				runErrCh <- ctrl.Run(leadCtx)
				cancel()
			},
			OnStoppedLeading: func() {
				if leading.Load() {
					log.Info().Str("identity", identity).Msg("Lost leadership")
				}
			},
			OnNewLeader: func(leader string) {
				log.Info().
					Str("leaderIdentity", leader).
					Bool("isLocalLeader", leader == identity).
					Msg("Observed leader election update")
			},
		},
	})
	if err != nil {
		return fmt.Errorf("invalid leader election configuration: %w", err)
	}
	log.Info().
		Str("leaseName", le.leaseName).
		Str("leaseNamespace", namespace).
		Dur("leaseDuration", le.leaseDuration).
		Dur("renewDeadline", le.renewDeadline).
		Dur("retryPeriod", le.retryPeriod).
		Msg("Leader election is enabled")
	elector.Run(electionCtx)
	if !leading.Load() {
		return nil
	}
	var runErr error
	select {
	case runErr = <-runErrCh:
		if ctx.Err() != nil && runErr == nil && ctrl.Settled() {
			release(lease)
		}
	case <-time.After(leaderRunErrTimeout):
		log.Warn().Msg("Controller did not stop in time after leadership ended")
	}
	if runErr != nil && !errors.Is(runErr, context.Canceled) {
		return runErr
	}
	if ctx.Err() != nil {
		return nil
	}
	return errLeaderElectionLost
}

func release(lease *resourcelock.LeaseLock) {
	ctx, cancel := context.WithTimeout(context.Background(), releaseTimeout)
	defer cancel()
	record, _, err := lease.Get(ctx)
	if err == nil && record.HolderIdentity == lease.Identity() {
		record.HolderIdentity, record.LeaseDurationSeconds = "", 1
		err = lease.Update(ctx, *record)
	}
	if err != nil {
		log.Warn().Err(err).Msg("Leadership was not released; the next manager waits for the lease to expire")
	}
}

func resolveNamespace(flagValue string) (string, error) {
	if flagValue != "" {
		return flagValue, nil
	}
	if env := strings.TrimSpace(os.Getenv("CKIC_NAMESPACE")); env != "" {
		return env, nil
	}
	const saNamespacePath = "/var/run/secrets/kubernetes.io/serviceaccount/namespace"
	if data, err := os.ReadFile(saNamespacePath); err == nil {
		if ns := strings.TrimSpace(string(data)); ns != "" {
			return ns, nil
		}
	}
	return "", errors.New("namespace not set: provide --namespace, CKIC_NAMESPACE, or run in-cluster")
}

func leaderElectionIdentity() string {
	hostname, err := os.Hostname()
	if err != nil {
		hostname = "ckic-manager"
	}
	return fmt.Sprintf("%s-%d", hostname, os.Getpid())
}

func serveHealthProbes(ctx context.Context, bindAddress string) error {
	if bindAddress == "" {
		return nil
	}
	listener, err := (&net.ListenConfig{}).Listen(ctx, "tcp", bindAddress)
	if err != nil {
		return fmt.Errorf("failed to start probe server: %w", err)
	}
	ok := func(w http.ResponseWriter, _ *http.Request) { _, _ = io.WriteString(w, "ok") }
	mux := http.NewServeMux()
	mux.HandleFunc("/healthz", ok)
	mux.HandleFunc("/readyz", ok)
	server := &http.Server{
		Handler:           mux,
		ReadHeaderTimeout: probeTimeout,
		ReadTimeout:       probeTimeout,
		WriteTimeout:      probeTimeout,
		IdleTimeout:       probeTimeout,
	}
	log.Info().Str("bindAddress", listener.Addr().String()).Msg("Serving health probes")
	context.AfterFunc(ctx, func() { _ = server.Close() })
	go func() {
		if err := server.Serve(listener); !errors.Is(err, http.ErrServerClosed) {
			log.Error().Err(err).Msg("Probe server stopped")
		}
	}()
	return nil
}

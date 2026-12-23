package caddy

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"slices"
	"strconv"
	"strings"
	"time"
)

const (
	adminPort           = 2019
	adminRequestTimeout = 30 * time.Second
	errorBodyLimit      = 1024
)

var (
	adminListen       = ":" + strconv.Itoa(adminPort)
	ErrConfigRejected = errors.New("configuration rejected")
	ErrLoadUncertain  = errors.New("configuration may still be applied")
	errOriginRefused  = fmt.Errorf("%w: admin origin refused", ErrConfigRejected)
)

type Admin struct {
	originKey   string
	forceReload bool
	client      *http.Client
}

func NewAdmin(originKey string, forceReload bool) *Admin {
	transport := http.DefaultTransport.(*http.Transport).Clone()
	transport.Proxy = nil
	transport.DisableKeepAlives = true
	return &Admin{
		originKey:   originKey,
		forceReload: forceReload,
		client:      &http.Client{Timeout: adminRequestTimeout, Transport: transport},
	}
}

func adminOrigin(originKey string) string {
	if originKey == "" {
		return ""
	}
	return "http://" + originKey + ".caddy-admin-api.ckic.cmld.ru"
}

func (a *Admin) BootstrapCaddyfile() string {
	if a.originKey == "" {
		return fmt.Sprintf("{\n\tadmin %s\n}\n", adminListen)
	}
	return fmt.Sprintf("{\n\tadmin %s {\n\t\torigins %s\n\t\tenforce_origin\n\t}\n}\n", adminListen, adminOrigin(a.originKey))
}

func (a *Admin) Load(ctx context.Context, pod Pod, caddyfile string) error {
	err := a.load(ctx, pod.IP, adminOrigin(a.originKey), caddyfile)
	if errors.Is(err, errOriginRefused) && pod.Origin != "" {
		return a.load(ctx, pod.IP, pod.Origin, caddyfile)
	}
	return err
}

func (a *Admin) load(ctx context.Context, podIP, origin, caddyfile string) error {
	adminURL := "http://" + net.JoinHostPort(podIP, strconv.Itoa(adminPort))
	body, err := a.post(ctx, adminURL+"/adapt", origin, "text/caddyfile", strings.NewReader(caddyfile))
	if err != nil {
		return err
	}
	var adaptation struct {
		Result json.RawMessage `json:"result"`
	}
	if err := json.Unmarshal(body, &adaptation); err != nil {
		return fmt.Errorf("invalid Caddy adaptation response: %w", err)
	}
	if err := a.checkAdminReachable(adaptation.Result); err != nil {
		return err
	}
	_, err = a.post(ctx, adminURL+"/load", origin, "application/json", bytes.NewReader(adaptation.Result))
	if err != nil && !errors.Is(err, ErrConfigRejected) {
		return fmt.Errorf("%w: %w", ErrLoadUncertain, err)
	}
	return err
}

func (a *Admin) checkAdminReachable(config json.RawMessage) error {
	var adapted struct {
		Admin struct {
			Listen        string   `json:"listen"`
			EnforceOrigin bool     `json:"enforce_origin"`
			Origins       []string `json:"origins"`
		} `json:"admin"`
	}
	if err := json.Unmarshal(config, &adapted); err != nil {
		return fmt.Errorf("invalid adapted Caddy config: %w", err)
	}
	admin := adapted.Admin
	if admin.Listen != adminListen {
		return fmt.Errorf("%w: merged Caddyfile must keep the admin endpoint on %s, got %q", ErrConfigRejected, adminListen, admin.Listen)
	}
	if a.originKey == "" && admin.EnforceOrigin {
		return fmt.Errorf("%w: merged Caddyfile enforces an admin origin, but no origin key is configured", ErrConfigRejected)
	}
	if a.originKey != "" && (!admin.EnforceOrigin || !slices.Contains(admin.Origins, adminOrigin(a.originKey))) {
		return fmt.Errorf("%w: merged Caddyfile must keep enforce_origin and the configured admin origin", ErrConfigRejected)
	}
	return nil
}

func (a *Admin) post(ctx context.Context, targetURL, origin, contentType string, payload io.Reader) ([]byte, error) {
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, targetURL, payload)
	if err != nil {
		return nil, err
	}
	req.Header.Set("Content-Type", contentType)
	if origin != "" {
		req.Header.Set("Origin", origin)
	}
	if a.forceReload && req.URL.Path == "/load" {
		req.Header.Set("Cache-Control", "must-revalidate")
	}
	resp, err := a.client.Do(req)
	if err != nil {
		return nil, fmt.Errorf("caddy %s request failed: %w", req.URL.Path, err)
	}
	defer func() { _ = resp.Body.Close() }()
	body, err := io.ReadAll(resp.Body)
	if err != nil {
		return nil, fmt.Errorf("failed to read Caddy %s response: %w", req.URL.Path, err)
	}
	if resp.StatusCode >= http.StatusOK && resp.StatusCode < http.StatusMultipleChoices {
		return body, nil
	}
	detail := string(body)
	for _, secret := range []string{origin, a.originKey} {
		if secret != "" {
			detail = strings.ReplaceAll(detail, secret, "<redacted>")
		}
	}
	failure := fmt.Sprintf("caddy %s returned HTTP %d: %s", req.URL.Path, resp.StatusCode, detail[:min(len(detail), errorBodyLimit)])
	if resp.StatusCode == http.StatusForbidden {
		return nil, fmt.Errorf("%w: %s", errOriginRefused, failure)
	}
	if resp.StatusCode >= http.StatusBadRequest && resp.StatusCode < http.StatusInternalServerError {
		return nil, fmt.Errorf("%w: %s", ErrConfigRejected, failure)
	}
	return nil, errors.New(failure)
}

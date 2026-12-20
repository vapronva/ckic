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
	alternateAdminPort  = 2020
	adminPortFlag       = "--ckic-admin-port"
	adminRequestTimeout = 30 * time.Second
	errorBodyLimit      = 1024
)

var (
	adminListen       = ":" + strconv.Itoa(adminPort)
	ErrConfigRejected = errors.New("configuration rejected")
)

type Admin struct {
	originKey   string
	forceReload bool
	client      *http.Client
}

func NewAdmin(originKey string, forceReload bool) *Admin {
	transport := http.DefaultTransport.(*http.Transport).Clone()
	transport.Proxy = nil
	return &Admin{
		originKey:   originKey,
		forceReload: forceReload,
		client:      &http.Client{Transport: transport},
	}
}

func adminOrigin(originKey string) string {
	return "http://" + originKey + ".caddy-admin-api.ckic.cmld.ru"
}

func (a *Admin) BootstrapAdmin() string {
	if a.originKey == "" {
		return fmt.Sprintf("{\n\tadmin %s\n}\n", adminListen)
	}
	return fmt.Sprintf("{\n\tadmin %s {\n\t\torigins %s\n\t\tenforce_origin\n\t}\n}\n", adminListen, adminOrigin(a.originKey))
}

func (a *Admin) BootstrapCaddyfile() string {
	admin := a.BootstrapAdmin()
	if a.originKey == "" {
		return admin
	}
	return strings.TrimSuffix(admin, "}\n") + `	log {
		format filter {
			wrap json
			fields {
				origins delete
				headers>Origin delete
				headers>Referer delete
			}
		}
	}
}
`
}

func (a *Admin) Load(ctx context.Context, pod Pod, caddyfile string) error {
	if pod.Overlap {
		_, err := a.post(ctx, pod, "/load", "text/caddyfile", strings.NewReader(caddyfile))
		return err
	}
	body, err := a.post(ctx, pod, "/adapt", "text/caddyfile", strings.NewReader(caddyfile))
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
	_, err = a.post(ctx, pod, "/load", "application/json", bytes.NewReader(adaptation.Result))
	return err
}

func (a *Admin) checkAdminReachable(config json.RawMessage) error {
	var adapted struct {
		Admin struct {
			Disabled      bool     `json:"disabled"`
			Listen        string   `json:"listen"`
			EnforceOrigin bool     `json:"enforce_origin"`
			Origins       []string `json:"origins"`
		} `json:"admin"`
	}
	if err := json.Unmarshal(config, &adapted); err != nil {
		return fmt.Errorf("invalid adapted Caddy config: %w", err)
	}
	admin := adapted.Admin
	if admin.Disabled || admin.Listen != adminListen {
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

func (a *Admin) post(ctx context.Context, pod Pod, path, contentType string, payload io.Reader) ([]byte, error) {
	adminURL := "http://" + net.JoinHostPort(pod.IP, strconv.Itoa(int(pod.AdminPort)))
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, adminURL+path, payload)
	if err != nil {
		return nil, err
	}
	req.Header.Set("Content-Type", contentType)
	if a.originKey != "" {
		req.Header.Set("Origin", adminOrigin(a.originKey))
	}
	if a.forceReload && req.URL.Path == "/load" {
		req.Header.Set("Cache-Control", "must-revalidate")
	}
	if !pod.Overlap {
		ctx, cancel := context.WithTimeout(ctx, adminRequestTimeout)
		defer cancel()
		req = req.WithContext(ctx)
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
	if a.originKey != "" {
		detail = strings.ReplaceAll(detail, a.originKey, "<redacted>")
	}
	failure := fmt.Sprintf("caddy %s returned HTTP %d: %s", req.URL.Path, resp.StatusCode, detail[:min(len(detail), errorBodyLimit)])
	retryLoad := pod.awaitingConfig && path == "/load" && resp.StatusCode == http.StatusBadRequest
	if !retryLoad && resp.StatusCode >= http.StatusBadRequest && resp.StatusCode < http.StatusInternalServerError {
		return nil, fmt.Errorf("%w: %s", ErrConfigRejected, failure)
	}
	return nil, errors.New(failure)
}

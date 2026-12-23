package caddy

import (
	"context"
	"errors"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
)

func TestLoadPushesAdaptedJSON(t *testing.T) {
	t.Parallel()
	const reachable = `{"admin":{"listen":":2019","enforce_origin":true,"origins":["http://key.caddy-admin-api.ckic.cmld.ru"]},"apps":{}}`
	for _, test := range []struct {
		name, adaptation        string
		adaptStatus, loadStatus int
		forceReload             bool
		wantLoads               int32
		wantError, wantRejected bool
	}{
		{"success", `{"result":` + reachable + `,"warnings":[{"message":"warning"}]}`, 200, 200, true, 1, false, false},
		{"success without forced reload", `{"result":` + reachable + `}`, 200, 200, false, 1, false, false},
		{"load failure", `{"result":` + reachable + `}`, 200, 400, true, 1, true, true},
		{"load unavailable", `{"result":` + reachable + `}`, 200, 503, true, 1, true, false},
		{"adapt failure", `{"error":"bad config"}`, 400, 200, true, 0, true, true},
		{"origin refused", `{"error":"client is not allowed to access from origin 'http://key.caddy-admin-api.ckic.cmld.ru'"}`, 403, 200, true, 0, true, true},
		{"missing result", `{"warnings":[]}`, 200, 200, true, 0, true, false},
		{"null result", `{"result":null}`, 200, 200, true, 0, true, true},
		{"admin on loopback", `{"result":{"apps":{}}}`, 200, 200, true, 0, true, true},
		{"admin origin dropped", `{"result":{"admin":{"listen":":2019"},"apps":{}}}`, 200, 200, true, 0, true, true},
		{"admin origin not enforced", `{"result":{"admin":{"listen":":2019","origins":["http://key.caddy-admin-api.ckic.cmld.ru"]},"apps":{}}}`, 200, 200, true, 0, true, true},
	} {
		t.Run(test.name, func(t *testing.T) {
			t.Parallel()
			var loads atomic.Int32
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, request *http.Request) {
				if request.Header.Get("Origin") != "http://key.caddy-admin-api.ckic.cmld.ru" {
					t.Error("missing admin Origin")
				}
				body, err := io.ReadAll(request.Body)
				if err != nil {
					t.Error(err)
				}
				switch request.URL.Path {
				case "/adapt":
					if request.Method != http.MethodPost || request.Header.Get("Content-Type") != "text/caddyfile" || string(body) != "config" {
						t.Errorf("unexpected adapt request: %s %s %q", request.Method, request.Header.Get("Content-Type"), body)
					}
					if request.Header.Get("Cache-Control") != "" {
						t.Error("adapt request forces reload")
					}
					w.WriteHeader(test.adaptStatus)
					_, _ = io.WriteString(w, test.adaptation)
				case "/load":
					loads.Add(1)
					if request.Method != http.MethodPost || request.Header.Get("Content-Type") != "application/json" || string(body) != reachable {
						t.Errorf("unexpected load request: %s %s %q", request.Method, request.Header.Get("Content-Type"), body)
					}
					if forced := request.Header.Get("Cache-Control") == "must-revalidate"; forced != test.forceReload {
						t.Errorf("load forces reload = %v, want %v", forced, test.forceReload)
					}
					w.WriteHeader(test.loadStatus)
				default:
					t.Errorf("unexpected admin path: %s", request.URL.Path)
					w.WriteHeader(http.StatusNotFound)
				}
			}))
			defer server.Close()
			transport := &http.Transport{DialContext: func(ctx context.Context, network, _ string) (net.Conn, error) {
				return (&net.Dialer{}).DialContext(ctx, network, strings.TrimPrefix(server.URL, "http://"))
			}}
			defer transport.CloseIdleConnections()
			admin := NewAdmin("key", test.forceReload)
			admin.client.Transport = transport
			err := admin.Load(t.Context(), Pod{IP: "192.0.2.1"}, "config")
			if (err != nil) != test.wantError || errors.Is(err, ErrConfigRejected) != test.wantRejected {
				t.Fatalf("Load = %v, want error=%v rejected=%v", err, test.wantError, test.wantRejected)
			}
			if uncertain := test.wantError && !test.wantRejected && test.wantLoads == 1; errors.Is(err, ErrLoadUncertain) != uncertain {
				t.Fatalf("Load = %v, want uncertain=%v", err, uncertain)
			}
			if loads.Load() != test.wantLoads {
				t.Fatalf("loads = %d, want %d", loads.Load(), test.wantLoads)
			}
			if err != nil && strings.Contains(err.Error(), "key") {
				t.Fatalf("error leaked the admin origin key: %v", err)
			}
			if test.loadStatus == http.StatusBadRequest && (err == nil || !strings.Contains(err.Error(), "400")) {
				t.Fatalf("load failure status was lost: %v", err)
			}
		})
	}
}

func TestLoadUsesThePodsOriginWhenTheConfiguredOneIsRefused(t *testing.T) {
	t.Parallel()
	const enforced = `{"admin":{"listen":":2019","enforce_origin":true,"origins":["http://new.caddy-admin-api.ckic.cmld.ru"]}}`
	for _, test := range []struct{ name, key, config, accepts, podOrigin, wantLoads string }{
		{"pod started with the previous key", "new", enforced, adminOrigin("old"), adminOrigin("old"), "/adapt /load"},
		{"process already on the new key", "new", enforced, adminOrigin("new"), adminOrigin("old"), "/adapt /load"},
		{"key removed", "", `{"admin":{"listen":":2019"}}`, adminOrigin("old"), adminOrigin("old"), "/adapt /load"},
		{"neither key", "new", enforced, adminOrigin("other"), adminOrigin("old"), ""},
		{"pod without a key", "new", enforced, adminOrigin("old"), "", ""},
	} {
		t.Run(test.name, func(t *testing.T) {
			t.Parallel()
			var accepted []string
			admin := NewAdmin(test.key, false)
			admin.client.Transport = roundTrip(func(request *http.Request) *http.Response {
				recorder := httptest.NewRecorder()
				if request.Header.Get("Origin") != test.accepts {
					http.Error(recorder, "client is not allowed to access from origin '"+request.Header.Get("Origin")+"'", http.StatusForbidden)
					return recorder.Result()
				}
				accepted = append(accepted, request.URL.Path)
				_, _ = io.WriteString(recorder, `{"result":`+test.config+`}`)
				return recorder.Result()
			})
			err := admin.Load(t.Context(), Pod{IP: "192.0.2.1", Origin: test.podOrigin}, "config")
			if got := strings.Join(accepted, " "); got != test.wantLoads || (err != nil) != (test.wantLoads == "") {
				t.Fatalf("accepted %q with %v, want %q", got, err, test.wantLoads)
			}
			if err != nil && (!errors.Is(err, ErrConfigRejected) || strings.Contains(err.Error(), "http://")) {
				t.Fatalf("unexpected error: %v", err)
			}
		})
	}
}

type roundTrip func(*http.Request) *http.Response

func (r roundTrip) RoundTrip(request *http.Request) (*http.Response, error) {
	return r(request), nil
}

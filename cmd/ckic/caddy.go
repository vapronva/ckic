package main

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"os"
	"os/exec"
	"time"

	"github.com/rs/zerolog/log"
	"golang.org/x/sys/unix"
)

const (
	loadTimeout  = 2 * time.Minute
	frozenAfter  = 10 * time.Second
	adminAddress = "http://127.0.0.1"
)

type rejection string

func (r rejection) Error() string { return string(r) }

type caddy struct {
	*exec.Cmd
	exited  chan struct{}
	sockets []socket
}

var admin = &http.Client{Transport: &http.Transport{DisableKeepAlives: true, DialContext: dialAdmin}}

func dialAdmin(ctx context.Context, _, _ string) (net.Conn, error) {
	return new(net.Dialer).DialContext(ctx, "unix", adminSocket)
}

func startCaddy(command []string) (*caddy, error) {
	_ = os.Remove(adminSocket)
	c := &caddy{Cmd: exec.CommandContext(context.Background(), command[0], command[1:]...), exited: make(chan struct{})}
	output := &lineWriter{Writer: stdout}
	c.Stdout, c.Stderr = output, output
	c.Env = append(os.Environ(), "CADDY_ADMIN=unix/"+adminSocket)
	if err := c.Start(); err != nil {
		return nil, err
	}
	go func() {
		err := c.Wait()
		log.Info().AnErr("status", err).Int("pid", c.Process.Pid).Msg("Caddy exited")
		close(c.exited)
	}()
	go c.watch()
	for {
		if _, err := os.Stat(adminSocket); err == nil {
			return c, nil
		}
		select {
		case <-c.exited:
			return c, nil
		case <-time.After(10 * time.Millisecond):
		}
	}
}

func (c *caddy) crashed() bool {
	select {
	case <-c.exited:
		return c.ProcessState.Exited()
	case <-time.After(time.Second):
		return false
	}
}

func (c *caddy) watch() {
	for answered := time.Now(); ; {
		select {
		case <-c.exited:
			return
		case <-time.After(time.Second):
		}
		if answers() {
			answered = time.Now()
		}
		if time.Since(answered) > frozenAfter {
			log.Error().Msg("Caddy does not answer; killing it")
			_ = c.Process.Kill()
		}
	}
}

func answers() bool {
	ctx, cancel := context.WithTimeout(context.Background(), frozenAfter)
	defer cancel()
	_, err := call(ctx, http.MethodHead, "/", nil)
	return err == nil
}

func call(ctx context.Context, method, path string, body []byte) ([]byte, error) {
	req, err := http.NewRequestWithContext(ctx, method, adminAddress+path, bytes.NewReader(body))
	if err != nil {
		return nil, err
	}
	req.Header.Set("Content-Type", "text/caddyfile")
	req.Header.Set("Cache-Control", "must-revalidate")
	resp, err := admin.Do(req)
	if err != nil {
		return nil, err
	}
	defer func() { _ = resp.Body.Close() }()
	answer, err := io.ReadAll(resp.Body)
	if err == nil && resp.StatusCode >= http.StatusBadRequest && method != http.MethodHead {
		var failure struct{ Error string }
		if json.Unmarshal(answer, &failure) == nil && failure.Error != "" {
			return nil, rejection(failure.Error)
		}
		return nil, rejection(fmt.Sprintf("%s: %s", resp.Status, bytes.TrimSpace(answer)))
	}
	return answer, err
}

func (c *caddy) load(config string) error {
	ctx, cancel := context.WithTimeout(context.Background(), loadTimeout)
	defer cancel()
	_, err := call(ctx, http.MethodPost, "/load", []byte(config))
	if errors.Is(err, io.EOF) && answers() {
		return rejection("it makes Caddy panic, see the log of its pod")
	}
	if err != nil {
		return err
	}
	c.hold()
	return nil
}

func (c *caddy) closeStream() (left int, err error) {
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	answer, err := call(ctx, http.MethodDelete, "/reverse_proxy/streams", nil)
	if err != nil {
		return 0, err
	}
	var streams struct{ Open int }
	err = json.Unmarshal(answer, &streams)
	return streams.Open, err
}

func (c *caddy) terminate() { _ = c.Process.Signal(unix.SIGTERM) }

package main

import (
	"context"
	"errors"
	"net"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"time"

	"github.com/rs/zerolog/log"
	"golang.org/x/sys/unix"
)

const servingSocket = "@ckic-serving-"

type presence struct {
	*net.UnixConn
	id   string
	lock *os.File
}

func announce() (*presence, error) {
	lock, err := servingLock()
	if err != nil {
		return nil, err
	}
	id := strconv.FormatInt(time.Now().UnixNano(), 10)
	socket, err := net.ListenUnixgram("unixgram", &net.UnixAddr{Name: servingSocket + id, Net: "unixgram"})
	if err != nil {
		return nil, err
	}
	return &presence{socket, id, lock}, unix.Flock(int(lock.Fd()), unix.LOCK_SH)
}

func servingLock() (*os.File, error) {
	return os.OpenFile(filepath.Join(stateDir, "serving"), os.O_CREATE|os.O_RDWR, 0o600)
}

func awaitDeletion(ctx context.Context) error {
	lock, err := servingLock()
	if err != nil {
		return err
	}
	defer func() { _ = lock.Close() }()
	for told := false; ; told = true {
		if err := unix.Flock(int(lock.Fd()), unix.LOCK_EX|unix.LOCK_NB); !errors.Is(err, unix.EWOULDBLOCK) {
			return err
		}
		if !told {
			log.Info().Msg("Waiting until the pod that serves this node is deleted")
		}
		select {
		case <-ctx.Done():
			return nil
		case <-time.After(tick):
		}
	}
}

func (p *presence) leave() {
	_ = p.Close()
	_ = p.lock.Close()
}

func (p *presence) other() (newest string) {
	sockets, _ := os.ReadFile("/proc/net/unix")
	for line := range strings.Lines(string(sockets)) {
		if _, id, serving := strings.Cut(strings.TrimSpace(line), servingSocket); serving && id != p.id {
			newest = max(newest, id)
		}
	}
	return newest
}

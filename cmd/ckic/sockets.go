package main

import (
	"bufio"
	"errors"
	"fmt"
	"math"
	"os"
	"slices"
	"strconv"
	"strings"
	"unsafe"

	"github.com/rs/zerolog/log"
	"golang.org/x/sys/unix"
)

type socket struct {
	fd   int
	udp  bool
	port int
}

func (s socket) listens() bool { return option(s.fd, unix.SO_ACCEPTCONN) == 1 }

func (s socket) listeners() (n int) {
	table := "/proc/net/tcp"
	if option(s.fd, unix.SO_DOMAIN) == unix.AF_INET6 {
		table = "/proc/net/tcp6"
	}
	file, err := os.Open(table)
	if err != nil {
		return 0
	}
	defer func() { _ = file.Close() }()
	lines := bufio.NewScanner(file)
	lines.Scan()
	for lines.Scan() {
		columns := strings.Fields(lines.Text())
		if columns[3] != "0A" {
			break
		}
		if strings.HasSuffix(columns[1], fmt.Sprintf(":%04X", s.port)) {
			n++
		}
	}
	return n
}

func (c *caddy) each(visit func(fd int) bool) (alive bool) {
	pidfd, err := unix.PidfdOpen(c.Process.Pid, 0)
	if err != nil {
		return false
	}
	defer func() { _ = unix.Close(pidfd) }()
	dir := fmt.Sprintf("/proc/%d/fd/", c.Process.Pid)
	entries, _ := os.ReadDir(dir)
	for _, entry := range entries {
		number, _ := strconv.Atoi(entry.Name())
		if link, _ := os.Readlink(dir + entry.Name()); !strings.HasPrefix(link, "socket:") {
			continue
		}
		fd, err := unix.PidfdGetfd(pidfd, number, 0)
		if errors.Is(err, unix.EBADF) {
			continue
		}
		if err != nil {
			log.Error().Err(err).Msg("Copying a socket of Caddy")
			continue
		}
		if !visit(fd) {
			_ = unix.Close(fd)
		}
	}
	return len(entries) > 0
}

func localPort(address unix.Sockaddr, err error) int {
	switch address := address.(type) {
	case *unix.SockaddrInet4:
		return address.Port
	case *unix.SockaddrInet6:
		return address.Port
	}
	return 0
}

func option(fd, name int) int {
	value, _ := unix.GetsockoptInt(fd, unix.SOL_SOCKET, name)
	return value
}

func (c *caddy) hold() {
	old := c.sockets
	c.sockets = nil
	alive := c.each(func(fd int) bool {
		s := socket{fd: fd, udp: option(fd, unix.SO_TYPE) == unix.SOCK_DGRAM, port: localPort(unix.Getsockname(fd))}
		if s.port == 0 || option(fd, unix.SO_REUSEPORT) == 0 || !s.udp && !s.listens() {
			return false
		}
		c.sockets = append(c.sockets, s)
		return true
	})
	if !alive {
		c.sockets = old
		return
	}
	release(old)
}

func release(sockets []socket) {
	for _, s := range sockets {
		_ = unix.Close(s.fd)
	}
}

func (c *caddy) preferOldest() { c.prefer(func(socket) int { return 0 }) }

func (c *caddy) preferNewest() { c.prefer(func(s socket) int { return s.listeners() - 1 }) }

func (c *caddy) prefer(listener func(socket) int) {
	for _, s := range c.sockets {
		if s.udp || !s.listens() {
			continue
		}
		program := unix.SockFprog{Len: 1, Filter: &unix.SockFilter{Code: unix.BPF_RET | unix.BPF_K, K: uint32(listener(s))}}
		if err := unix.SetsockoptSockFprog(s.fd, unix.SOL_SOCKET, unix.SO_ATTACH_REUSEPORT_CBPF, &program); err != nil {
			log.Error().Err(err).Msg("Choosing the Caddy that gets new connections")
		}
	}
}

func (c *caddy) stopListening() {
	c.preferOldest()
	for _, s := range c.sockets {
		if !s.udp {
			if s.listens() {
				_ = unix.Shutdown(s.fd, unix.SHUT_RDWR)
			}
			continue
		}
		var nowhere unix.Sockaddr = &unix.SockaddrInet4{Port: 9, Addr: [4]byte{127, 0, 0, 1}}
		if option(s.fd, unix.SO_DOMAIN) == unix.AF_INET6 {
			nowhere = &unix.SockaddrInet6{Port: 9, Addr: [16]byte{15: 1}}
		}
		if err := unix.Connect(s.fd, nowhere); err != nil {
			log.Error().Err(err).Msg("Leaving a shared UDP port")
		}
	}
}

func (c *caddy) anyoneListens() bool {
	return slices.ContainsFunc(c.sockets, func(s socket) bool { return !s.udp && s.listeners() > 0 })
}

func (c *caddy) listenAgain() {
	anyone := unix.RawSockaddr{Family: unix.AF_UNSPEC}
	for _, s := range c.sockets {
		if !s.udp {
			_ = unix.Listen(s.fd, math.MaxUint16)
			continue
		}
		_, _, _ = unix.Syscall(unix.SYS_CONNECT, uintptr(s.fd), uintptr(unsafe.Pointer(&anyone)), unsafe.Sizeof(anyone))
	}
}

func (c *caddy) clients() (n int) {
	ports := map[int]bool{}
	for _, s := range c.sockets {
		ports[s.port] = true
	}
	c.each(func(fd int) bool {
		if _, err := unix.Getpeername(fd); err == nil && option(fd, unix.SO_TYPE) == unix.SOCK_STREAM && ports[localPort(unix.Getsockname(fd))] {
			n++
		}
		return false
	})
	return n
}

//go:build linux

package gateway

import (
	"context"
	"net"
	"sync"
	"syscall"
)

type epollWatch struct {
	fd           int
	isTLS        bool
	peekTLS      *peekableTLSConn
	onDisconnect func()

	mu      sync.Mutex
	stopped bool
	fired   bool
}

type epollReactor struct {
	epfd    int
	mu      sync.Mutex
	watches map[int]*epollWatch
}

var (
	sharedEpollOnce    sync.Once
	sharedEpollReactor *epollReactor
)

func getEpollReactor() *epollReactor {
	sharedEpollOnce.Do(func() {
		epfd, err := syscall.EpollCreate1(syscall.EPOLL_CLOEXEC)
		if err != nil {
			return
		}
		r := &epollReactor{
			epfd:    epfd,
			watches: make(map[int]*epollWatch),
		}
		go r.loop()
		sharedEpollReactor = r
	})
	return sharedEpollReactor
}

func (r *epollReactor) add(fd int, w *epollWatch) error {
	r.mu.Lock()
	r.watches[fd] = w
	ev := syscall.EpollEvent{
		Events: syscall.EPOLLRDHUP | syscall.EPOLLHUP | syscall.EPOLLERR | syscall.EPOLLIN,
		Fd:     int32(fd),
	}
	err := syscall.EpollCtl(r.epfd, syscall.EPOLL_CTL_ADD, fd, &ev)
	if err != nil {
		delete(r.watches, fd)
	}
	r.mu.Unlock()
	return err
}

func (r *epollReactor) remove(fd int, w *epollWatch) {
	r.mu.Lock()
	if cur, ok := r.watches[fd]; ok && cur == w {
		delete(r.watches, fd)
		_ = syscall.EpollCtl(r.epfd, syscall.EPOLL_CTL_DEL, fd, nil)
	}
	r.mu.Unlock()
}

func (r *epollReactor) loop() {
	events := make([]syscall.EpollEvent, 128)
	var peekBuf [1]byte
	for {
		n, err := syscall.EpollWait(r.epfd, events, -1)
		if err != nil {
			if err == syscall.EINTR {
				continue
			}
			return
		}
		for i := 0; i < n; i++ {
			ev := events[i]
			fd := int(ev.Fd)

			r.mu.Lock()
			w := r.watches[fd]
			r.mu.Unlock()
			if w == nil {
				continue
			}

			w.mu.Lock()
			if w.stopped || w.fired {
				w.mu.Unlock()
				continue
			}

			disconnected := false
			if ev.Events&(syscall.EPOLLRDHUP|syscall.EPOLLHUP|syscall.EPOLLERR) != 0 {
				disconnected = true
			} else if ev.Events&syscall.EPOLLIN != 0 {
				if w.peekTLS != nil {
					disc, hasData := w.peekTLS.PeekCloseNotify()
					if disc {
						disconnected = true
					} else if hasData {
						modEv := syscall.EpollEvent{
							Events: syscall.EPOLLRDHUP | syscall.EPOLLHUP | syscall.EPOLLERR,
							Fd:     int32(w.fd),
						}
						_ = syscall.EpollCtl(r.epfd, syscall.EPOLL_CTL_MOD, w.fd, &modEv)
					}
				} else {
					pn, _, rerr := syscall.Recvfrom(w.fd, peekBuf[:], syscall.MSG_PEEK|syscall.MSG_DONTWAIT)
					if rerr == nil {
						if pn == 0 {
							disconnected = true
						} else if w.isTLS && peekBuf[0] == 0x15 {
							// TLS 1.2 Alert record (close_notify / fatal alert)
							disconnected = true
						} else {
							// Pipelined data present: disarm EPOLLIN so level-triggered epoll does not spin,
							// while keeping EPOLLRDHUP|EPOLLHUP|EPOLLERR armed for peer close/reset.
							modEv := syscall.EpollEvent{
								Events: syscall.EPOLLRDHUP | syscall.EPOLLHUP | syscall.EPOLLERR,
								Fd:     int32(w.fd),
							}
							_ = syscall.EpollCtl(r.epfd, syscall.EPOLL_CTL_MOD, w.fd, &modEv)
						}
					} else if rerr != syscall.EAGAIN && rerr != syscall.EWOULDBLOCK && rerr != syscall.EINTR {
						disconnected = true
					}
				}
			}

			if disconnected {
				w.fired = true
				w.onDisconnect()
				w.mu.Unlock()
				r.remove(fd, w)
			} else {
				w.mu.Unlock()
			}
		}
	}
}

func watchClientDisconnectPlatform(ctx context.Context, client net.Conn, onDisconnect func()) func() {
	rc := extractRawConn(client)
	if rc == nil {
		return func() {}
	}
	r := getEpollReactor()
	if r == nil {
		return watchClientDisconnectFallback(ctx, rc, onDisconnect)
	}

	fd := -1
	ctrlErr := rc.Control(func(fdPtr uintptr) {
		fd = int(fdPtr)
	})
	if ctrlErr != nil || fd < 0 {
		return watchClientDisconnectFallback(ctx, rc, onDisconnect)
	}

	ptls, _ := client.(*peekableTLSConn)
	w := &epollWatch{
		fd:           fd,
		isTLS:        isTLSConn(client),
		peekTLS:      ptls,
		onDisconnect: onDisconnect,
	}
	if err := r.add(fd, w); err != nil {
		return watchClientDisconnectFallback(ctx, rc, onDisconnect)
	}

	var stopOnce sync.Once
	stopWatch := func() {
		stopOnce.Do(func() {
			w.mu.Lock()
			w.stopped = true
			w.mu.Unlock()
			r.remove(fd, w)
		})
	}
	stopAfter := context.AfterFunc(ctx, stopWatch)
	return func() {
		stopAfter()
		stopWatch()
	}
}

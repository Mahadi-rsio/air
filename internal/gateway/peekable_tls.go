package gateway

import (
	"crypto/tls"
	"io"
	"net"
	"sync"
	"time"
)

const maxPeekTLSBuf = 16384

// peekableTLSConn wraps *tls.Conn to allow the Linux epoll reactor to safely
// detect TLS 1.3 encrypted close_notify (0x17) and TLS 1.2 alerts (0x15) via
// a short-deadline Read, buffering up to 16KB of pipelined PG data so EPOLLIN
// can remain armed until close_notify arrives.
type peekableTLSConn struct {
	*tls.Conn
	readMu sync.Mutex // serializes Read / PeekCloseNotify on *tls.Conn
	bufMu  sync.Mutex
	buf    []byte
	sawEOF bool
}

func newPeekableTLSConn(c *tls.Conn) *peekableTLSConn {
	if c == nil {
		return nil
	}
	return &peekableTLSConn{Conn: c}
}

func (p *peekableTLSConn) NetConn() net.Conn {
	if p == nil || p.Conn == nil {
		return nil
	}
	return p.Conn.NetConn()
}

func (p *peekableTLSConn) Read(b []byte) (int, error) {
	if len(b) == 0 {
		return 0, nil
	}
	p.bufMu.Lock()
	if len(p.buf) > 0 {
		n := copy(b, p.buf)
		if n == len(p.buf) {
			p.buf = p.buf[:0]
		} else {
			p.buf = p.buf[n:]
		}
		p.bufMu.Unlock()
		return n, nil
	}
	if p.sawEOF {
		p.bufMu.Unlock()
		return 0, io.EOF
	}
	p.bufMu.Unlock()

	p.readMu.Lock()
	defer p.readMu.Unlock()

	p.bufMu.Lock()
	if len(p.buf) > 0 {
		n := copy(b, p.buf)
		if n == len(p.buf) {
			p.buf = p.buf[:0]
		} else {
			p.buf = p.buf[n:]
		}
		p.bufMu.Unlock()
		return n, nil
	}
	if p.sawEOF {
		p.bufMu.Unlock()
		return 0, io.EOF
	}
	p.bufMu.Unlock()

	return p.Conn.Read(b)
}

// PeekCloseNotify performs a short-deadline TLS read to detect TLS close_notify
// (io.EOF / fatal error), buffering up to 16KB of pipelined PG data. It returns
// bufferFull=true only when the 16KB buffer is full so EPOLLIN can be disarmed.
func (p *peekableTLSConn) PeekCloseNotify() (disconnected bool, bufferFull bool) {
	if p == nil || p.Conn == nil {
		return true, false
	}
	p.bufMu.Lock()
	if p.sawEOF {
		p.bufMu.Unlock()
		return true, false
	}
	if len(p.buf) >= maxPeekTLSBuf {
		p.bufMu.Unlock()
		return false, true
	}
	p.bufMu.Unlock()

	if !p.readMu.TryLock() {
		// Another goroutine (e.g. COPY IN) is actively reading from the TLS conn.
		return false, false
	}
	defer p.readMu.Unlock()

	var tmp [4096]byte
	for {
		p.bufMu.Lock()
		if p.sawEOF {
			p.bufMu.Unlock()
			return true, false
		}
		rem := maxPeekTLSBuf - len(p.buf)
		p.bufMu.Unlock()
		if rem <= 0 {
			return false, true
		}
		readMax := len(tmp)
		if rem < readMax {
			readMax = rem
		}

		_ = p.Conn.SetReadDeadline(time.Now().Add(2 * time.Millisecond))
		n, err := p.Conn.Read(tmp[:readMax])
		_ = p.Conn.SetReadDeadline(time.Time{})

		if n > 0 {
			p.bufMu.Lock()
			p.buf = append(p.buf, tmp[:n]...)
			full := len(p.buf) >= maxPeekTLSBuf
			p.bufMu.Unlock()
			if err == io.EOF {
				p.bufMu.Lock()
				p.sawEOF = true
				p.bufMu.Unlock()
				return true, false
			}
			if full {
				return false, true
			}
			continue
		}
		if err == io.EOF {
			p.bufMu.Lock()
			p.sawEOF = true
			p.bufMu.Unlock()
			return true, false
		}
		if ne, ok := err.(net.Error); ok && ne.Timeout() {
			return false, false
		}
		if err != nil {
			return true, false
		}
		return false, false
	}
}

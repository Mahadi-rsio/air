package autoscaler

import (
	"bufio"
	"crypto/subtle"
	"encoding/json"
	"log"
	"net"
	"strings"
	"sync"
	"time"
)

// SocketMetricsFrame is a newline-delimited JSON telemetry frame pushed by air-server
// over a persistent TCP socket connection.
type SocketMetricsFrame struct {
	Token         string `json:"token,omitempty"`
	MachineID     string `json:"machine_id"`
	Host          string `json:"host,omitempty"`
	ActiveTenants int    `json:"active_tenants"`
	Memory        struct {
		UsedBytes  uint64  `json:"used_bytes"`
		TotalBytes uint64  `json:"total_bytes"`
		UtilPct    float64 `json:"util_pct"`
	} `json:"memory"`
	TsMs int64 `json:"ts_ms,omitempty"`
}

type socketSample struct {
	metrics    *GatewayMetrics
	receivedAt time.Time
}

// SocketMetricsHub stores the latest socket-pushed metrics per machine ID and
// notifies the autoscaler loop when threshold crossings occur.
type SocketMetricsHub struct {
	mu           sync.RWMutex
	samples      map[string]socketSample
	activeConns  int
	thresholdPct float64
	notifyCh     chan struct{}
}

// NewSocketMetricsHub constructs a SocketMetricsHub.
func NewSocketMetricsHub(thresholdPct float64) *SocketMetricsHub {
	if thresholdPct <= 0 {
		thresholdPct = 70
	}
	return &SocketMetricsHub{
		samples:      make(map[string]socketSample),
		thresholdPct: thresholdPct,
		notifyCh:     make(chan struct{}, 1),
	}
}

// NotifyCh returns a channel signaled when a pushed frame crosses or sustains high memory.
func (h *SocketMetricsHub) NotifyCh() <-chan struct{} {
	return h.notifyCh
}

// ConnectedCount returns the number of currently open telemetry socket connections.
func (h *SocketMetricsHub) ConnectedCount() int {
	h.mu.RLock()
	defer h.mu.RUnlock()
	return h.activeConns
}

func (h *SocketMetricsHub) incrConns(delta int) {
	h.mu.Lock()
	h.activeConns += delta
	if h.activeConns < 0 {
		h.activeConns = 0
	}
	h.mu.Unlock()
}

// Record updates the latest pushed metrics for a machine and signals NotifyCh if >= threshold.
func (h *SocketMetricsHub) Record(frame SocketMetricsFrame, now time.Time) {
	if frame.MachineID == "" {
		return
	}
	gm := &GatewayMetrics{
		ActiveTenants: frame.ActiveTenants,
	}
	gm.Memory.UsedBytes = frame.Memory.UsedBytes
	gm.Memory.TotalBytes = frame.Memory.TotalBytes
	gm.Memory.UtilPct = frame.Memory.UtilPct

	h.mu.Lock()
	h.samples[frame.MachineID] = socketSample{metrics: gm, receivedAt: now}
	h.mu.Unlock()

	if frame.Memory.UtilPct >= h.thresholdPct {
		select {
		case h.notifyCh <- struct{}{}:
		default:
		}
	}
}

// GetFresh returns the latest socket-pushed metrics for machineID if newer than maxAge.
func (h *SocketMetricsHub) GetFresh(machineID string, maxAge time.Duration) (*GatewayMetrics, bool) {
	h.mu.RLock()
	defer h.mu.RUnlock()
	s, ok := h.samples[machineID]
	if !ok || s.metrics == nil {
		return nil, false
	}
	if maxAge > 0 && time.Since(s.receivedAt) > maxAge {
		return nil, false
	}
	return s.metrics, true
}

// SocketServer accepts persistent TCP connections from air-server instances for push metrics.
type SocketServer struct {
	addr          string
	internalToken string
	hub           *SocketMetricsHub

	mu  sync.Mutex
	ln  net.Listener
	wg  sync.WaitGroup
	err error
}

// NewSocketServer creates a SocketServer listening on addr.
func NewSocketServer(addr, internalToken string, hub *SocketMetricsHub) *SocketServer {
	return &SocketServer{
		addr:          addr,
		internalToken: internalToken,
		hub:           hub,
	}
}

// Start binds and begins accepting persistent telemetry socket connections.
func (s *SocketServer) Start() error {
	ln, err := net.Listen("tcp", s.addr)
	if err != nil {
		return err
	}
	s.mu.Lock()
	s.ln = ln
	s.mu.Unlock()

	s.wg.Add(1)
	go s.acceptLoop(ln)
	return nil
}

// Addr returns the bound listener address.
func (s *SocketServer) Addr() string {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.ln != nil {
		return s.ln.Addr().String()
	}
	return s.addr
}

// Stop closes the listener and waits for active handlers.
func (s *SocketServer) Stop() {
	s.mu.Lock()
	ln := s.ln
	s.ln = nil
	s.mu.Unlock()
	if ln != nil {
		_ = ln.Close()
	}
	s.wg.Wait()
}

func (s *SocketServer) acceptLoop(ln net.Listener) {
	defer s.wg.Done()
	for {
		conn, err := ln.Accept()
		if err != nil {
			return
		}
		s.wg.Add(1)
		go s.handleConn(conn)
	}
}

func (s *SocketServer) handleConn(conn net.Conn) {
	defer s.wg.Done()
	defer conn.Close()
	s.hub.incrConns(1)
	defer s.hub.incrConns(-1)

	if tc, ok := conn.(*net.TCPConn); ok {
		_ = tc.SetKeepAlive(true)
		_ = tc.SetKeepAlivePeriod(15 * time.Second)
	}

	scanner := bufio.NewScanner(conn)
	scanner.Buffer(make([]byte, 0, 16*1024), 64*1024)
	authed := s.internalToken == ""
	var machineID string

	for scanner.Scan() {
		_ = conn.SetReadDeadline(time.Now().Add(60 * time.Second))
		line := strings.TrimSpace(scanner.Text())
		if line == "" {
			continue
		}
		var frame SocketMetricsFrame
		if err := json.Unmarshal([]byte(line), &frame); err != nil {
			log.Printf("[air-autoscaler] socket invalid json from %s: %v", conn.RemoteAddr(), err)
			return
		}
		if !authed {
			if subtle.ConstantTimeCompare([]byte(frame.Token), []byte(s.internalToken)) != 1 {
				log.Printf("[air-autoscaler] socket unauthorized from %s", conn.RemoteAddr())
				return
			}
			authed = true
		}
		if frame.MachineID == "" {
			continue
		}
		if machineID == "" {
			machineID = frame.MachineID
			log.Printf("[air-autoscaler] telemetry socket connected machine=%s remote=%s", machineID, conn.RemoteAddr())
		}
		s.hub.Record(frame, time.Now())
	}
	if machineID != "" {
		log.Printf("[air-autoscaler] telemetry socket disconnected machine=%s", machineID)
	}
}

package gateway

import (
	"context"
	"crypto/rand"
	"crypto/tls"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"log"
	"net"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"
)

// PreparedDef holds metadata for a client-prepared statement (SQL PREPARE or Extended Query Parse),
// mapped from the client-local name to a globally unique backend statement name.
type PreparedDef struct {
	ClientName string
	GlobalName string
	TypeList   string
	Query      string
	ParamOIDs  []uint32
	IsSQLPrep  bool
}

// BackendConn represents a pooled PostgreSQL backend connection and its prepared-statement set.
type BackendConn struct {
	Conn          net.Conn
	BackendPID    uint32
	BackendSecret uint32
	LastClientID  uint64
	LastUsed      time.Time
	PreparedStmts map[string]struct{}
	ReadWatermark string
}

func (b *BackendConn) Close() {
	if b.Conn != nil {
		_ = b.Conn.Close()
		b.Conn = nil
	}
}

func dialBackendSocket(host, sockDir string, port int) (net.Conn, error) {
	return dialBackendSocketCtx(context.Background(), host, sockDir, port)
}

func dialBackendSocketCtx(ctx context.Context, host, sockDir string, port int) (net.Conn, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	dialer := net.Dialer{Timeout: 5 * time.Second}
	isLocal := host == "" || host == "127.0.0.1" || host == "localhost"
	if sockDir != "" && isLocal {
		sockPath := filepath.Join(sockDir, fmt.Sprintf(".s.PGSQL.%d", port))
		if conn, err := dialer.DialContext(ctx, "unix", sockPath); err == nil {
			return conn, nil
		}
	}
	targetHost := host
	if targetHost == "" {
		targetHost = "127.0.0.1"
	}
	conn, err := dialer.DialContext(ctx, "tcp", net.JoinHostPort(targetHost, strconv.Itoa(port)))
	if err != nil {
		return nil, err
	}
	if tc, ok := conn.(*net.TCPConn); ok {
		_ = tc.SetNoDelay(true)
	}
	return conn, nil
}

func dialReadEngineTLS(ctx context.Context, conn net.Conn, host string, cfg *tls.Config) (net.Conn, error) {
	if cfg == nil || conn.RemoteAddr().Network() == "unix" {
		return conn, nil
	}
	if host == "" {
		host = "127.0.0.1"
	}
	clientCfg := cfg.Clone()
	clientCfg.ServerName = host
	secure := tls.Client(conn, clientCfg)
	handshakeCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	if err := secure.HandshakeContext(handshakeCtx); err != nil {
		_ = conn.Close()
		return nil, fmt.Errorf("read-engine TLS handshake: %w", err)
	}
	return secure, nil
}

type WakeFn func() (TenantRoute, error)

type relayStats struct {
	bytesOut     uint64
	rowsReturned uint64
	dataRowBytes uint64
}

type clientSessionState struct {
	client            net.Conn
	startupUser       string
	clientID          uint64
	gwPID             uint32
	gwSecret          uint32
	metrics           *MetricsRegistry
	cancelReg         *CancelRegistry
	sessionCtx        context.Context
	sessionCancel     context.CancelFunc
	queryMu           sync.Mutex
	queryCancel       context.CancelFunc
	sessionVars         map[string]string
	clientStmts         map[string]PreparedDef
	clientPortals       map[string]string
	currentBackend      *BackendConn
	txStatus            byte
	inTxCounted         bool
	txStartedAt         time.Time
	sessionPinned       bool
	backendInFlight     bool
	sessionWriteLSN     uint64
	sessionDirtyWrite   bool
	txHasDDL            bool
	txHasWrites         bool
	implicitTxHasWrites bool
	bufTracker          *SessionBufferTracker
	touchActivity       func()
	queryCPUStartUs     uint64
}

func (st *clientSessionState) beginQueryContext() (context.Context, func()) {
	base := st.sessionCtx
	if base == nil {
		base = context.Background()
	}
	qctx, qcancel := context.WithCancel(base)
	st.queryMu.Lock()
	st.queryCancel = qcancel
	st.queryMu.Unlock()
	return qctx, func() {
		st.queryMu.Lock()
		st.queryCancel = nil
		st.queryMu.Unlock()
		qcancel()
	}
}

func (st *clientSessionState) cancelActiveQuery() {
	st.queryMu.Lock()
	qc := st.queryCancel
	st.queryMu.Unlock()
	if qc != nil {
		qc()
	}
}

const (
	readBreakerThreshold = 3
	readBreakerCooldown  = 5 * time.Second
)

// TenantPool is a per-tenant transaction-mode PostgreSQL connection pooler.
type TenantPool struct {
	readTLS        *tls.Config
	tenantID       string
	maxBackends    int
	idleTimeoutSec atomic.Int64
	poolCtx        context.Context
	poolCancel     context.CancelFunc

	mu             sync.Mutex
	host           string
	sockDir        string
	port           int
	appPassword    string
	suspended      bool
	fencingEpoch   int64
	idlePool       []*BackendConn
	readHost       string
	readSockDir    string
	readPort       int
	readIdlePool   []*BackendConn
	routingMetrics RoutingMetrics
	wakeFn         WakeFn
	metering       *MeteringLogger

	writeGov           *WriteGovernor
	bufBudget          *BufferBudget
	lazyLSN            atomic.Bool
	sessionBufMaxBytes int64
	sessionBufMaxMsgs  int

	semMu          sync.Mutex
	semCond        *sync.Cond
	activeBackends int

	stmtSeq                 atomic.Uint64
	clientSeq               atomic.Uint64
	pinnedClients           atomic.Int64
	activeTxCount           atomic.Int64
	draining                atomic.Bool
	manager                 *PoolManager
	readEngineLSN           atomic.Uint64
	readEngineHealthy       atomic.Bool
	readConsecFails         atomic.Int32
	readBreakerOpenUntil    atomic.Int64
	readProbeInFlight       atomic.Bool
	poolDDLLSN              atomic.Uint64
	poolDDLDirty            atomic.Bool
	tenantRAWEnabled        atomic.Bool
	singleGatewayWriteOwner atomic.Bool
	watermark               *tenantWatermarkTracker
}

func NewTenantPool(tenantID, host, sockDir string, port int, appPassword string, maxBackends, idleTimeoutSec int) *TenantPool {
	if maxBackends <= 0 {
		maxBackends = 16
	}
	if idleTimeoutSec <= 0 {
		idleTimeoutSec = 300
	}
	poolCtx, poolCancel := context.WithCancel(context.Background())
	p := &TenantPool{
		tenantID:           tenantID,
		maxBackends:        maxBackends,
		poolCtx:            poolCtx,
		poolCancel:         poolCancel,
		host:               host,
		sockDir:            sockDir,
		port:               port,
		appPassword:        appPassword,
		sessionBufMaxBytes: 8 * 1024 * 1024,
		sessionBufMaxMsgs:  4096,
		watermark:          newTenantWatermarkTracker(""),
	}
	p.idleTimeoutSec.Store(int64(idleTimeoutSec))
	p.readEngineHealthy.Store(true)
	p.singleGatewayWriteOwner.Store(true)
	p.semCond = sync.NewCond(&p.semMu)
	return p
}

// SetTenantReadAfterWrite enables or disables opt-in tenant-level read-after-write routing.
func (p *TenantPool) SetTenantReadAfterWrite(enabled bool) {
	p.tenantRAWEnabled.Store(enabled)
}

// TenantReadAfterWriteEnabled reports whether tenant-level read-after-write routing is enabled.
func (p *TenantPool) TenantReadAfterWriteEnabled() bool {
	return p.tenantRAWEnabled.Load()
}

// SetSingleGatewayWriteOwnership marks whether this Gateway is the sole writer owner for the tenant.
func (p *TenantPool) SetSingleGatewayWriteOwnership(owned bool) {
	p.singleGatewayWriteOwner.Store(owned)
}

// SetGeneration updates the tenant's active database generation, resetting the watermark if changed.
func (p *TenantPool) SetGeneration(gen string) {
	if p.watermark != nil {
		p.watermark.SetGeneration(gen)
	}
}

// Generation returns the tenant's currently tracked database generation.
func (p *TenantPool) Generation() string {
	if p.watermark == nil {
		return ""
	}
	return p.watermark.Generation()
}

// UpdateGenerationAndEpoch updates the tenant's generation and fencing epoch,
// conservatively resetting the watermark to unknown on any change.
func (p *TenantPool) UpdateGenerationAndEpoch(gen string, fencingEpoch int64) {
	if gen != "" && p.watermark != nil {
		p.watermark.SetGeneration(gen)
	}
	if fencingEpoch > 0 {
		p.mu.Lock()
		changed := p.fencingEpoch != 0 && p.fencingEpoch != fencingEpoch
		p.fencingEpoch = fencingEpoch
		p.mu.Unlock()
		if changed && p.watermark != nil {
			p.watermark.ResetUnknown()
		}
	}
}

// WatermarkSnapshot returns a point-in-time snapshot of the tenant's watermark state.
func (p *TenantPool) WatermarkSnapshot() TenantWatermarkSnapshot {
	if p.watermark == nil {
		return TenantWatermarkSnapshot{}
	}
	return p.watermark.Snapshot()
}

func (p *TenantPool) canUseStrictReadEngine() bool {
	if !p.singleGatewayWriteOwner.Load() {
		return false
	}
	if p.manager != nil && p.manager.peerCount.Load() > 1 {
		return false
	}
	return true
}

func (p *TenantPool) recordReadEngineSuccess() {
	p.readConsecFails.Store(0)
	p.readBreakerOpenUntil.Store(0)
	p.readProbeInFlight.Store(false)
	p.readEngineHealthy.Store(true)
}

func (p *TenantPool) recordReadEngineFailure() bool {
	p.readProbeInFlight.Store(false)
	fails := p.readConsecFails.Add(1)
	if fails >= readBreakerThreshold {
		p.readBreakerOpenUntil.Store(time.Now().Add(readBreakerCooldown).UnixNano())
	}
	p.readEngineHealthy.Store(false)
	p.readEngineLSN.Store(0)
	return fails == readBreakerThreshold
}

func (p *TenantPool) canAttemptReadEngine() (allowed bool, isProbe bool) {
	if p.readEngineHealthy.Load() {
		return true, false
	}
	openUntil := p.readBreakerOpenUntil.Load()
	if openUntil == 0 || time.Now().UnixNano() >= openUntil {
		if p.readProbeInFlight.CompareAndSwap(false, true) {
			return true, true
		}
	}
	return false, false
}

func (p *TenantPool) SetWriteGovernor(g *WriteGovernor) {
	p.mu.Lock()
	p.writeGov = g
	p.mu.Unlock()
}

func (p *TenantPool) SetBufferBudget(b *BufferBudget, sessionMaxBytes int64, sessionMaxMsgs int) {
	p.mu.Lock()
	p.bufBudget = b
	if sessionMaxBytes > 0 {
		p.sessionBufMaxBytes = sessionMaxBytes
	}
	if sessionMaxMsgs > 0 {
		p.sessionBufMaxMsgs = sessionMaxMsgs
	}
	p.mu.Unlock()
}

func (p *TenantPool) SetLazyLSN(enabled bool) {
	p.lazyLSN.Store(enabled)
}

func (p *TenantPool) SetIdleTimeoutSec(sec int) {
	if sec > 0 {
		p.idleTimeoutSec.Store(int64(sec))
	}
}

func (p *TenantPool) EvictExpiredIdle() int {
	now := time.Now()
	timeout := time.Duration(p.idleTimeoutSec.Load()) * time.Second
	var toClose []*BackendConn

	p.mu.Lock()
	kept := p.idlePool[:0]
	for _, b := range p.idlePool {
		if b == nil || now.Sub(b.LastUsed) >= timeout {
			toClose = append(toClose, b)
		} else {
			kept = append(kept, b)
		}
	}
	p.idlePool = kept

	readKept := p.readIdlePool[:0]
	for _, b := range p.readIdlePool {
		if b == nil || now.Sub(b.LastUsed) >= timeout {
			toClose = append(toClose, b)
		} else {
			readKept = append(readKept, b)
		}
	}
	p.readIdlePool = readKept
	p.mu.Unlock()

	for _, b := range toClose {
		if b != nil {
			b.Close()
		}
	}
	return len(toClose)
}

func (p *TenantPool) SetWakeFn(fn WakeFn) {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.wakeFn = fn
}

func (p *TenantPool) SetMeteringLogger(m *MeteringLogger) {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.metering = m
}

func (p *TenantPool) UpdateEndpoint(host, sockDir string, port int, appPassword string) {
	resetWatermark := false
	p.mu.Lock()
	if appPassword != "" {
		p.appPassword = appPassword
	}
	if port > 0 {
		if p.suspended {
			resetWatermark = true
		}
		p.suspended = false
		p.draining.Store(false)
		if p.host != host || p.port != port || p.sockDir != sockDir {
			resetWatermark = true
			for _, b := range p.idlePool {
				if b != nil {
					b.Close()
				}
			}
			p.idlePool = nil
			p.host = host
			p.sockDir = sockDir
			p.port = port
		}
	}
	p.mu.Unlock()
	if resetWatermark && p.watermark != nil {
		p.watermark.ResetUnknown()
	}
}

// MarkSuspended marks the primary PostgreSQL backend as suspended and closes idle
// write backends while keeping read-engine idle connections intact.
func (p *TenantPool) MarkSuspended() {
	p.mu.Lock()
	p.suspended = true
	idle := p.idlePool
	p.idlePool = nil
	p.mu.Unlock()

	for _, b := range idle {
		if b != nil {
			b.Close()
		}
	}
}

func isWildcardReadHost(h string) bool {
	switch strings.TrimSpace(h) {
	case "", "0.0.0.0", "::", "[::]":
		return true
	default:
		return false
	}
}

func (p *TenantPool) isSuspended() bool {
	p.mu.Lock()
	s := p.suspended
	p.mu.Unlock()
	return s
}

func (p *TenantPool) SetReadEngineEndpoint(host, sockDir string, port int) {
	p.mu.Lock()
	defer p.mu.Unlock()
	if isWildcardReadHost(host) && !isWildcardReadHost(p.readHost) {
		host = p.readHost
	}
	if p.readHost != host || p.readSockDir != sockDir || p.readPort != port {
		for _, b := range p.readIdlePool {
			if b != nil {
				b.Close()
			}
		}
		p.readIdlePool = nil
		p.readHost = host
		p.readSockDir = sockDir
		p.readPort = port
	}
}

func (p *TenantPool) SetMaxBackends(maxBackends int) {
	if maxBackends <= 0 {
		return
	}
	p.semMu.Lock()
	p.maxBackends = maxBackends
	p.semMu.Unlock()
	p.semCond.Broadcast()
}

func (p *TenantPool) Snapshot() PoolTenantSnapshot {
	p.semMu.Lock()
	active := p.activeBackends
	maxB := p.maxBackends
	p.semMu.Unlock()

	p.mu.Lock()
	idle := len(p.idlePool)
	p.mu.Unlock()

	return PoolTenantSnapshot{
		TenantID:           p.tenantID,
		ActiveBackends:     active,
		MaxBackends:        maxB,
		IdleBackends:       idle,
		PinnedClients:      p.pinnedClients.Load(),
		ActiveTransactions: p.activeTxCount.Load(),
		ReadBreakerOpen:    p.readBreakerOpenUntil.Load() > time.Now().UnixNano(),
	}
}

func (p *TenantPool) CloseAllIdle() {
	p.mu.Lock()
	idle := p.idlePool
	p.idlePool = nil
	readIdle := p.readIdlePool
	p.readIdlePool = nil
	p.mu.Unlock()

	for _, b := range idle {
		if b != nil {
			b.Close()
		}
	}
	for _, b := range readIdle {
		if b != nil {
			b.Close()
		}
	}
}

func (p *TenantPool) Close() {
	if p.poolCancel != nil {
		p.poolCancel()
	}
	p.semMu.Lock()
	p.semCond.Broadcast()
	p.semMu.Unlock()
	p.CloseAllIdle()
}

func (p *TenantPool) RequestDrain(timeout time.Duration) error {
	p.draining.Store(true)
	if n := p.pinnedClients.Load(); n > 0 {
		p.draining.Store(false)
		return fmt.Errorf("drain vetoed: %d pinned client session(s)", n)
	}
	hasActiveWork := func() bool {
		if p.activeTxCount.Load() > 0 {
			return true
		}
		p.semMu.Lock()
		ab := p.activeBackends
		p.semMu.Unlock()
		return ab > 0
	}
	deadline := time.Now().Add(timeout)
	for hasActiveWork() {
		if time.Now().After(deadline) {
			p.draining.Store(false)
			return fmt.Errorf("drain vetoed: %d active transaction(s) exceeded drain timeout", p.activeTxCount.Load())
		}
		time.Sleep(15 * time.Millisecond)
	}
	if n := p.pinnedClients.Load(); n > 0 {
		p.draining.Store(false)
		return fmt.Errorf("drain vetoed: %d pinned client session(s)", n)
	}
	p.CloseAllIdle()
	return nil
}

// CancelDrain clears a tenant's draining flag (e.g. when tenant is woken or activated).
func (p *TenantPool) CancelDrain() {
	p.draining.Store(false)
}

// IsDraining returns true if the tenant pool is currently draining and blocking new checkouts.
func (p *TenantPool) IsDraining() bool {
	return p.draining.Load()
}

func (p *TenantPool) authenticateClient(client net.Conn, startupUser, expectedPass string, gwPID, gwSecret uint32, metrics *MetricsRegistry) bool {
	if expectedPass == "" {
		if metrics != nil {
			metrics.RecordAuthFailure()
		}
		_, _ = client.Write(BuildErrorResponse("FATAL", "28000", "tenant credentials unavailable"))
		return false
	}

	if _, err := client.Write(BuildAuthCleartext()); err != nil {
		return false
	}

	mtype, mbody, err := ReadPGPacket(client)
	if err != nil || mtype != 'p' {
		if metrics != nil {
			metrics.RecordAuthFailure()
		}
		_, _ = client.Write(BuildErrorResponse("FATAL", "28P01", "password authentication failed"))
		return false
	}
	off := 0
	gotPass := ReadCStr(mbody, &off)
	if !ConstantTimeEquals(gotPass, expectedPass) {
		if metrics != nil {
			metrics.RecordAuthFailure()
		}
		_, _ = client.Write(BuildErrorResponse("FATAL", "28P01", fmt.Sprintf("password authentication failed for user %q", startupUser)))
		return false
	}

	msgs := [][]byte{
		BuildAuthOK(),
		BuildParamStatus("server_version", "17.12"),
		BuildParamStatus("client_encoding", "UTF8"),
		BuildParamStatus("DateStyle", "ISO, MDY"),
		BuildParamStatus("standard_conforming_strings", "on"),
		BuildBackendKeyData(gwPID, gwSecret),
		BuildReadyForQuery('I'),
	}
	for _, msg := range msgs {
		if _, err := client.Write(msg); err != nil {
			return false
		}
	}
	return true
}

func (p *TenantPool) releaseCurrent(st *clientSessionState, dirty bool) {
	if st.cancelReg != nil {
		st.cancelReg.Unregister(st.gwPID, st.gwSecret)
	}
	st.backendInFlight = false
	if st.currentBackend != nil {
		p.releaseBackend(st.currentBackend, dirty)
		st.currentBackend = nil
	}
}

func (p *TenantPool) getWriteGovernor() *WriteGovernor {
	p.mu.Lock()
	g := p.writeGov
	p.mu.Unlock()
	return g
}

func (p *TenantPool) acquireWritePermit(ctx context.Context, st *clientSessionState, bytesIn uint64, qStart time.Time, queryType string, execCount uint64) (*WritePermit, bool, bool) {
	if st.currentBackend != nil {
		return nil, true, true
	}
	gov := p.getWriteGovernor()
	if gov == nil || !gov.IsEnabled() {
		return nil, true, true
	}
	if ctx == nil {
		ctx = context.Background()
	}
	permit, err := gov.Acquire(ctx, p.tenantID, int64(bytesIn))
	if err != nil {
		sqlstate := "53300"
		if errors.Is(err, context.Canceled) {
			sqlstate = "57014"
		}
		if _, werr := st.client.Write(BuildErrorResponse("ERROR", sqlstate, err.Error())); werr != nil {
			return nil, false, false
		}
		if _, werr := st.client.Write(BuildReadyForQuery(st.txStatus)); werr != nil {
			return nil, false, false
		}
		p.recordQueryMetrics(st, qStart, 0, bytesIn, relayStats{}, true, execCount, queryType)
		return nil, false, true
	}
	return permit, true, true
}

func (p *TenantPool) updateTxCount(st *clientSessionState) {
	gov := p.getWriteGovernor()
	if st.txStatus != 'I' && !st.inTxCounted {
		st.inTxCounted = true
		st.txStartedAt = time.Now()
		p.activeTxCount.Add(1)
		if gov != nil {
			gov.RecordTxStart()
		}
	} else if st.txStatus == 'I' && st.inTxCounted {
		st.inTxCounted = false
		p.activeTxCount.Add(-1)
		if gov != nil {
			gov.RecordTxEnd(time.Since(st.txStartedAt))
		}
	}
}

func (p *TenantPool) recordQueryMetrics(st *clientSessionState, qStart time.Time, poolWaitUs, bytesIn uint64, rstats relayStats, hadErr bool, count uint64, queryType string) {
	durUs := uint64(time.Since(qStart).Microseconds())
	var cpuUs uint64
	if st != nil && st.queryCPUStartUs > 0 {
		endCPU := threadCPUTimeUs()
		if endCPU > st.queryCPUStartUs {
			delta := endCPU - st.queryCPUStartUs
			// Clamp to wall-clock duration in case the goroutine migrated across OS threads.
			if durUs > 0 && delta > durUs {
				delta = durUs
			}
			cpuUs = delta
		}
	}
	ramBytes := bytesIn + rstats.bytesOut
	if rstats.dataRowBytes > rstats.bytesOut {
		ramBytes = bytesIn + rstats.dataRowBytes
	}
	if st != nil && st.bufTracker != nil {
		if used := st.bufTracker.UsedBytes(); used > 0 {
			ramBytes += uint64(used)
		}
	}
	if st.metrics != nil {
		st.metrics.RecordQuery(p.tenantID, st.startupUser, durUs, poolWaitUs, bytesIn, rstats.bytesOut, rstats.rowsReturned, rstats.dataRowBytes, hadErr, count)
	}
	p.mu.Lock()
	m := p.metering
	p.mu.Unlock()
	if m != nil {
		m.LogQuery(MeteringEntry{
			Date:           qStart.UTC(),
			DBID:           p.tenantID,
			BandwidthBytes: bytesIn + rstats.bytesOut,
			QueryTimeUs:    durUs,
			QueryType:      queryType,
			RAMBytes:       ramBytes,
			CPUTimeUs:      cpuUs,
		})
	}
}

func (p *TenantPool) ensureSessionAndStmts(b *BackendConn, st *clientSessionState) bool {
	if len(st.sessionVars) > 0 {
		var sql strings.Builder
		for k, v := range st.sessionVars {
			fmt.Fprintf(&sql, "SET %s = %s; ", k, v)
		}
		if !execSimpleBackend(b, sql.String()) {
			return false
		}
	}
	for _, def := range st.clientStmts {
		if _, ok := b.PreparedStmts[def.GlobalName]; ok {
			continue
		}
		if def.IsSQLPrep {
			prepSQL := fmt.Sprintf("PREPARE %s%s AS %s", def.GlobalName, def.TypeList, def.Query)
			if !execSimpleBackend(b, prepSQL) {
				return false
			}
		} else {
			if _, err := b.Conn.Write(BuildParseMessage(def.GlobalName, def.Query, def.ParamOIDs)); err != nil {
				return false
			}
			if _, err := b.Conn.Write(BuildSyncMessage()); err != nil {
				return false
			}
			if !drainUntilReadyBackend(b) {
				return false
			}
		}
		b.PreparedStmts[def.GlobalName] = struct{}{}
	}
	return true
}

func (p *TenantPool) ensureBackend(ctx context.Context, st *clientSessionState) (uint64, bool) {
	if st.currentBackend != nil {
		if st.touchActivity != nil {
			st.touchActivity()
		}
		return 0, true
	}
	waitStart := time.Now()
	b, err := p.acquireBackend(ctx, st.clientID)
	poolWaitUs := uint64(time.Since(waitStart).Microseconds())
	if err != nil {
		sqlstate := "53300"
		if errors.Is(err, context.Canceled) {
			sqlstate = "57014"
		} else if st.metrics != nil {
			st.metrics.RecordPoolExhausted()
		}
		_, _ = st.client.Write(BuildErrorResponse("ERROR", sqlstate, err.Error()))
		_, _ = st.client.Write(BuildReadyForQuery(st.txStatus))
		return poolWaitUs, false
	}
	if st.touchActivity != nil {
		st.touchActivity()
	}
	st.currentBackend = b
	if !p.ensureSessionAndStmts(b, st) {
		p.releaseCurrent(st, true)
		_, _ = st.client.Write(BuildErrorResponse("ERROR", "08006", "failed to prepare pooled backend session state"))
		_, _ = st.client.Write(BuildReadyForQuery(st.txStatus))
		return poolWaitUs, false
	}
	if st.cancelReg != nil && b.BackendPID != 0 {
		p.mu.Lock()
		host, sockDir, port := p.host, p.sockDir, p.port
		p.mu.Unlock()
		st.cancelReg.Register(st.gwPID, st.gwSecret, CancelTarget{
			Host:          host,
			SockDir:       sockDir,
			Port:          port,
			BackendPID:    b.BackendPID,
			BackendSecret: b.BackendSecret,
		})
	}
	return poolWaitUs, true
}

type commitBoundaryHook func(b *BackendConn, txStatus byte, hadErr bool, sawCommitTag bool, sawRollbackTag bool)

func (p *TenantPool) executeSimpleAndRelay(ctx context.Context, st *clientSessionState, wireMsg []byte, bytesIn uint64, qStart time.Time, queryType string) (hadErr bool, ioOK bool, ok bool) {
	return p.executeSimpleAndRelayWithCommitHook(ctx, st, wireMsg, bytesIn, qStart, queryType, false, nil)
}

func (p *TenantPool) executeSimpleAndRelayWithCommitHook(ctx context.Context, st *clientSessionState, wireMsg []byte, bytesIn uint64, qStart time.Time, queryType string, holdCommitBoundary bool, onCommitBoundary commitBoundaryHook) (hadErr bool, ioOK bool, ok bool) {
	ioOK = true
	poolWaitUs, acquired := p.ensureBackend(ctx, st)
	if !acquired {
		p.recordQueryMetrics(st, qStart, poolWaitUs, bytesIn, relayStats{}, true, 1, queryType)
		return true, true, false
	}
	st.backendInFlight = true
	p.mu.Lock()
	whost, wsock, wport := p.host, p.sockDir, p.port
	p.mu.Unlock()
	b := st.currentBackend
	stopWatch := watchClientDisconnect(ctx, st.client, func() {
		if st.metrics != nil {
			st.metrics.RecordClientDisconnect()
			st.metrics.RecordQueryCancellation()
		}
		st.cancelActiveQuery()
		sendBackendCancel(whost, wsock, wport, b.BackendPID, b.BackendSecret)
		_ = b.Conn.Close()
	})
	defer stopWatch()
	if _, err := st.currentBackend.Conn.Write(wireMsg); err != nil {
		p.releaseCurrent(st, true)
		return false, false, false
	}
	rstats, txStatus, hadErr, relayOK := relayUntilReadyWithHook(st.currentBackend, st.client, holdCommitBoundary, onCommitBoundary)
	if !relayOK {
		p.releaseCurrent(st, true)
		return false, false, false
	}
	st.txStatus = txStatus
	st.backendInFlight = false
	p.recordQueryMetrics(st, qStart, poolWaitUs, bytesIn, rstats, hadErr, 1, queryType)
	p.updateTxCount(st)
	return hadErr, true, true
}

func (p *TenantPool) advancePoolDDLLSN(lsn uint64) {
	if lsn == 0 {
		return
	}
	for {
		cur := p.poolDDLLSN.Load()
		if lsn <= cur {
			return
		}
		if p.poolDDLLSN.CompareAndSwap(cur, lsn) {
			return
		}
	}
}

func (p *TenantPool) syncReadEngineForQuery(ctx context.Context, st *clientSessionState, isSusp bool, tryProbe bool) (rlsn uint64, minWriteLSN uint64, readHealthy bool) {
	minWriteLSN = st.sessionWriteLSN
	if ddlLSN := p.poolDDLLSN.Load(); ddlLSN > minWriteLSN {
		minWriteLSN = ddlLSN
	}
	if (st.sessionDirtyWrite || p.poolDDLDirty.Load()) && !isSusp {
		minWriteLSN = ^uint64(0)
	}
	rlsn = p.readEngineLSN.Load()
	allowed, isHalfOpenProbe := p.canAttemptReadEngine()
	if !allowed {
		if isSusp {
			return rlsn, 0, true
		}
		return 0, minWriteLSN, false
	}
	if tryProbe && !isSusp && minWriteLSN != ^uint64(0) && (isHalfOpenProbe || rlsn == 0 || (minWriteLSN > 0 && rlsn < minWriteLSN)) {
		if rb, err := p.acquireReadBackend(ctx, st.clientID); err == nil && rb != nil {
			if fresh, ok := queryLSNBackend(rb, "SELECT COALESCE(pg_last_wal_replay_lsn(), pg_current_wal_lsn())::text"); ok {
				rlsn = fresh
				p.readEngineLSN.Store(fresh)
			}
			p.recordReadEngineSuccess()
			p.releaseReadBackend(rb, false)
		} else {
			p.recordReadEngineFailure()
			rlsn = 0
		}
	} else if isHalfOpenProbe {
		p.readProbeInFlight.Store(false)
	}
	readHealthy = p.readEngineHealthy.Load()
	if !isSusp && rlsn == 0 {
		readHealthy = false
	}
	if isSusp {
		readHealthy = true
		minWriteLSN = 0
	}
	return rlsn, minWriteLSN, readHealthy
}

func (p *TenantPool) recordPrimaryWriteState(st *clientSessionState, targetB *BackendConn, hasWrite, hasDDL bool) {
	if hasDDL {
		if st.txStatus != 'I' {
			st.txHasDDL = true
			p.poolDDLDirty.Store(true)
			return
		}
		st.txHasDDL = false
		if targetB != nil {
			if wlsn, ok := queryLSNBackend(targetB, "SELECT pg_current_wal_lsn()::text"); ok && wlsn > 0 {
				p.advancePoolDDLLSN(wlsn)
				p.poolDDLDirty.Store(false)
				if wlsn > st.sessionWriteLSN {
					st.sessionWriteLSN = wlsn
				}
				st.sessionDirtyWrite = false
				return
			}
		}
		p.poolDDLDirty.Store(true)
		st.sessionDirtyWrite = true
		return
	}
	if st.txHasDDL && st.txStatus == 'I' {
		st.txHasDDL = false
		if targetB != nil {
			if wlsn, ok := queryLSNBackend(targetB, "SELECT pg_current_wal_lsn()::text"); ok && wlsn > 0 {
				p.advancePoolDDLLSN(wlsn)
				p.poolDDLDirty.Store(false)
				if wlsn > st.sessionWriteLSN {
					st.sessionWriteLSN = wlsn
				}
				st.sessionDirtyWrite = false
				return
			}
		}
		p.poolDDLDirty.Store(true)
		st.sessionDirtyWrite = true
		return
	}
	if st.txStatus != 'I' || targetB == nil {
		return
	}
	if hasWrite {
		if p.lazyLSN.Load() {
			st.sessionDirtyWrite = true
		} else if wlsn, ok := queryLSNBackend(targetB, "SELECT pg_current_wal_lsn()::text"); ok && wlsn > st.sessionWriteLSN {
			st.sessionWriteLSN = wlsn
			st.sessionDirtyWrite = false
		}
	} else if st.sessionDirtyWrite {
		if wlsn, ok := queryLSNBackend(targetB, "SELECT pg_current_wal_lsn()::text"); ok && wlsn > st.sessionWriteLSN {
			st.sessionWriteLSN = wlsn
			st.sessionDirtyWrite = false
		}
	}
}

func (p *TenantPool) ensureReadBackendWatermark(rb *BackendConn, wantWatermark string) bool {
	if rb == nil {
		return false
	}
	if rb.ReadWatermark == wantWatermark {
		return true
	}
	sql := fmt.Sprintf("SET air.read_watermark = '%s'", escapeSQLSingleQuote(wantWatermark))
	if !execSimpleBackend(rb, sql) {
		return false
	}
	rb.ReadWatermark = wantWatermark
	return true
}

func (p *TenantPool) tryExecuteOnReadEngine(ctx context.Context, st *clientSessionState, wireMsg []byte, bytesIn uint64, qStart time.Time, queryType string) (executed bool, ioOK bool) {
	executed, ioOK, _ = p.tryExecuteOnReadEngineWithWatermark(ctx, st, wireMsg, bytesIn, qStart, queryType, "", 0)
	return executed, ioOK
}

func (p *TenantPool) tryExecuteOnReadEngineWithWatermark(ctx context.Context, st *clientSessionState, wireMsg []byte, bytesIn uint64, qStart time.Time, queryType string, reqGen string, reqMinLSN uint64) (executed bool, ioOK bool, snapshotBehind bool) {
	ioOK = true
	reStart := time.Now()
	if st.metrics != nil {
		st.metrics.IncReadEngineInFlight()
		defer func() {
			st.metrics.DecReadEngineInFlight()
			st.metrics.RecordReadEngineRequest(time.Since(reStart))
		}()
	}
	waitStart := time.Now()
	rb, err := p.acquireReadBackend(ctx, st.clientID)
	poolWaitUs := uint64(time.Since(waitStart).Microseconds())
	if err != nil || rb == nil {
		if p.recordReadEngineFailure() && st.metrics != nil {
			st.metrics.RecordReadBreakerTrip()
		}
		if ctx.Err() != nil {
			return true, false, false
		}
		if p.isSuspended() {
			log.Printf("[air-gateway] read-engine acquire failed tenant=%s err=%v (tenant suspended; not waking primary for read query)", p.tenantID, err)
			if _, werr := st.client.Write(BuildErrorResponse("ERROR", "57P03", "read engine unavailable while database is suspended")); werr != nil {
				return true, false, false
			}
			if _, werr := st.client.Write(BuildReadyForQuery(st.txStatus)); werr != nil {
				return true, false, false
			}
			p.recordQueryMetrics(st, qStart, poolWaitUs, bytesIn, relayStats{}, true, 1, queryType)
			return true, true, false
		}
		log.Printf("[air-gateway] read-engine acquire failed tenant=%s err=%v (falling back to primary)", p.tenantID, err)
		return false, true, false
	}
	p.recordReadEngineSuccess()
	wantWatermark := formatReadWatermark(reqGen, reqMinLSN)
	if !p.ensureSessionAndStmts(rb, st) || !p.ensureReadBackendWatermark(rb, wantWatermark) {
		p.releaseReadBackend(rb, true)
		if p.recordReadEngineFailure() && st.metrics != nil {
			st.metrics.RecordReadBreakerTrip()
		}
		if p.isSuspended() {
			if _, werr := st.client.Write(BuildErrorResponse("ERROR", "57P03", "read engine session init failed while database is suspended")); werr != nil {
				return true, false, false
			}
			if _, werr := st.client.Write(BuildReadyForQuery(st.txStatus)); werr != nil {
				return true, false, false
			}
			p.recordQueryMetrics(st, qStart, poolWaitUs, bytesIn, relayStats{}, true, 1, queryType)
			return true, true, false
		}
		return false, true, false
	}
	p.mu.Lock()
	rhost, rsock, rport := p.readHost, p.readSockDir, p.readPort
	p.mu.Unlock()
	if st.cancelReg != nil && rb.BackendPID != 0 {
		st.cancelReg.Register(st.gwPID, st.gwSecret, CancelTarget{
			Host:          rhost,
			SockDir:       rsock,
			Port:          rport,
			TLS:           p.readTLS,
			BackendPID:    rb.BackendPID,
			BackendSecret: rb.BackendSecret,
		})
		defer st.cancelReg.Unregister(st.gwPID, st.gwSecret)
	}
	stopWatch := watchClientDisconnect(ctx, st.client, func() {
		if st.metrics != nil {
			st.metrics.RecordClientDisconnect()
			st.metrics.RecordQueryCancellation()
		}
		st.cancelActiveQuery()
		sendBackendCancel(rhost, rsock, rport, rb.BackendPID, rb.BackendSecret, p.readTLS)
		_ = rb.Conn.Close()
	})
	defer stopWatch()
	if _, err := rb.Conn.Write(wireMsg); err != nil {
		p.releaseReadBackend(rb, true)
		if ctx.Err() != nil {
			return true, false, false
		}
		if p.isSuspended() {
			if _, werr := st.client.Write(BuildErrorResponse("ERROR", "57P03", "read engine write failed while database is suspended")); werr != nil {
				return true, false, false
			}
			if _, werr := st.client.Write(BuildReadyForQuery(st.txStatus)); werr != nil {
				return true, false, false
			}
			p.recordQueryMetrics(st, qStart, poolWaitUs, bytesIn, relayStats{}, true, 1, queryType)
			return true, true, false
		}
		return false, true, false
	}
	firstT, firstBody, err := ReadPGPacket(rb.Conn)
	if err != nil {
		p.releaseReadBackend(rb, true)
		if ctx.Err() != nil {
			return true, false, false
		}
		if p.isSuspended() {
			if _, werr := st.client.Write(BuildErrorResponse("ERROR", "57P03", "read engine read failed while database is suspended")); werr != nil {
				return true, false, false
			}
			if _, werr := st.client.Write(BuildReadyForQuery(st.txStatus)); werr != nil {
				return true, false, false
			}
			p.recordQueryMetrics(st, qStart, poolWaitUs, bytesIn, relayStats{}, true, 1, queryType)
			return true, true, false
		}
		return false, true, false
	}
	if firstT == 'E' && (!p.isSuspended() || isSnapshotBehindError(firstBody)) {
		behind := isSnapshotBehindError(firstBody)
		if !behind {
			log.Printf("[air-gateway] read-engine returned error for tenant=%s (falling back to primary)", p.tenantID)
		}
		// ReadEngine cannot serve this query (snapshot behind watermark or unsupported SQL).
		// Drain until ReadyForQuery ('Z') and safely fall back to PostgreSQL primary before
		// sending any bytes to the client.
		txStatus := byte('I')
		for {
			t, b, rerr := ReadPGPacket(rb.Conn)
			if rerr != nil {
				p.releaseReadBackend(rb, true)
				return false, true, behind
			}
			if t == 'Z' {
				if len(b) > 0 {
					txStatus = b[0]
				}
				break
			}
		}
		p.releaseReadBackend(rb, txStatus != 'I')
		return false, true, behind
	}
	if _, err := st.client.Write(BuildPGMessage(firstT, firstBody)); err != nil {
		p.releaseReadBackend(rb, true)
		return false, false, false
	}
	var rstats relayStats
	var txStatus byte = 'I'
	var hadErr bool
	if firstT == 'Z' {
		if len(firstBody) > 0 {
			txStatus = firstBody[0]
		}
	} else {
		var relayOK bool
		rstats, txStatus, hadErr, relayOK = relayUntilReady(rb, st.client)
		if !relayOK {
			p.releaseReadBackend(rb, true)
			return false, false, false
		}
	}
	rstats.bytesOut += uint64(5 + len(firstBody))
	if firstT == 'D' {
		rstats.rowsReturned++
		rstats.dataRowBytes += uint64(len(firstBody))
	}
	st.txStatus = txStatus
	p.releaseReadBackend(rb, hadErr || st.txStatus != 'I')
	p.recordQueryMetrics(st, qStart, poolWaitUs, bytesIn, rstats, hadErr, 1, queryType)
	return true, true, false
}

func (p *TenantPool) handleSimpleQuery(st *clientSessionState, mbody []byte) bool {
	qStart := time.Now()
	st.queryCPUStartUs = threadCPUTimeUs()
	bytesIn := uint64(5 + len(mbody))
	qctx, endQuery := st.beginQueryContext()
	defer endQuery()

	off := 0
	q := ReadCStr(mbody, &off)
	trimmed := strings.TrimSpace(q)
	queryType := ClassifyQueryType(trimmed)

	if IsSessionPinningSQL(trimmed) && !st.sessionPinned {
		st.sessionPinned = true
		p.pinnedClients.Add(1)
	}

	if sm := reSetStmt.FindStringSubmatch(trimmed); sm != nil {
		key, val := sm[1], sm[2]
		hadErr, ioOK, ok := p.executeSimpleAndRelay(qctx, st, BuildPGMessage('Q', mbody), bytesIn, qStart, queryType)
		if !ok {
			return ioOK
		}
		if !hadErr {
			st.sessionVars[key] = val
		}
	} else if sm := reResetStmt.FindStringSubmatch(trimmed); sm != nil {
		key := sm[1]
		hadErr, ioOK, ok := p.executeSimpleAndRelay(qctx, st, BuildPGMessage('Q', mbody), bytesIn, qStart, queryType)
		if !ok {
			return ioOK
		}
		if !hadErr {
			if strings.EqualFold(key, "ALL") {
				clear(st.sessionVars)
			} else {
				delete(st.sessionVars, key)
			}
		}
	} else if sm := rePrepareStmt.FindStringSubmatch(trimmed); sm != nil {
		clientName, typeList, innerQ := sm[1], sm[2], sm[3]
		globalName := fmt.Sprintf("_air_s_%d_%d", st.clientID, p.stmtSeq.Add(1))
		rewritten := fmt.Sprintf("PREPARE %s%s AS %s", globalName, typeList, innerQ)
		hadErr, ioOK, ok := p.executeSimpleAndRelay(qctx, st, BuildSimpleQuery(rewritten), bytesIn, qStart, queryType)
		if !ok {
			return ioOK
		}
		if !hadErr {
			st.clientStmts[clientName] = PreparedDef{
				ClientName: clientName,
				GlobalName: globalName,
				TypeList:   typeList,
				Query:      innerQ,
				IsSQLPrep:  true,
			}
			if st.currentBackend != nil {
				st.currentBackend.PreparedStmts[globalName] = struct{}{}
			}
		}
	} else if sm := reDeallocStmt.FindStringSubmatch(trimmed); sm != nil {
		cname := sm[1]
		var deallocSQL, erasedGlobal string
		deallocAll := strings.EqualFold(cname, "ALL")
		if deallocAll {
			deallocSQL = "DEALLOCATE ALL"
		} else if def, ok := st.clientStmts[cname]; ok {
			erasedGlobal = def.GlobalName
			deallocSQL = "DEALLOCATE " + erasedGlobal
		} else {
			deallocSQL = "DEALLOCATE " + cname
		}
		hadErr, ioOK, ok := p.executeSimpleAndRelay(qctx, st, BuildSimpleQuery(deallocSQL), bytesIn, qStart, queryType)
		if !ok {
			return ioOK
		}
		if !hadErr {
			if deallocAll {
				clear(st.clientStmts)
				if st.currentBackend != nil {
					clear(st.currentBackend.PreparedStmts)
				}
			} else if erasedGlobal != "" {
				delete(st.clientStmts, cname)
				if st.currentBackend != nil {
					delete(st.currentBackend.PreparedStmts, erasedGlobal)
				}
			}
		}
	} else {
		outBody := mbody
		isExecStmt := false
		if sm := reExecuteStmt.FindStringSubmatch(trimmed); sm != nil {
			isExecStmt = true
			if def, ok := st.clientStmts[sm[2]]; ok {
				rewritten := sm[1] + def.GlobalName + sm[3]
				outBody = appendCStr(nil, rewritten)
			}
		}

		p.mu.Lock()
		rport := p.readPort
		isSusp := p.suspended
		p.mu.Unlock()

		strictRAW := p.tenantRAWEnabled.Load()
		routedToRead := false
		if !isExecStmt && !st.sessionPinned && st.txStatus == 'I' && st.currentBackend == nil && rport > 0 {
			if strictRAW {
				if ClassifySQLForRouting(trimmed).Target == RouteTargetReadEngine {
					if p.canUseStrictReadEngine() {
						reqGen, reqMinLSN, canUse := p.watermark.ReadRequirement()
						allowed, isProbe := p.canAttemptReadEngine()
						if canUse && allowed {
							execOK, ioOK, behind := p.tryExecuteOnReadEngineWithWatermark(qctx, st, BuildPGMessage('Q', outBody), bytesIn, qStart, queryType, reqGen, reqMinLSN)
							if !ioOK {
								return false
							}
							routedToRead = execOK
							if routedToRead {
								p.routingMetrics.ReadRouted.Add(1)
							} else if behind {
								p.routingMetrics.FallbacksToWrite.Add(1)
							} else {
								RecordReadFallback(&p.routingMetrics)
								if st.metrics != nil {
									st.metrics.RecordReadEngineFallback()
								}
							}
						} else {
							if isProbe {
								p.readProbeInFlight.Store(false)
							}
							p.routingMetrics.FallbacksToWrite.Add(1)
						}
					} else {
						p.routingMetrics.FallbacksToWrite.Add(1)
					}
				} else {
					p.routingMetrics.WriteRouted.Add(1)
				}
			} else {
				wantRead := ClassifySQLForRouting(trimmed).Target == RouteTargetReadEngine
				rlsn, minWriteLSN, readHealthy := p.syncReadEngineForQuery(qctx, st, isSusp, wantRead)
				rctx := SessionRouteContext{
					SessionPinned:     st.sessionPinned,
					InTransaction:     st.txStatus != 'I',
					ReadEngineHealthy: readHealthy,
					SessionWriteLSN:   minWriteLSN,
					ReadEngineLSN:     rlsn,
				}
				rdec := RouteQuery(trimmed, rctx, &p.routingMetrics)
				if rdec.Target == RouteTargetReadEngine {
					execOK, ioOK := p.tryExecuteOnReadEngine(qctx, st, BuildPGMessage('Q', outBody), bytesIn, qStart, queryType)
					if !ioOK {
						return false
					}
					routedToRead = execOK
					if !routedToRead {
						RecordReadFallback(&p.routingMetrics)
						if st.metrics != nil {
							st.metrics.RecordReadEngineFallback()
						}
					}
				}
			}
		}
		if !routedToRead {
			wclass := ClassifyWriteRequest(trimmed, st.txStatus != 'I')
			var permit *WritePermit
			if wclass.NeedsWriteAdmission() {
				var admitted, ioOK bool
				permit, admitted, ioOK = p.acquireWritePermit(qctx, st, bytesIn, qStart, queryType, 1)
				if !ioOK {
					return false
				}
				if !admitted {
					return true
				}
			}

			var tok writeToken
			var mayCommitWrite, nextTxHasWrites bool
			var hasDDL bool
			var baselineGenSeq uint64
			if strictRAW {
				mayCommitWrite, nextTxHasWrites = analyzeSimpleSQLForRAW(trimmed, st.txStatus != 'I', st.txHasWrites, st.clientStmts)
				hasDDL = ClassifyWriteRequest(trimmed, false) == WriteClassDDLAdmin
				if mayCommitWrite {
					tok = p.watermark.BeginWrite()
				} else {
					baselineGenSeq = p.watermark.GenSeq()
				}
			}

			var onCommit commitBoundaryHook
			if strictRAW && tok.active {
				onCommit = func(b *BackendConn, txStatus byte, hadErr bool, sawCommitTag bool, sawRollbackTag bool) {
					p.finalizeCommitBoundary(st, b, &tok, hasDDL || st.txHasDDL, txStatus, hadErr, sawCommitTag, sawRollbackTag)
				}
			}
			hadErr, ioOK, ok := p.executeSimpleAndRelayWithCommitHook(qctx, st, BuildPGMessage('Q', outBody), bytesIn, qStart, queryType, strictRAW && tok.active, onCommit)
			if permit != nil {
				permit.Release(hadErr || !ok)
			}
			if !ok {
				if strictRAW && tok.active {
					if ioOK {
						// Failed before forwarding to primary (e.g. ensureBackend error).
						p.watermark.AbortWrite(&tok)
					} else {
						// Disconnect or I/O error while write/commit was in flight.
						p.watermark.MarkUncertain(&tok)
					}
				}
				return ioOK
			}
			if strictRAW {
				if tok.active {
					p.watermark.MarkUncertain(&tok)
				}
				if st.txStatus == 'I' {
					st.txHasWrites = false
					st.txHasDDL = false
				} else if !hadErr {
					st.txHasWrites = nextTxHasWrites
					if hasDDL {
						st.txHasDDL = true
					}
				}
				if !mayCommitWrite && !hadErr && st.txStatus == 'I' && st.currentBackend != nil && !p.watermark.IsKnown() && !p.watermark.IsUncertain() {
					if wlsn, lok := queryLSNBackend(st.currentBackend, "SELECT pg_current_wal_lsn()::text"); lok && wlsn > 0 {
						p.watermark.ObservePrimaryBaseline(baselineGenSeq, wlsn)
					}
				}
			} else if rport > 0 && !hadErr && st.currentBackend != nil {
				hasWrite := ClassifySQLForRouting(trimmed).Target == RouteTargetWriteEngine
				hasDDL := ClassifyWriteRequest(trimmed, false) == WriteClassDDLAdmin
				p.recordPrimaryWriteState(st, st.currentBackend, hasWrite, hasDDL)
			}
		}
	}

	if st.txStatus == 'I' && !st.sessionPinned {
		p.releaseCurrent(st, false)
	}
	return true
}

func (p *TenantPool) finalizeCommitBoundary(st *clientSessionState, b *BackendConn, tok *writeToken, hasDDL bool, txStatus byte, hadErr bool, sawCommitTag bool, sawRollbackTag bool) {
	if tok == nil || !tok.active {
		return
	}
	if (hadErr && !sawCommitTag) || (sawRollbackTag && !sawCommitTag && txStatus == 'I') {
		p.watermark.AbortWrite(tok)
		return
	}
	if b != nil && (txStatus == 'I' || txStatus == 'T') {
		if wlsn, ok := queryLSNBackend(b, "SELECT pg_current_wal_lsn()::text"); ok && wlsn > 0 {
			p.watermark.CompleteCommit(tok, wlsn)
			if wlsn > st.sessionWriteLSN {
				st.sessionWriteLSN = wlsn
			}
			st.sessionDirtyWrite = false
			if hasDDL {
				p.advancePoolDDLLSN(wlsn)
				p.poolDDLDirty.Store(false)
			}
			return
		}
	}
	p.watermark.MarkUncertain(tok)
}

type extMsg struct {
	msgType byte
	body    []byte
}

func (p *TenantPool) handleExtendedBatch(st *clientSessionState, terminatorType byte, terminatorBody []byte, extBatch *[]extMsg, extBatchBytes *int) bool {
	qStart := time.Now()
	st.queryCPUStartUs = threadCPUTimeUs()
	qctx, endQuery := st.beginQueryContext()
	defer endQuery()
	*extBatch = append(*extBatch, extMsg{msgType: terminatorType, body: terminatorBody})
	var bytesIn, execCount uint64
	var batchSQLs []string
	var execSQLs []string
	batchParsed := make(map[string]string)
	batchPortals := make(map[string]string)
	for _, m := range *extBatch {
		bytesIn += uint64(5 + len(m.body))
		switch m.msgType {
		case 'P':
			off := 0
			sname := ReadCStr(m.body, &off)
			if pq := ReadCStr(m.body, &off); pq != "" {
				batchSQLs = append(batchSQLs, pq)
				batchParsed[sname] = pq
			}
		case 'B':
			off := 0
			pname := ReadCStr(m.body, &off)
			sname := ReadCStr(m.body, &off)
			if pq, ok := batchParsed[sname]; ok && pq != "" {
				batchPortals[pname] = pq
			} else if def, ok := st.clientStmts[sname]; ok && def.Query != "" {
				batchSQLs = append(batchSQLs, def.Query)
				batchPortals[pname] = def.Query
			}
		case 'E':
			execCount++
			off := 0
			pname := ReadCStr(m.body, &off)
			if pq, ok := batchPortals[pname]; ok && pq != "" {
				execSQLs = append(execSQLs, pq)
			} else if st.clientPortals != nil {
				if pq, ok := st.clientPortals[pname]; ok && pq != "" {
					execSQLs = append(execSQLs, pq)
				}
			}
		}
	}
	if execCount == 0 {
		execCount = 1
	}
	batchQueryType := "EXTENDED"
	if len(batchSQLs) > 0 {
		batchQueryType = ClassifyQueryType(strings.Join(batchSQLs, "; "))
	}

	p.mu.Lock()
	rport := p.readPort
	isSusp := p.suspended
	p.mu.Unlock()

	strictRAW := p.tenantRAWEnabled.Load()
	batchHasWrite := false
	batchHasDDL := false
	tryReadEngine := rport > 0 && terminatorType == 'S' && !st.sessionPinned && st.txStatus == 'I' && st.currentBackend == nil
	sawRoutable := false
	var strictReqGen string
	var strictReqMinLSN uint64
	if rport > 0 {
		if strictRAW {
			for _, m := range *extBatch {
				switch m.msgType {
				case 'P':
					off := 0
					_ = ReadCStr(m.body, &off)
					pq := ReadCStr(m.body, &off)
					if IsSessionPinningSQL(pq) {
						tryReadEngine = false
					}
					if ClassifyWriteRequest(pq, false) == WriteClassDDLAdmin {
						batchHasDDL = true
					}
					if ClassifySQLForRouting(pq).Target == RouteTargetWriteEngine {
						batchHasWrite = true
						tryReadEngine = false
					} else if tryReadEngine {
						sawRoutable = true
					}
				case 'B':
					off := 0
					_ = ReadCStr(m.body, &off)
					sname := ReadCStr(m.body, &off)
					if def, ok := st.clientStmts[sname]; ok {
						if ClassifyWriteRequest(def.Query, false) == WriteClassDDLAdmin {
							batchHasDDL = true
						}
						if ClassifySQLForRouting(def.Query).Target == RouteTargetWriteEngine {
							batchHasWrite = true
							tryReadEngine = false
						} else if tryReadEngine {
							sawRoutable = true
						}
					}
				}
			}
			if !sawRoutable {
				tryReadEngine = false
			}
			if tryReadEngine {
				if !p.canUseStrictReadEngine() {
					tryReadEngine = false
					p.routingMetrics.FallbacksToWrite.Add(1)
				} else {
					var canUse bool
					strictReqGen, strictReqMinLSN, canUse = p.watermark.ReadRequirement()
					allowed, isProbe := p.canAttemptReadEngine()
					if !canUse || !allowed {
						if isProbe {
							p.readProbeInFlight.Store(false)
						}
						tryReadEngine = false
						p.routingMetrics.FallbacksToWrite.Add(1)
					}
				}
			}
		} else {
			rlsn, minWriteLSN, readHealthy := p.syncReadEngineForQuery(qctx, st, isSusp, tryReadEngine)
			rctx := SessionRouteContext{
				SessionPinned:     st.sessionPinned,
				InTransaction:     st.txStatus != 'I',
				ReadEngineHealthy: readHealthy,
				SessionWriteLSN:   minWriteLSN,
				ReadEngineLSN:     rlsn,
			}
			for _, m := range *extBatch {
				switch m.msgType {
				case 'P':
					off := 0
					_ = ReadCStr(m.body, &off)
					pq := ReadCStr(m.body, &off)
					if IsSessionPinningSQL(pq) {
						tryReadEngine = false
					}
					if ClassifyWriteRequest(pq, false) == WriteClassDDLAdmin {
						batchHasDDL = true
					}
					if ClassifySQLForRouting(pq).Target == RouteTargetWriteEngine {
						batchHasWrite = true
						tryReadEngine = false
					} else if tryReadEngine {
						sawRoutable = true
						if RouteQuery(pq, rctx, &p.routingMetrics).Target != RouteTargetReadEngine {
							tryReadEngine = false
						}
					}
				case 'B':
					off := 0
					_ = ReadCStr(m.body, &off)
					sname := ReadCStr(m.body, &off)
					if def, ok := st.clientStmts[sname]; ok {
						if ClassifyWriteRequest(def.Query, false) == WriteClassDDLAdmin {
							batchHasDDL = true
						}
						if ClassifySQLForRouting(def.Query).Target == RouteTargetWriteEngine {
							batchHasWrite = true
							tryReadEngine = false
						} else if tryReadEngine {
							sawRoutable = true
							if RouteQuery(def.Query, rctx, &p.routingMetrics).Target != RouteTargetReadEngine {
								tryReadEngine = false
							}
						}
					}
				}
			}
			if !sawRoutable {
				tryReadEngine = false
			}
		}
	}

	var batchHadErr bool
	runBatchOnBackend := func(targetB *BackendConn, isReadBackend bool, waitUs uint64, holdCommit bool, onCommit commitBoundaryHook) int {
		type undoParse struct {
			cname   string
			gname   string
			hadPrev bool
			prev    PreparedDef
		}
		var undoParses []undoParse
		preparedMsgs := make([]extMsg, 0, len(*extBatch))

		rollbackParses := func() {
			for i := len(undoParses) - 1; i >= 0; i-- {
				u := undoParses[i]
				delete(targetB.PreparedStmts, u.gname)
				if u.hadPrev {
					st.clientStmts[u.cname] = u.prev
				} else {
					delete(st.clientStmts, u.cname)
				}
			}
		}

		for _, m := range *extBatch {
			bt := m.msgType
			bb := m.body
			switch bt {
			case 'P':
				gname := fmt.Sprintf("_air_s_%d_%d", st.clientID, p.stmtSeq.Add(1))
				rewritten, cname, query, oids := RewriteParseBody(bb, gname)
				trimmedQ := strings.TrimSpace(query)

				if psm := rePrepareStmt.FindStringSubmatch(trimmedQ); psm != nil {
					sqlCname, sqlTlist, sqlInner := psm[1], psm[2], psm[3]
					sqlGname := fmt.Sprintf("_air_s_%d_%d", st.clientID, p.stmtSeq.Add(1))
					query = fmt.Sprintf("PREPARE %s%s AS %s", sqlGname, sqlTlist, sqlInner)
					rewritten = MakeParseBody(gname, query, oids)
					var sqlUndo undoParse
					sqlUndo.cname = sqlCname
					sqlUndo.gname = sqlGname
					if prev, ok := st.clientStmts[sqlCname]; ok {
						sqlUndo.hadPrev = true
						sqlUndo.prev = prev
					}
					undoParses = append(undoParses, sqlUndo)
					st.clientStmts[sqlCname] = PreparedDef{
						ClientName: sqlCname,
						GlobalName: sqlGname,
						TypeList:   sqlTlist,
						Query:      sqlInner,
						IsSQLPrep:  true,
					}
					targetB.PreparedStmts[sqlGname] = struct{}{}
				} else if psm := reExecuteStmt.FindStringSubmatch(trimmedQ); psm != nil {
					if def, ok := st.clientStmts[psm[2]]; ok {
						query = psm[1] + def.GlobalName + psm[3]
						rewritten = MakeParseBody(gname, query, oids)
					}
				} else if psm := reDeallocStmt.FindStringSubmatch(trimmedQ); psm != nil {
					sqlCname := psm[1]
					if strings.EqualFold(sqlCname, "ALL") {
						clear(st.clientStmts)
						clear(targetB.PreparedStmts)
					} else if def, ok := st.clientStmts[sqlCname]; ok {
						query = "DEALLOCATE " + def.GlobalName
						rewritten = MakeParseBody(gname, query, oids)
						delete(targetB.PreparedStmts, def.GlobalName)
						delete(st.clientStmts, sqlCname)
					}
				}

				if IsSessionPinningSQL(query) && !st.sessionPinned {
					st.sessionPinned = true
					p.pinnedClients.Add(1)
				}
				var u undoParse
				u.cname = cname
				u.gname = gname
				if prev, ok := st.clientStmts[cname]; ok {
					u.hadPrev = true
					u.prev = prev
				}
				undoParses = append(undoParses, u)

				st.clientStmts[cname] = PreparedDef{
					ClientName: cname,
					GlobalName: gname,
					Query:      query,
					ParamOIDs:  oids,
				}
				targetB.PreparedStmts[gname] = struct{}{}
				bb = rewritten
			case 'B':
				off := 0
				pname := ReadCStr(bb, &off)
				sname := ReadCStr(bb, &off)
				if st.clientPortals != nil {
					if def, ok := st.clientStmts[sname]; ok {
						st.clientPortals[pname] = def.Query
					}
				}
				bb = RewriteBindBody(bb, st.clientStmts)
			case 'D':
				bb, _ = RewriteNamedOpBody(bb, st.clientStmts, false)
			case 'C':
				if len(bb) > 0 && bb[0] == 'P' && st.clientPortals != nil {
					off := 1
					pname := ReadCStr(bb, &off)
					delete(st.clientPortals, pname)
				}
				var erased string
				bb, erased = RewriteNamedOpBody(bb, st.clientStmts, true)
				if erased != "" {
					if def, ok := st.clientStmts[erased]; ok {
						delete(targetB.PreparedStmts, def.GlobalName)
						delete(st.clientStmts, erased)
					}
				}
			}

			if _, err := targetB.Conn.Write(BuildPGMessage(bt, bb)); err != nil {
				rollbackParses()
				if isReadBackend {
					return 0
				}
				return -1
			}
			preparedMsgs = append(preparedMsgs, extMsg{msgType: bt, body: bb})
		}

		if terminatorType == 'S' {
			if isReadBackend && (!isSusp || strictRAW) {
				const readFallbackBufferCap = 1 << 20 // 1 MiB bounded pre-stream fallback buffer
				rstats, txStatus, hadErr, streamStarted, snapshotBehind, clientOK := relayReadBackendBatchWithStatus(targetB.Conn, st.client, readFallbackBufferCap)
				if !clientOK {
					rollbackParses()
					return -1
				}
				if hadErr && !streamStarted {
					// Zero bytes sent to client -> safe to fall back to PostgreSQL.
					rollbackParses()
					if snapshotBehind {
						return 2
					}
					if isSusp {
						return -2
					}
					return 0
				}
				if hadErr {
					// Partial rows were already streamed; error was forwarded to client.
					// Never retry on PostgreSQL after streaming has started.
					rollbackParses()
				}
				st.txStatus = txStatus
				p.recordQueryMetrics(st, qStart, waitUs, bytesIn, rstats, hadErr, execCount, batchQueryType)
				return 1
			}
			rstats, txStatus, hadErr, ok := relayUntilReadyWithHook(targetB, st.client, holdCommit, onCommit)
			if !ok {
				return -1
			}
			batchHadErr = hadErr
			st.txStatus = txStatus
			if hadErr {
				rollbackParses()
			}
			p.recordQueryMetrics(st, qStart, waitUs, bytesIn, rstats, hadErr, execCount, batchQueryType)
			if !strictRAW && !isReadBackend && rport > 0 && !hadErr {
				p.recordPrimaryWriteState(st, targetB, batchHasWrite, batchHasDDL)
			}
			return 1
		}

		rstats, hadErr, ok := relayFlushBatchWithHook(targetB, st.client, preparedMsgs, holdCommit, onCommit)
		if !ok {
			return -1
		}
		batchHadErr = hadErr
		if hadErr {
			rollbackParses()
		}
		p.recordQueryMetrics(st, qStart, waitUs, bytesIn, rstats, hadErr, execCount, batchQueryType)
		return 1
	}

	resetExtBatch := func() {
		if st.bufTracker != nil {
			st.bufTracker.ReleaseAll()
		}
		if cap(*extBatch) > 256 {
			*extBatch = nil
		} else {
			*extBatch = (*extBatch)[:0]
		}
		*extBatchBytes = 0
	}

	if tryReadEngine {
		reStart := time.Now()
		if st.metrics != nil {
			st.metrics.IncReadEngineInFlight()
		}
		waitStart := time.Now()
		rb, err := p.acquireReadBackend(qctx, st.clientID)
		snapshotBehindFallback := false
		if err == nil && rb != nil {
			rwaitUs := uint64(time.Since(waitStart).Microseconds())
			p.recordReadEngineSuccess()
			wantWatermark := ""
			if strictRAW {
				wantWatermark = formatReadWatermark(strictReqGen, strictReqMinLSN)
			}
			if p.ensureSessionAndStmts(rb, st) && p.ensureReadBackendWatermark(rb, wantWatermark) {
				p.mu.Lock()
				rhost, rsock, rport := p.readHost, p.readSockDir, p.readPort
				p.mu.Unlock()
				stopWatch := watchClientDisconnect(qctx, st.client, func() {
					if st.metrics != nil {
						st.metrics.RecordClientDisconnect()
						st.metrics.RecordQueryCancellation()
					}
					st.cancelActiveQuery()
					sendBackendCancel(rhost, rsock, rport, rb.BackendPID, rb.BackendSecret, p.readTLS)
					_ = rb.Conn.Close()
				})
				rc := runBatchOnBackend(rb, true, rwaitUs, false, nil)
				stopWatch()
				if st.metrics != nil {
					st.metrics.DecReadEngineInFlight()
					st.metrics.RecordReadEngineRequest(time.Since(reStart))
				}
				if rc == 1 {
					if strictRAW {
						p.routingMetrics.ReadRouted.Add(1)
					}
					resetExtBatch()
					if st.clientPortals != nil {
						clear(st.clientPortals)
					}
					p.releaseReadBackend(rb, st.txStatus != 'I')
					return true
				}
				if rc == 2 {
					// Read Engine is healthy, but its snapshot is behind the required watermark.
					// Keep the read backend pooled and do not trip the read circuit breaker.
					snapshotBehindFallback = true
					p.releaseReadBackend(rb, false)
				} else if rc == -1 || qctx.Err() != nil {
					resetExtBatch()
					p.releaseReadBackend(rb, true)
					if p.recordReadEngineFailure() && st.metrics != nil {
						st.metrics.RecordReadBreakerTrip()
					}
					return false
				} else {
					p.releaseReadBackend(rb, true)
					if p.recordReadEngineFailure() && st.metrics != nil {
						st.metrics.RecordReadBreakerTrip()
					}
				}
			} else {
				if st.metrics != nil {
					st.metrics.DecReadEngineInFlight()
					st.metrics.RecordReadEngineRequest(time.Since(reStart))
				}
				p.releaseReadBackend(rb, true)
				if p.recordReadEngineFailure() && st.metrics != nil {
					st.metrics.RecordReadBreakerTrip()
				}
			}
		} else {
			if st.metrics != nil {
				st.metrics.DecReadEngineInFlight()
				st.metrics.RecordReadEngineRequest(time.Since(reStart))
			}
			if p.recordReadEngineFailure() && st.metrics != nil {
				st.metrics.RecordReadBreakerTrip()
			}
			if qctx.Err() != nil {
				resetExtBatch()
				return false
			}
		}
		if isSusp && !snapshotBehindFallback {
			resetExtBatch()
			if _, werr := st.client.Write(BuildErrorResponse("ERROR", "57P03", "read engine unavailable while database is suspended")); werr != nil {
				return false
			}
			if _, werr := st.client.Write(BuildReadyForQuery(st.txStatus)); werr != nil {
				return false
			}
			p.recordQueryMetrics(st, qStart, 0, bytesIn, relayStats{}, true, execCount, batchQueryType)
			return true
		}
		if snapshotBehindFallback {
			p.routingMetrics.FallbacksToWrite.Add(1)
		} else {
			RecordReadFallback(&p.routingMetrics)
			if st.metrics != nil {
				st.metrics.RecordReadEngineFallback()
			}
		}
	}

	var permit *WritePermit
	wclass := ClassifyExtendedWrite(batchSQLs, st.txStatus != 'I')
	if wclass.NeedsWriteAdmission() {
		var admitted, ioOK bool
		permit, admitted, ioOK = p.acquireWritePermit(qctx, st, bytesIn, qStart, batchQueryType, execCount)
		if !ioOK {
			resetExtBatch()
			return false
		}
		if !admitted {
			resetExtBatch()
			return true
		}
	}

	var tok writeToken
	var mayCommitWrite, nextTxHasWrites, nextImplicitWrites bool
	var baselineGenSeq uint64
	if strictRAW {
		mayCommitWrite, nextTxHasWrites, nextImplicitWrites = analyzeExtendedSQLsForRAW(
			execSQLs, terminatorType, st.txStatus != 'I', st.txHasWrites, st.implicitTxHasWrites,
		)
		if mayCommitWrite {
			tok = p.watermark.BeginWrite()
		} else {
			baselineGenSeq = p.watermark.GenSeq()
		}
	}

	poolWaitUs, acquired := p.ensureBackend(qctx, st)
	if !acquired {
		if strictRAW && tok.active {
			p.watermark.AbortWrite(&tok)
		}
		if permit != nil {
			permit.Release(true)
		}
		resetExtBatch()
		p.recordQueryMetrics(st, qStart, poolWaitUs, bytesIn, relayStats{}, true, execCount, batchQueryType)
		return true
	}

	st.backendInFlight = true
	p.mu.Lock()
	whost, wsock, wport := p.host, p.sockDir, p.port
	p.mu.Unlock()
	b := st.currentBackend
	stopWatch := watchClientDisconnect(qctx, st.client, func() {
		if st.metrics != nil {
			st.metrics.RecordClientDisconnect()
			st.metrics.RecordQueryCancellation()
		}
		st.cancelActiveQuery()
		sendBackendCancel(whost, wsock, wport, b.BackendPID, b.BackendSecret)
		_ = b.Conn.Close()
	})
	var onCommit commitBoundaryHook
	if strictRAW && tok.active {
		onCommit = func(cb *BackendConn, txStatus byte, hadErr bool, sawCommitTag bool, sawRollbackTag bool) {
			p.finalizeCommitBoundary(st, cb, &tok, batchHasDDL || st.txHasDDL, txStatus, hadErr, sawCommitTag, sawRollbackTag)
		}
	}
	rc := runBatchOnBackend(st.currentBackend, false, poolWaitUs, strictRAW && tok.active, onCommit)
	stopWatch()
	if permit != nil {
		permit.Release(rc < 0)
	}
	resetExtBatch()
	st.backendInFlight = false
	if rc == -1 {
		if strictRAW && tok.active {
			p.watermark.MarkUncertain(&tok)
		}
		p.releaseCurrent(st, true)
		return false
	}
	if strictRAW {
		if tok.active {
			p.watermark.MarkUncertain(&tok)
		}
		if terminatorType == 'S' {
			if st.txStatus == 'I' {
				st.txHasWrites = false
				st.txHasDDL = false
				st.implicitTxHasWrites = false
			} else if !batchHadErr {
				st.txHasWrites = nextTxHasWrites
				st.implicitTxHasWrites = false
				if batchHasDDL {
					st.txHasDDL = true
				}
			}
			if !mayCommitWrite && !batchHadErr && st.txStatus == 'I' && st.currentBackend != nil && !p.watermark.IsKnown() && !p.watermark.IsUncertain() {
				if wlsn, lok := queryLSNBackend(st.currentBackend, "SELECT pg_current_wal_lsn()::text"); lok && wlsn > 0 {
					p.watermark.ObservePrimaryBaseline(baselineGenSeq, wlsn)
				}
			}
		} else if !batchHadErr {
			st.txHasWrites = nextTxHasWrites
			st.implicitTxHasWrites = nextImplicitWrites
			if batchHasDDL {
				st.txHasDDL = true
			}
		}
	}
	if terminatorType == 'S' {
		if st.clientPortals != nil {
			clear(st.clientPortals)
		}
		p.updateTxCount(st)
		if st.txStatus == 'I' && !st.sessionPinned {
			p.releaseCurrent(st, false)
		}
	}
	return true
}

func (p *TenantPool) ServeClient(client net.Conn, startupUser, expectedPass string, touchActivity func(), metrics *MetricsRegistry, cancelReg *CancelRegistry, clientIdleTimeoutMS int) {
	clientID := p.clientSeq.Add(1)
	gwPID := uint32(10000 + (clientID % 50000))
	var gwSecret uint32
	var sb [4]byte
	if _, err := rand.Read(sb[:]); err == nil {
		gwSecret = binary.BigEndian.Uint32(sb[:])
	}
	if gwSecret == 0 {
		gwSecret = uint32(0x9e3779b9 ^ (clientID * 2654435761))
	}

	if !p.authenticateClient(client, startupUser, expectedPass, gwPID, gwSecret, metrics) {
		return
	}

	_ = client.SetDeadline(time.Time{})

	p.mu.Lock()
	bufBudget := p.bufBudget
	sessMaxBytes := p.sessionBufMaxBytes
	sessMaxMsgs := p.sessionBufMaxMsgs
	p.mu.Unlock()
	if sessMaxBytes <= 0 {
		sessMaxBytes = 32 * 1024 * 1024
	}
	if sessMaxMsgs <= 0 {
		sessMaxMsgs = 4096
	}
	var tracker *SessionBufferTracker
	if bufBudget != nil {
		tracker = bufBudget.NewSession(sessMaxBytes, sessMaxMsgs)
	} else {
		tracker = NewBufferBudget(0).NewSession(sessMaxBytes, sessMaxMsgs)
	}

	baseCtx := p.poolCtx
	if baseCtx == nil {
		baseCtx = context.Background()
	}
	sessCtx, sessCancel := context.WithCancel(baseCtx)

	st := &clientSessionState{
		client:        client,
		startupUser:   startupUser,
		clientID:      clientID,
		gwPID:         gwPID,
		gwSecret:      gwSecret,
		metrics:       metrics,
		cancelReg:     cancelReg,
		sessionCtx:    sessCtx,
		sessionCancel: sessCancel,
		sessionVars:   make(map[string]string),
		clientStmts:   make(map[string]PreparedDef),
		clientPortals: make(map[string]string),
		txStatus:      'I',
		bufTracker:    tracker,
		touchActivity: touchActivity,
	}
	if cancelReg != nil {
		cancelReg.RegisterSession(gwPID, gwSecret, st.cancelActiveQuery)
	}
	cleanup := func() {
		sessCancel()
		if cancelReg != nil {
			cancelReg.UnregisterSession(gwPID, gwSecret)
		}
		if st.bufTracker != nil {
			st.bufTracker.ReleaseAll()
		}
		if st.sessionPinned {
			p.pinnedClients.Add(-1)
		}
		if st.inTxCounted {
			p.activeTxCount.Add(-1)
			if gov := p.getWriteGovernor(); gov != nil {
				gov.RecordTxEnd(time.Since(st.txStartedAt))
			}
		}
		p.releaseCurrent(st, st.txStatus != 'I' || st.sessionPinned || st.backendInFlight)
	}
	defer cleanup()

	var extBatch []extMsg
	extBatchBytes := 0

	for {
		if clientIdleTimeoutMS > 0 {
			_ = client.SetReadDeadline(time.Now().Add(time.Duration(clientIdleTimeoutMS) * time.Millisecond))
		}
		mtype, mbody, err := ReadPGPacket(client)
		if err != nil {
			return
		}
		if clientIdleTimeoutMS > 0 {
			_ = client.SetReadDeadline(time.Time{})
		}

		switch mtype {
		case 'X':
			return
		case 'Q':
			if !p.handleSimpleQuery(st, mbody) {
				return
			}
		case 'P', 'B', 'D', 'E', 'C':
			pktBytes := 5 + len(mbody)
			if err := st.bufTracker.Reserve(pktBytes); err != nil {
				extBatch = nil
				extBatchBytes = 0
				st.bufTracker.ReleaseAll()
				if metrics != nil {
					metrics.RecordProtocolError()
				}
				_, _ = client.Write(BuildErrorResponse("FATAL", "54000", err.Error()))
				return
			}
			extBatchBytes += pktBytes
			extBatch = append(extBatch, extMsg{msgType: mtype, body: mbody})
		case 'S', 'H':
			if !p.handleExtendedBatch(st, mtype, mbody, &extBatch, &extBatchBytes) {
				return
			}
		default:
			if metrics != nil {
				metrics.RecordProtocolError()
			}
			if _, err := client.Write(BuildErrorResponse("ERROR", "08P01", "unsupported frontend message type")); err != nil {
				return
			}
			if _, err := client.Write(BuildReadyForQuery(st.txStatus)); err != nil {
				return
			}
		}
	}
}

func (p *TenantPool) acquireSlot(ctx context.Context) error {
	if ctx == nil {
		ctx = context.Background()
	}
	if p.draining.Load() {
		return fmt.Errorf("tenant %s is draining", p.tenantID)
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	if p.manager != nil {
		if err := p.manager.acquireGlobalBackendSlot(ctx); err != nil {
			return err
		}
	}
	stopAfter := context.AfterFunc(ctx, func() {
		p.semMu.Lock()
		p.semCond.Broadcast()
		p.semMu.Unlock()
	})
	defer stopAfter()

	deadline := time.Now().Add(10 * time.Second)
	p.semMu.Lock()
	defer p.semMu.Unlock()

	for p.activeBackends >= p.maxBackends {
		if p.draining.Load() {
			if p.manager != nil {
				p.manager.releaseGlobalBackendSlot()
			}
			return fmt.Errorf("tenant %s is draining", p.tenantID)
		}
		if err := ctx.Err(); err != nil {
			if p.manager != nil {
				p.manager.releaseGlobalBackendSlot()
			}
			return err
		}
		rem := time.Until(deadline)
		if rem <= 0 {
			if p.manager != nil {
				p.manager.releaseGlobalBackendSlot()
			}
			return fmt.Errorf("backend connection pool saturated for tenant %s", p.tenantID)
		}
		timer := time.AfterFunc(rem, func() {
			p.semCond.Broadcast()
		})
		p.semCond.Wait()
		timer.Stop()
	}
	if p.draining.Load() {
		if p.manager != nil {
			p.manager.releaseGlobalBackendSlot()
		}
		return fmt.Errorf("tenant %s is draining", p.tenantID)
	}
	p.activeBackends++
	return nil
}

func (p *TenantPool) releaseSlot() {
	p.semMu.Lock()
	if p.activeBackends > 0 {
		p.activeBackends--
	}
	p.semMu.Unlock()
	p.semCond.Signal()
	if p.manager != nil {
		p.manager.releaseGlobalBackendSlot()
	}
}

func (p *TenantPool) acquireBackend(ctx context.Context, clientID uint64) (*BackendConn, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	if err := p.acquireSlot(ctx); err != nil {
		return nil, err
	}

	now := time.Now()
	timeout := time.Duration(p.idleTimeoutSec.Load()) * time.Second
	for {
		var b *BackendConn
		p.mu.Lock()
		if !p.suspended {
			if n := len(p.idlePool); n > 0 {
				b = p.idlePool[n-1]
				p.idlePool = p.idlePool[:n-1]
			}
		}
		p.mu.Unlock()

		if b == nil {
			break
		}
		if now.Sub(b.LastUsed) >= timeout {
			b.Close()
			continue
		}
		if b.LastClientID != clientID {
			if !execSimpleBackend(b, "DISCARD ALL;") {
				b.Close()
				continue
			}
			b.LastClientID = clientID
			clear(b.PreparedStmts)
		} else if !execSimpleBackend(b, "") {
			b.Close()
			continue
		}
		return b, nil
	}

	if err := ctx.Err(); err != nil {
		p.releaseSlot()
		return nil, err
	}

	p.mu.Lock()
	host, sockDir, port, pass, wake, suspended := p.host, p.sockDir, p.port, p.appPassword, p.wakeFn, p.suspended
	p.mu.Unlock()

	var b *BackendConn
	var err error
	if suspended || port <= 0 {
		if wake == nil {
			p.releaseSlot()
			return nil, fmt.Errorf("tenant %s is suspended and wake function is unavailable", p.tenantID)
		}
		log.Printf("[air-gateway] tenant=%s is suspended (port=%d); holding query and waking primary", p.tenantID, port)
		wroute, werr := wake()
		if werr != nil {
			p.releaseSlot()
			return nil, fmt.Errorf("wake tenant %s failed: %w", p.tenantID, werr)
		}
		if err := ctx.Err(); err != nil {
			p.releaseSlot()
			return nil, err
		}
		if wroute.Port <= 0 {
			p.releaseSlot()
			return nil, fmt.Errorf("wake tenant %s returned invalid port %d", p.tenantID, wroute.Port)
		}
		p.UpdateEndpoint(wroute.Host, wroute.SockDir, wroute.Port, wroute.AppPassword)
		p.mu.Lock()
		host, sockDir, port, pass = p.host, p.sockDir, p.port, p.appPassword
		p.mu.Unlock()
		b, err = p.dialAndStartupCtx(ctx, host, sockDir, port, pass, clientID)
	} else {
		b, err = p.dialAndStartupCtx(ctx, host, sockDir, port, pass, clientID)
		if err != nil && ctx.Err() == nil && wake != nil {
			if wroute, werr := wake(); werr == nil && wroute.Port > 0 && ctx.Err() == nil {
				p.UpdateEndpoint(wroute.Host, wroute.SockDir, wroute.Port, wroute.AppPassword)
				p.mu.Lock()
				host, sockDir, port, pass = p.host, p.sockDir, p.port, p.appPassword
				p.mu.Unlock()
				b, err = p.dialAndStartupCtx(ctx, host, sockDir, port, pass, clientID)
			}
		}
	}
	if err != nil {
		p.releaseSlot()
		return nil, err
	}
	return b, nil
}

func (p *TenantPool) releaseBackend(b *BackendConn, dirty bool) {
	if b == nil {
		return
	}
	if dirty {
		b.Close()
		p.releaseSlot()
		return
	}
	b.LastUsed = time.Now()
	p.mu.Lock()
	if len(p.idlePool) < p.maxBackends {
		p.idlePool = append(p.idlePool, b)
		p.mu.Unlock()
		p.releaseSlot()
		return
	}
	p.mu.Unlock()
	b.Close()
	p.releaseSlot()
}

func (p *TenantPool) acquireReadBackend(ctx context.Context, clientID uint64) (*BackendConn, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	now := time.Now()
	timeout := time.Duration(p.idleTimeoutSec.Load()) * time.Second
	for {
		var b *BackendConn
		p.mu.Lock()
		if n := len(p.readIdlePool); n > 0 {
			b = p.readIdlePool[n-1]
			p.readIdlePool = p.readIdlePool[:n-1]
		}
		p.mu.Unlock()

		if b == nil {
			break
		}
		if now.Sub(b.LastUsed) >= timeout {
			b.Close()
			continue
		}
		if b.LastClientID != clientID {
			if !execSimpleBackend(b, "DISCARD ALL;") {
				b.Close()
				continue
			}
			b.LastClientID = clientID
			clear(b.PreparedStmts)
			b.ReadWatermark = ""
		} else if !execSimpleBackend(b, "") {
			b.Close()
			continue
		}
		return b, nil
	}

	p.mu.Lock()
	rhost, rsock, rport, pass := p.readHost, p.readSockDir, p.readPort, p.appPassword
	p.mu.Unlock()
	if rport <= 0 && rsock == "" {
		return nil, fmt.Errorf("read engine disabled")
	}
	return p.dialAndStartupCtx(ctx, rhost, rsock, rport, pass, clientID, p.readTLS)
}

func (p *TenantPool) releaseReadBackend(b *BackendConn, dirty bool) {
	if b == nil {
		return
	}
	if dirty {
		b.Close()
		return
	}
	b.LastUsed = time.Now()
	p.mu.Lock()
	if len(p.readIdlePool) < p.maxBackends {
		p.readIdlePool = append(p.readIdlePool, b)
		p.mu.Unlock()
		return
	}
	p.mu.Unlock()
	b.Close()
}

func (p *TenantPool) dialAndStartup(host, sockDir string, port int, appPass string, clientID uint64) (*BackendConn, error) {
	return p.dialAndStartupCtx(context.Background(), host, sockDir, port, appPass, clientID)
}

func (p *TenantPool) dialAndStartupCtx(ctx context.Context, host, sockDir string, port int, appPass string, clientID uint64, readTLS ...*tls.Config) (*BackendConn, error) {
	conn, err := dialBackendSocketCtx(ctx, host, sockDir, port)
	if err != nil {
		return nil, fmt.Errorf("failed to connect to tenant backend on port %d: %w", port, err)
	}
	if len(readTLS) != 0 {
		conn, err = dialReadEngineTLS(ctx, conn, host, readTLS[0])
		if err != nil {
			return nil, err
		}
	}
	b := &BackendConn{
		Conn:          conn,
		LastClientID:  clientID,
		PreparedStmts: make(map[string]struct{}),
	}

	startup := BuildStartupMessage(map[string]string{
		"user":             p.tenantID,
		"database":         p.tenantID,
		"application_name": "air-pooler",
	})
	if _, err := b.Conn.Write(startup); err != nil {
		b.Close()
		return nil, fmt.Errorf("failed to write startup to backend: %w", err)
	}

	for {
		t, body, err := ReadPGPacket(b.Conn)
		if err != nil {
			b.Close()
			return nil, fmt.Errorf("backend closed during startup: %w", err)
		}
		switch t {
		case 'R':
			if len(body) < 4 {
				b.Close()
				return nil, fmt.Errorf("malformed AuthRequest from backend")
			}
			code := binary.BigEndian.Uint32(body[:4])
			switch code {
			case 0:
				continue
			case 3:
				if _, err := b.Conn.Write(BuildPasswordMessage(appPass)); err != nil {
					b.Close()
					return nil, fmt.Errorf("failed to send cleartext password to backend: %w", err)
				}
			case 10:
				if err := SCRAMSHA256ClientAuth(b.Conn, p.tenantID, appPass); err != nil {
					b.Close()
					return nil, err
				}
			default:
				b.Close()
				return nil, fmt.Errorf("unsupported backend auth method: %d", code)
			}
		case 'K':
			if len(body) >= 8 {
				b.BackendPID = binary.BigEndian.Uint32(body[0:4])
				b.BackendSecret = binary.BigEndian.Uint32(body[4:8])
			}
		case 'Z':
			if len(body) > 0 {
				return b, nil
			}
		case 'E':
			b.Close()
			return nil, fmt.Errorf("backend startup error")
		}
	}
}

func parsePGLSN(s string) uint64 {
	slash := strings.IndexByte(s, '/')
	if slash <= 0 || slash+1 >= len(s) {
		return 0
	}
	hi, err1 := strconv.ParseUint(s[:slash], 16, 64)
	lo, err2 := strconv.ParseUint(s[slash+1:], 16, 64)
	if err1 != nil || err2 != nil {
		return 0
	}
	return (hi << 32) | (lo & 0xffffffff)
}

func queryLSNBackend(b *BackendConn, sql string) (uint64, bool) {
	if b == nil {
		return 0, false
	}
	if _, err := b.Conn.Write(BuildSimpleQuery(sql)); err != nil {
		return 0, false
	}
	var lsn uint64
	ok := false
	for {
		t, body, err := ReadPGPacket(b.Conn)
		if err != nil {
			return 0, false
		}
		switch t {
		case 'D':
			if len(body) >= 6 {
				ncols := binary.BigEndian.Uint16(body[:2])
				if ncols >= 1 {
					flen := int32(binary.BigEndian.Uint32(body[2:6]))
					if flen > 0 && 6+int(flen) <= len(body) {
						lsn = parsePGLSN(string(body[6 : 6+int(flen)]))
						ok = lsn > 0
					}
				}
			}
		case 'E':
			ok = false
		case 'Z':
			return lsn, ok
		}
	}
}

func execSimpleBackend(b *BackendConn, sql string) bool {
	if _, err := b.Conn.Write(BuildSimpleQuery(sql)); err != nil {
		return false
	}
	return drainUntilReadyBackend(b)
}

func drainUntilReadyBackend(b *BackendConn) bool {
	for {
		t, _, err := ReadPGPacket(b.Conn)
		if err != nil {
			return false
		}
		if t == 'E' {
			return false
		}
		if t == 'Z' {
			return true
		}
	}
}

func relayCopyIn(b *BackendConn, client io.ReadWriter) bool {
	for {
		ct, cbody, err := ReadPGPacket(client)
		if err != nil {
			return false
		}
		if ct != 'd' && ct != 'c' && ct != 'f' {
			return false
		}
		if _, err := b.Conn.Write(BuildPGMessage(ct, cbody)); err != nil {
			return false
		}
		if ct == 'c' || ct == 'f' {
			return true
		}
	}
}

func relayUntilReady(b *BackendConn, client io.ReadWriter) (stats relayStats, txStatus byte, hadErr bool, ok bool) {
	return relayUntilReadyWithHook(b, client, false, nil)
}

func relayUntilReadyWithHook(b *BackendConn, client io.ReadWriter, holdCommitBoundary bool, onCommit commitBoundaryHook) (stats relayStats, txStatus byte, hadErr bool, ok bool) {
	txStatus = 'I'
	var heldMsgs []byte
	holding := false
	sawCommitTag := false
	sawRollbackTag := false
	for {
		t, body, err := ReadPGPacket(b.Conn)
		if err != nil {
			return stats, txStatus, hadErr, false
		}
		stats.bytesOut += uint64(5 + len(body))
		if t == 'D' {
			stats.rowsReturned++
			stats.dataRowBytes += uint64(len(body))
		}
		if t == 'E' {
			hadErr = true
		}
		if t == 'C' {
			tag := parseCommandCompleteTag(body)
			if isCommitCommandTag(tag) {
				sawCommitTag = true
			} else if isRollbackCommandTag(tag) {
				sawRollbackTag = true
			}
			if holdCommitBoundary {
				holding = true
			}
		}
		if t == 'Z' && holdCommitBoundary {
			holding = true
		}

		msg := BuildPGMessage(t, body)
		if holding {
			heldMsgs = append(heldMsgs, msg...)
		} else {
			if _, err := client.Write(msg); err != nil {
				return stats, txStatus, hadErr, false
			}
		}

		if t == 'G' {
			if !relayCopyIn(b, client) {
				return stats, txStatus, hadErr, false
			}
			continue
		}
		if t == 'Z' && len(body) > 0 {
			txStatus = body[0]
			if holdCommitBoundary && onCommit != nil {
				onCommit(b, txStatus, hadErr, sawCommitTag, sawRollbackTag)
			}
			if len(heldMsgs) > 0 {
				if _, err := client.Write(heldMsgs); err != nil {
					return stats, txStatus, hadErr, false
				}
			}
			return stats, txStatus, hadErr, true
		}
	}
}

func relayFlushBatch(b *BackendConn, client io.ReadWriter, batch []extMsg) (stats relayStats, hadErr bool, ok bool) {
	return relayFlushBatchWithHook(b, client, batch, false, nil)
}

func relayFlushBatchWithHook(b *BackendConn, client io.ReadWriter, batch []extMsg, holdCommitBoundary bool, onCommit commitBoundaryHook) (stats relayStats, hadErr bool, ok bool) {
	commitPublished := false
	sawCommitTag := false
	sawRollbackTag := false
	forwardPkt := func() (byte, []byte, bool) {
		for {
			t, body, err := ReadPGPacket(b.Conn)
			if err != nil {
				return 0, nil, false
			}
			stats.bytesOut += uint64(5 + len(body))
			if t == 'D' {
				stats.rowsReturned++
				stats.dataRowBytes += uint64(len(body))
			}
			if t == 'E' {
				hadErr = true
			}
			if t == 'C' {
				tag := parseCommandCompleteTag(body)
				if isCommitCommandTag(tag) {
					sawCommitTag = true
					if holdCommitBoundary && onCommit != nil && !commitPublished {
						onCommit(b, 'I', false, true, false)
						commitPublished = true
					}
				} else if isRollbackCommandTag(tag) {
					sawRollbackTag = true
				}
			}
			if _, err := client.Write(BuildPGMessage(t, body)); err != nil {
				return 0, nil, false
			}
			if t == 'N' || t == 'S' || t == 'A' {
				continue
			}
			return t, body, true
		}
	}

	for _, m := range batch {
		if m.msgType == 'H' || hadErr {
			break
		}
		switch m.msgType {
		case 'P', 'B', 'C':
			if _, _, ok := forwardPkt(); !ok {
				return stats, hadErr, false
			}
		case 'D':
			t, _, ok := forwardPkt()
			if !ok {
				return stats, hadErr, false
			}
			if t == 't' {
				if _, _, ok := forwardPkt(); !ok {
					return stats, hadErr, false
				}
			}
		case 'E':
			for {
				t, _, ok := forwardPkt()
				if !ok {
					return stats, hadErr, false
				}
				if t == 'G' {
					if !relayCopyIn(b, client) {
						return stats, hadErr, false
					}
					continue
				}
				if t == 'C' || t == 'I' || t == 's' || t == 'E' {
					break
				}
			}
		}
	}
	if holdCommitBoundary && onCommit != nil && !commitPublished {
		txStatus := byte('I')
		if hadErr {
			txStatus = 'E'
		}
		onCommit(b, txStatus, hadErr, sawCommitTag, sawRollbackTag)
	}
	return stats, hadErr, true
}

// PoolManager is a thread-safe registry of per-tenant TenantPool instances.
type PoolManager struct {
	readTLS        *tls.Config
	maxBackends    int
	idleTimeoutSec int

	mu                   sync.Mutex
	readHost             string
	readSockDir          string
	readPort             int
	metering             *MeteringLogger
	writeGov             *WriteGovernor
	bufBudget            *BufferBudget
	sessionBufMaxBytes   int64
	sessionBufMaxMsgs       int
	lazyLSN                 bool
	tenantRAWEnabled        bool
	singleGatewayWriteOwner bool
	pools                   map[string]*TenantPool
	maxAggregateBackends    int
	peerCount               atomic.Int32
	globalSemMu             sync.Mutex
	globalSemCond           *sync.Cond
	activeGlobalBackends    int
}

func NewPoolManager(maxBackends, idleTimeoutSec int, readTLS ...*tls.Config) *PoolManager {
	if idleTimeoutSec <= 0 {
		idleTimeoutSec = 300
	}
	manager := &PoolManager{
		maxBackends:             maxBackends,
		idleTimeoutSec:          idleTimeoutSec,
		singleGatewayWriteOwner: true,
		pools:                   make(map[string]*TenantPool),
	}
	manager.peerCount.Store(1)
	manager.globalSemCond = sync.NewCond(&manager.globalSemMu)
	if len(readTLS) > 0 {
		manager.readTLS = readTLS[0]
	}
	return manager
}

// SetAggregateMaxBackends configures the cluster-wide writer backend connection cap.
func (pm *PoolManager) SetAggregateMaxBackends(limit int) {
	pm.globalSemMu.Lock()
	pm.maxAggregateBackends = limit
	pm.globalSemMu.Unlock()
	if pm.globalSemCond != nil {
		pm.globalSemCond.Broadcast()
	}
}

// SetPeerCount updates the active Gateway instance count used to share the aggregate writer limit.
func (pm *PoolManager) SetPeerCount(n int) {
	if n < 1 {
		n = 1
	}
	pm.peerCount.Store(int32(n))
	if pm.globalSemCond != nil {
		pm.globalSemCond.Broadcast()
	}
}

// EffectiveMaxWriterBackends returns this Gateway's share of the aggregate writer backend limit (0 = unlimited).
func (pm *PoolManager) EffectiveMaxWriterBackends() int {
	pm.globalSemMu.Lock()
	agg := pm.maxAggregateBackends
	pm.globalSemMu.Unlock()
	if agg <= 0 {
		return 0
	}
	peers := int(pm.peerCount.Load())
	if peers < 1 {
		peers = 1
	}
	share := agg / peers
	if share < 1 {
		share = 1
	}
	return share
}

// ActiveWriterBackends returns the number of currently checked-out writer backends on this Gateway.
func (pm *PoolManager) ActiveWriterBackends() int {
	pm.globalSemMu.Lock()
	defer pm.globalSemMu.Unlock()
	return pm.activeGlobalBackends
}

func (pm *PoolManager) acquireGlobalBackendSlot(ctx context.Context) error {
	limit := pm.EffectiveMaxWriterBackends()
	if limit <= 0 {
		pm.globalSemMu.Lock()
		pm.activeGlobalBackends++
		pm.globalSemMu.Unlock()
		return nil
	}
	if ctx == nil {
		ctx = context.Background()
	}
	stopAfter := context.AfterFunc(ctx, func() {
		pm.globalSemMu.Lock()
		if pm.globalSemCond != nil {
			pm.globalSemCond.Broadcast()
		}
		pm.globalSemMu.Unlock()
	})
	defer stopAfter()

	deadline := time.Now().Add(10 * time.Second)
	pm.globalSemMu.Lock()
	defer pm.globalSemMu.Unlock()
	if pm.globalSemCond == nil {
		pm.globalSemCond = sync.NewCond(&pm.globalSemMu)
	}
	for {
		peers := int(pm.peerCount.Load())
		if peers < 1 {
			peers = 1
		}
		if pm.maxAggregateBackends <= 0 {
			break
		}
		curLimit := pm.maxAggregateBackends / peers
		if curLimit < 1 {
			curLimit = 1
		}
		if pm.activeGlobalBackends < curLimit {
			break
		}
		if err := ctx.Err(); err != nil {
			return err
		}
		rem := time.Until(deadline)
		if rem <= 0 {
			return fmt.Errorf("aggregate writer backend connection limit reached (%d/%d across %d gateway(s))", pm.activeGlobalBackends, pm.maxAggregateBackends, peers)
		}
		timer := time.AfterFunc(rem, func() {
			pm.globalSemCond.Broadcast()
		})
		pm.globalSemCond.Wait()
		timer.Stop()
	}
	pm.activeGlobalBackends++
	return nil
}

func (pm *PoolManager) releaseGlobalBackendSlot() {
	pm.globalSemMu.Lock()
	if pm.activeGlobalBackends > 0 {
		pm.activeGlobalBackends--
	}
	cond := pm.globalSemCond
	pm.globalSemMu.Unlock()
	if cond != nil {
		cond.Signal()
	}
}

func (pm *PoolManager) SetWriteGovernor(g *WriteGovernor) {
	pm.mu.Lock()
	defer pm.mu.Unlock()
	pm.writeGov = g
	for _, p := range pm.pools {
		if p != nil {
			p.SetWriteGovernor(g)
		}
	}
}

func (pm *PoolManager) WriteGovernor() *WriteGovernor {
	pm.mu.Lock()
	defer pm.mu.Unlock()
	return pm.writeGov
}

func (pm *PoolManager) SetBufferBudget(b *BufferBudget, sessionMaxBytes int64, sessionMaxMsgs int) {
	pm.mu.Lock()
	defer pm.mu.Unlock()
	pm.bufBudget = b
	pm.sessionBufMaxBytes = sessionMaxBytes
	pm.sessionBufMaxMsgs = sessionMaxMsgs
	for _, p := range pm.pools {
		if p != nil {
			p.SetBufferBudget(b, sessionMaxBytes, sessionMaxMsgs)
		}
	}
}

func (pm *PoolManager) BufferBudget() *BufferBudget {
	pm.mu.Lock()
	defer pm.mu.Unlock()
	return pm.bufBudget
}

func (pm *PoolManager) SetLazyLSN(enabled bool) {
	pm.mu.Lock()
	defer pm.mu.Unlock()
	pm.lazyLSN = enabled
	for _, p := range pm.pools {
		if p != nil {
			p.SetLazyLSN(enabled)
		}
	}
}

// SetTenantReadAfterWrite enables or disables opt-in tenant-level read-after-write routing across all tenant pools.
func (pm *PoolManager) SetTenantReadAfterWrite(enabled bool) {
	pm.mu.Lock()
	defer pm.mu.Unlock()
	pm.tenantRAWEnabled = enabled
	for _, p := range pm.pools {
		if p != nil {
			p.SetTenantReadAfterWrite(enabled)
		}
	}
}

// SetSingleGatewayWriteOwnership marks whether this Gateway is the sole writer owner for its tenants.
func (pm *PoolManager) SetSingleGatewayWriteOwnership(owned bool) {
	pm.mu.Lock()
	defer pm.mu.Unlock()
	pm.singleGatewayWriteOwner = owned
	for _, p := range pm.pools {
		if p != nil {
			p.SetSingleGatewayWriteOwnership(owned)
		}
	}
}

func (pm *PoolManager) SetMeteringLogger(m *MeteringLogger) {
	pm.mu.Lock()
	defer pm.mu.Unlock()
	pm.metering = m
	for _, p := range pm.pools {
		if p != nil {
			p.SetMeteringLogger(m)
		}
	}
}

func (pm *PoolManager) SetReadEngineEndpoint(host, sockDir string, port int) {
	pm.mu.Lock()
	defer pm.mu.Unlock()
	pm.readHost = host
	pm.readSockDir = sockDir
	pm.readPort = port
	for _, p := range pm.pools {
		if p != nil {
			p.SetReadEngineEndpoint(host, sockDir, port)
		}
	}
}

func (pm *PoolManager) GetOrCreate(route TenantRoute, wakeFn WakeFn) *TenantPool {
	pm.mu.Lock()
	defer pm.mu.Unlock()
	if p, ok := pm.pools[route.TenantID]; ok {
		if wakeFn != nil {
			p.SetWakeFn(wakeFn)
		}
		p.UpdateGenerationAndEpoch(route.Generation, route.FencingEpoch)
		if route.State == "SUSPENDED" {
			if route.AppPassword != "" {
				p.mu.Lock()
				p.appPassword = route.AppPassword
				p.mu.Unlock()
			}
			p.MarkSuspended()
		} else {
			p.UpdateEndpoint(route.Host, route.SockDir, route.Port, route.AppPassword)
		}
		return p
	}
	p := NewTenantPool(route.TenantID, route.Host, route.SockDir, route.Port, route.AppPassword, pm.maxBackends, pm.idleTimeoutSec)
	p.manager = pm
	p.readTLS = pm.readTLS
	p.UpdateGenerationAndEpoch(route.Generation, route.FencingEpoch)
	if route.State == "SUSPENDED" {
		p.MarkSuspended()
	}
	if pm.readPort > 0 || pm.readSockDir != "" {
		p.SetReadEngineEndpoint(pm.readHost, pm.readSockDir, pm.readPort)
	}
	if pm.metering != nil {
		p.SetMeteringLogger(pm.metering)
	}
	if pm.writeGov != nil {
		p.SetWriteGovernor(pm.writeGov)
	}
	if pm.bufBudget != nil || pm.sessionBufMaxBytes > 0 || pm.sessionBufMaxMsgs > 0 {
		p.SetBufferBudget(pm.bufBudget, pm.sessionBufMaxBytes, pm.sessionBufMaxMsgs)
	}
	p.SetLazyLSN(pm.lazyLSN)
	p.SetTenantReadAfterWrite(pm.tenantRAWEnabled)
	p.SetSingleGatewayWriteOwnership(pm.singleGatewayWriteOwner)
	p.SetWakeFn(wakeFn)
	pm.pools[route.TenantID] = p
	return p
}

func (pm *PoolManager) EvictExpiredIdle() int {
	pm.mu.Lock()
	list := make([]*TenantPool, 0, len(pm.pools))
	for _, p := range pm.pools {
		if p != nil {
			list = append(list, p)
		}
	}
	pm.mu.Unlock()

	evicted := 0
	for _, p := range list {
		evicted += p.EvictExpiredIdle()
	}
	return evicted
}

func (pm *PoolManager) UpsertDiscovered(route TenantRoute) {
	pm.mu.Lock()
	p := pm.pools[route.TenantID]
	pm.mu.Unlock()
	if p == nil {
		return
	}
	p.UpdateGenerationAndEpoch(route.Generation, route.FencingEpoch)
	if route.State == "SUSPENDED" {
		p.MarkSuspended()
	} else {
		p.UpdateEndpoint(route.Host, route.SockDir, route.Port, route.AppPassword)
	}
}

func (pm *PoolManager) RemoveTenant(tenantID string) {
	pm.mu.Lock()
	p := pm.pools[tenantID]
	delete(pm.pools, tenantID)
	pm.mu.Unlock()
	if p != nil {
		p.Close()
	}
}

func (pm *PoolManager) RequestDrain(tenantID string, timeout time.Duration) error {
	pm.mu.Lock()
	p := pm.pools[tenantID]
	pm.mu.Unlock()
	if p == nil {
		return nil
	}
	return p.RequestDrain(timeout)
}

func (pm *PoolManager) SetTenantMaxBackends(tenantID string, maxBackends int) {
	pm.mu.Lock()
	p := pm.pools[tenantID]
	pm.mu.Unlock()
	if p != nil {
		p.SetMaxBackends(maxBackends)
	}
}

func (pm *PoolManager) Snapshots() []PoolTenantSnapshot {
	pm.mu.Lock()
	list := make([]*TenantPool, 0, len(pm.pools))
	for _, p := range pm.pools {
		if p != nil {
			list = append(list, p)
		}
	}
	pm.mu.Unlock()

	out := make([]PoolTenantSnapshot, 0, len(list))
	for _, p := range list {
		out = append(out, p.Snapshot())
	}
	return out
}

func (pm *PoolManager) CloseAll() {
	pm.mu.Lock()
	list := make([]*TenantPool, 0, len(pm.pools))
	for _, p := range pm.pools {
		if p != nil {
			list = append(list, p)
		}
	}
	clear(pm.pools)
	pm.mu.Unlock()

	for _, p := range list {
		p.Close()
	}
}

// relayReadBackendBatch relays a read-engine Extended Query response to clientConn.
// Before fallbackCap bytes are buffered, an ErrorResponse ('E') triggers no client
// writes (streamStarted == false), allowing safe PostgreSQL fallback. Once the
// buffered response reaches fallbackCap, it flushes incrementally to clientConn
// (streamStarted == true) and never falls back to PostgreSQL even on mid-stream 'E'.
func relayReadBackendBatch(readConn, clientConn net.Conn, fallbackCap int) (rstats relayStats, txStatus byte, hadErr, streamStarted, clientOK bool) {
	rstats, txStatus, hadErr, streamStarted, _, clientOK = relayReadBackendBatchWithStatus(readConn, clientConn, fallbackCap)
	return
}

func relayReadBackendBatchWithStatus(readConn, clientConn net.Conn, fallbackCap int) (rstats relayStats, txStatus byte, hadErr, streamStarted, snapshotBehind, clientOK bool) {
	const flushChunkBytes = 64 * 1024
	if fallbackCap <= 0 {
		fallbackCap = 1 << 20
	}
	txStatus = 'I'
	clientOK = true
	outBuf := make([]byte, 0, 4096)

	flushOut := func() bool {
		if len(outBuf) == 0 {
			return true
		}
		if _, werr := clientConn.Write(outBuf); werr != nil {
			clientOK = false
			return false
		}
		outBuf = outBuf[:0]
		streamStarted = true
		return true
	}

	for {
		t, b, rerr := ReadPGPacket(readConn)
		if rerr != nil {
			hadErr = true
			return
		}
		msg := BuildPGMessage(t, b)
		rstats.bytesOut += uint64(len(msg))
		switch t {
		case 'E':
			hadErr = true
			if isSnapshotBehindError(b) {
				snapshotBehind = true
			}
		case 'D':
			rstats.rowsReturned++
			rstats.dataRowBytes += uint64(len(b))
		case 'Z':
			if len(b) > 0 {
				txStatus = b[0]
			}
		}

		if streamStarted {
			outBuf = append(outBuf, msg...)
			if len(outBuf) >= flushChunkBytes || t == 'Z' {
				if !flushOut() {
					return
				}
			}
		} else if !hadErr {
			outBuf = append(outBuf, msg...)
			if len(outBuf) >= fallbackCap && t != 'Z' {
				if !flushOut() {
					return
				}
			}
		}

		if t == 'Z' {
			break
		}
	}

	if hadErr && !streamStarted {
		return
	}
	if !flushOut() {
		return
	}
	return
}

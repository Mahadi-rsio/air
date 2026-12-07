package gateway

import (
	"bytes"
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
	"sort"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"golang.org/x/sync/singleflight"
)

func unquotePGStringLiteral(raw string) string {
	if len(raw) >= 2 && (raw[0] == 'E' || raw[0] == 'e' || raw[0] == 'B' || raw[0] == 'b' || raw[0] == 'X' || raw[0] == 'x' || raw[0] == 'N' || raw[0] == 'n') && raw[1] == '\'' {
		raw = raw[1:]
	}
	if len(raw) >= 2 && raw[0] == '\'' && raw[len(raw)-1] == '\'' {
		inner := raw[1 : len(raw)-1]
		return strings.ReplaceAll(inner, "''", "'")
	}
	if len(raw) >= 4 && raw[0] == '$' {
		if endTag := strings.IndexByte(raw[1:], '$'); endTag >= 0 {
			tagLen := endTag + 2
			if len(raw) >= 2*tagLen && raw[:tagLen] == raw[len(raw)-tagLen:] {
				return raw[tagLen : len(raw)-tagLen]
			}
		}
	}
	return raw
}

func isReservedReadWatermarkMutation(sql string) bool {
	if strings.TrimSpace(sql) == "" {
		return false
	}
	for _, toks := range LexPostgreSQL(sql) {
		for i := 0; i < len(toks); i++ {
			t := toks[i]
			if t.Kind != TokWord {
				continue
			}
			if t.Upper == "SET" || t.Upper == "RESET" {
				j := i + 1
				if j < len(toks) && toks[j].Kind == TokWord && (toks[j].Upper == "SESSION" || toks[j].Upper == "LOCAL") {
					j++
				}
				if j < len(toks) && toks[j].Kind == TokWord && toks[j].Upper == "AIR.READ_WATERMARK" {
					return true
				}
				if j+2 < len(toks) &&
					toks[j].Kind == TokWord && toks[j].Upper == "AIR" &&
					toks[j+1].Kind == TokPunct && toks[j+1].Raw == "." &&
					toks[j+2].Kind == TokWord && toks[j+2].Upper == "READ_WATERMARK" {
					return true
				}
			} else if t.Upper == "SET_CONFIG" {
				if i+1 < len(toks) && toks[i+1].Kind == TokPunct && toks[i+1].Raw == "(" {
					depth := 1
					for k := i + 2; k < len(toks) && depth > 0; k++ {
						if toks[k].Kind == TokPunct {
							if toks[k].Raw == "(" {
								depth++
							} else if toks[k].Raw == ")" {
								depth--
								if depth == 0 {
									break
								}
							} else if toks[k].Raw == "," && depth == 1 {
								break
							}
						}
						if toks[k].Kind == TokString && strings.EqualFold(unquotePGStringLiteral(toks[k].Raw), "air.read_watermark") {
							return true
						}
					}
				}
			}
		}
	}
	return false
}

func isDiscardOrResetSQL(sql string) bool {
	for _, toks := range LexPostgreSQL(sql) {
		if len(toks) == 0 {
			continue
		}
		if toks[0].Kind == TokWord && (toks[0].Upper == "DISCARD" || toks[0].Upper == "RESET") {
			return true
		}
	}
	return false
}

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
	PreparedStmts *PreparedStmtLRU
	ReadWatermark string
	NeedsReset    bool

	closed    atomic.Bool
	closeOnce sync.Once
}

func (b *BackendConn) isClosed() bool {
	return b == nil || b.closed.Load()
}

func (b *BackendConn) Close() {
	if b == nil {
		return
	}
	b.closeOnce.Do(func() {
		b.closed.Store(true)
		if b.Conn != nil {
			_ = b.Conn.Close()
		}
	})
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

func dialPGBackendTLS(ctx context.Context, conn net.Conn, host string, cfg *tls.Config) (net.Conn, error) {
	if cfg == nil || conn.RemoteAddr().Network() == "unix" {
		return conn, nil
	}
	if ctx == nil {
		ctx = context.Background()
	}
	var sslReq [8]byte
	binary.BigEndian.PutUint32(sslReq[0:4], 8)
	binary.BigEndian.PutUint32(sslReq[4:8], SSLRequestCode)
	_ = conn.SetDeadline(time.Now().Add(5 * time.Second))
	if _, err := conn.Write(sslReq[:]); err != nil {
		_ = conn.Close()
		return nil, fmt.Errorf("pg backend SSLRequest write: %w", err)
	}
	var resp [1]byte
	if _, err := io.ReadFull(conn, resp[:]); err != nil {
		_ = conn.Close()
		return nil, fmt.Errorf("pg backend SSLRequest read: %w", err)
	}
	if resp[0] != 'S' {
		_ = conn.Close()
		return nil, fmt.Errorf("pg backend refused TLS upgrade (got %q)", resp[0])
	}
	_ = conn.SetDeadline(time.Time{})
	if host == "" {
		host = "127.0.0.1"
	}
	clientCfg := cfg.Clone()
	if clientCfg.ServerName == "" {
		clientCfg.ServerName = host
	}
	secure := tls.Client(conn, clientCfg)
	handshakeCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	if err := secure.HandshakeContext(handshakeCtx); err != nil {
		_ = conn.Close()
		return nil, fmt.Errorf("pg backend TLS handshake: %w", err)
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
	pendingSessionVars  map[string]string
	pendingResetAll     bool
	pendingResetKeys    map[string]struct{}
	txWritePermit       *WritePermit
	clientStmts         map[string]PreparedDef
	clientPortals       map[string]string
	currentBackend      *BackendConn
	txStatus            byte
	txStatusAtomic      atomic.Uint32
	inTxCounted         bool
	txStartedAt         time.Time
	sessionPinned       bool
	backendInFlight     bool
	backendInFlightAtom atomic.Bool
	extInFlight         bool
	extErrored          bool
	sessionWriteLSN     uint64
	sessionDirtyWrite   bool
	txHasDDL            bool
	txHasWrites         bool
	implicitTxHasWrites bool
	bufTracker          *SessionBufferTracker
	touchActivity       func()
	queryCPUStartUs     uint64
}

func (st *clientSessionState) setTxStatus(s byte) {
	st.txStatus = s
	st.txStatusAtomic.Store(uint32(s))
}

func (st *clientSessionState) getTxStatus() byte {
	if v := st.txStatusAtomic.Load(); v != 0 {
		return byte(v)
	}
	return st.txStatus
}

func (st *clientSessionState) setBackendInFlight(v bool) {
	st.backendInFlight = v
	st.backendInFlightAtom.Store(v)
}

func (st *clientSessionState) isBackendInFlight() bool {
	return st.backendInFlightAtom.Load()
}

func (st *clientSessionState) setClientStmt(name string, def PreparedDef) {
	if st.clientStmts == nil {
		st.clientStmts = make(map[string]PreparedDef)
	}
	st.clientStmts[name] = def
}

func (st *clientSessionState) setClientPortal(name, query string) {
	if st.clientPortals == nil {
		st.clientPortals = make(map[string]string)
	}
	st.clientPortals[name] = query
}

func (st *clientSessionState) applySessionVar(key, val string) {
	if st.txStatus == 'T' {
		if st.pendingResetKeys != nil {
			delete(st.pendingResetKeys, key)
		}
		if st.pendingSessionVars == nil {
			st.pendingSessionVars = make(map[string]string)
		}
		st.pendingSessionVars[key] = val
		return
	}
	if st.txStatus == 'I' {
		if st.sessionVars == nil {
			st.sessionVars = make(map[string]string)
		}
		st.sessionVars[key] = val
	}
}

func (st *clientSessionState) applySessionReset(key string) {
	if strings.EqualFold(key, "ALL") {
		if st.txStatus == 'T' {
			st.pendingResetAll = true
			clear(st.pendingSessionVars)
			clear(st.pendingResetKeys)
			return
		}
		if st.txStatus == 'I' {
			clear(st.sessionVars)
		}
		return
	}
	if st.txStatus == 'T' {
		delete(st.pendingSessionVars, key)
		if st.pendingResetKeys == nil {
			st.pendingResetKeys = make(map[string]struct{})
		}
		st.pendingResetKeys[key] = struct{}{}
		return
	}
	if st.txStatus == 'I' {
		delete(st.sessionVars, key)
	}
}

func (st *clientSessionState) finalizeTxSessionVars(hadErr, sawRollbackTag bool) {
	if st.txStatus == 'E' || hadErr || sawRollbackTag {
		st.pendingResetAll = false
		clear(st.pendingSessionVars)
		clear(st.pendingResetKeys)
		return
	}
	if st.txStatus == 'I' {
		if st.pendingResetAll {
			clear(st.sessionVars)
			st.pendingResetAll = false
		}
		for k := range st.pendingResetKeys {
			delete(st.sessionVars, k)
		}
		clear(st.pendingResetKeys)
		for k, v := range st.pendingSessionVars {
			if st.sessionVars == nil {
				st.sessionVars = make(map[string]string)
			}
			st.sessionVars[k] = v
		}
		clear(st.pendingSessionVars)
	}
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
	readHost          string
	readSockDir       string
	readPort          int
	readInternalToken string
	readIdlePool      []*BackendConn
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

	maxReadBackends    int
	readSemMu          sync.Mutex
	readSemCond        *sync.Cond
	activeReadBackends int

	wakeGroup          singleflight.Group
	backendTLS         *tls.Config
	authMethod         string
	extQueryTimeoutDur atomic.Int64

	stmtSeq                 atomic.Uint64
	clientSeq               atomic.Uint64
	pinnedClients           atomic.Int64
	pinMu                   sync.Mutex
	pinnedSessions          map[uint64]*clientSessionState
	activeTxCount           atomic.Int64
	draining                atomic.Bool
	manager                 *PoolManager
	readEngineLSN           atomic.Uint64
	readEngineLSNUpdatedAt  atomic.Int64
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
		maxReadBackends:    maxBackends,
		poolCtx:            poolCtx,
		poolCancel:         poolCancel,
		host:               host,
		sockDir:            sockDir,
		port:               port,
		appPassword:        appPassword,
		sessionBufMaxBytes: 8 * 1024 * 1024,
		sessionBufMaxMsgs:  4096,
		pinnedSessions:     make(map[uint64]*clientSessionState),
		watermark:          newTenantWatermarkTracker(""),
	}
	p.idleTimeoutSec.Store(int64(idleTimeoutSec))
	p.extQueryTimeoutDur.Store(int64(5 * time.Second))
	p.readEngineHealthy.Store(true)
	p.singleGatewayWriteOwner.Store(true)
	p.semCond = sync.NewCond(&p.semMu)
	p.readSemCond = sync.NewCond(&p.readSemMu)
	return p
}

// SetAuthMethod configures client authentication ("scram-sha-256" or "cleartext").
func (p *TenantPool) SetAuthMethod(method string) {
	p.mu.Lock()
	p.authMethod = strings.ToLower(strings.TrimSpace(method))
	p.mu.Unlock()
}

func (p *TenantPool) getAuthMethod() string {
	p.mu.Lock()
	m := p.authMethod
	p.mu.Unlock()
	return m
}

// SetBackendTLS configures TLS/mTLS for gateway-to-PG17 backend connections.
func (p *TenantPool) SetBackendTLS(cfg *tls.Config) {
	p.mu.Lock()
	p.backendTLS = cfg
	p.mu.Unlock()
}

func (p *TenantPool) getBackendTLS() *tls.Config {
	p.mu.Lock()
	cfg := p.backendTLS
	p.mu.Unlock()
	return cfg
}

// SetMaxReadBackends configures the concurrent Read Engine backend semaphore limit.
func (p *TenantPool) SetMaxReadBackends(n int) {
	if n <= 0 {
		return
	}
	p.readSemMu.Lock()
	p.maxReadBackends = n
	p.readSemCond.Broadcast()
	p.readSemMu.Unlock()
}

// SetExtQueryTimeout configures the extended-query batch execution timeout (default 5s).
func (p *TenantPool) SetExtQueryTimeout(d time.Duration) {
	if d > 0 {
		p.extQueryTimeoutDur.Store(int64(d))
	}
}

func (p *TenantPool) extQueryTimeout() time.Duration {
	if ns := p.extQueryTimeoutDur.Load(); ns > 0 {
		return time.Duration(ns)
	}
	return 5 * time.Second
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

func (p *TenantPool) maxPinnedClients() int64 {
	p.semMu.Lock()
	mb := p.maxBackends
	p.semMu.Unlock()
	cap := int64(mb / 5)
	if cap < 1 {
		cap = 1
	}
	return cap
}

func (p *TenantPool) tryPinSession(st *clientSessionState) bool {
	if st == nil {
		return false
	}
	if st.sessionPinned {
		return true
	}
	p.pinMu.Lock()
	defer p.pinMu.Unlock()
	if p.pinnedClients.Load() >= p.maxPinnedClients() {
		return false
	}
	st.sessionPinned = true
	p.pinnedClients.Add(1)
	if p.pinnedSessions == nil {
		p.pinnedSessions = make(map[uint64]*clientSessionState)
	}
	p.pinnedSessions[st.clientID] = st
	return true
}

func (p *TenantPool) unpinSession(st *clientSessionState) {
	if st == nil || !st.sessionPinned {
		return
	}
	p.pinMu.Lock()
	if p.pinnedSessions != nil {
		delete(p.pinnedSessions, st.clientID)
	}
	p.pinnedClients.Add(-1)
	st.sessionPinned = false
	p.pinMu.Unlock()
}

// UpdateReadEngineLSN updates the cached read-engine LSN from the push LSN stream.
func (p *TenantPool) UpdateReadEngineLSN(lsn uint64) {
	if p == nil || lsn == 0 {
		return
	}
	for {
		cur := p.readEngineLSN.Load()
		if lsn <= cur {
			break
		}
		if p.readEngineLSN.CompareAndSwap(cur, lsn) {
			break
		}
	}
	p.readEngineLSNUpdatedAt.Store(time.Now().UnixNano())
	p.recordReadEngineSuccess()
}

func (p *TenantPool) evictIdlePinnedSessions() int {
	p.pinMu.Lock()
	var toEvict []*clientSessionState
	for _, st := range p.pinnedSessions {
		if st != nil && !st.isBackendInFlight() && st.getTxStatus() == 'I' {
			toEvict = append(toEvict, st)
		}
	}
	p.pinMu.Unlock()
	for _, st := range toEvict {
		if st.sessionCancel != nil {
			st.sessionCancel()
		}
		if st.client != nil {
			_ = st.client.Close()
		}
	}
	return len(toEvict)
}

func (p *TenantPool) RequestDrain(timeout time.Duration) error {
	p.draining.Store(true)
	p.evictIdlePinnedSessions()
	hasActiveWork := func() bool {
		if p.activeTxCount.Load() > 0 || p.pinnedClients.Load() > 0 {
			return true
		}
		p.semMu.Lock()
		ab := p.activeBackends
		p.semMu.Unlock()
		return ab > 0
	}
	deadline := time.Now().Add(timeout)
	for hasActiveWork() {
		p.evictIdlePinnedSessions()
		if time.Now().After(deadline) {
			p.draining.Store(false)
			if n := p.pinnedClients.Load(); n > 0 && p.activeTxCount.Load() == 0 {
				return fmt.Errorf("drain vetoed: %d pinned client session(s)", n)
			}
			return fmt.Errorf("drain vetoed: %d active transaction(s) exceeded drain timeout", p.activeTxCount.Load())
		}
		time.Sleep(15 * time.Millisecond)
	}
	if evicted := p.evictIdlePinnedSessions(); evicted > 0 {
		waitDeadline := time.Now().Add(200 * time.Millisecond)
		for p.pinnedClients.Load() > 0 && time.Now().Before(waitDeadline) {
			time.Sleep(5 * time.Millisecond)
		}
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
	return p.authenticateClientWithHook(client, startupUser, expectedPass, gwPID, gwSecret, metrics, nil)
}

var pooledStartupPrefix = bytes.Join([][]byte{
	BuildAuthOK(),
	BuildParamStatus("server_version", "17.12"),
	BuildParamStatus("client_encoding", "UTF8"),
	BuildParamStatus("DateStyle", "ISO, MDY"),
	BuildParamStatus("standard_conforming_strings", "on"),
}, nil)

var pooledStartupReady = BuildReadyForQuery('I')

func (p *TenantPool) authenticateClientWithHook(client net.Conn, startupUser, expectedPass string, gwPID, gwSecret uint32, metrics *MetricsRegistry, postAuth func() error) bool {
	if expectedPass == "" {
		if metrics != nil {
			metrics.RecordAuthFailure()
		}
		_, _ = client.Write(BuildErrorResponse("FATAL", "28000", "tenant credentials unavailable"))
		return false
	}

	if p.getAuthMethod() == "scram-sha-256" {
		if err := SCRAMSHA256ServerAuth(client, expectedPass); err != nil {
			if metrics != nil {
				metrics.RecordAuthFailure()
			}
			_, _ = client.Write(BuildErrorResponse("FATAL", "28P01", fmt.Sprintf("password authentication failed for user %q", startupUser)))
			return false
		}
	} else {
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
	}

	if postAuth != nil {
		if err := postAuth(); err != nil {
			_, _ = client.Write(BuildErrorResponse("FATAL", "53300", err.Error()))
			return false
		}
	}

	keyData := BuildBackendKeyData(gwPID, gwSecret)
	reply := make([]byte, 0, len(pooledStartupPrefix)+len(keyData)+len(pooledStartupReady))
	reply = append(reply, pooledStartupPrefix...)
	reply = append(reply, keyData...)
	reply = append(reply, pooledStartupReady...)
	_, err := client.Write(reply)
	return err == nil
}

func (p *TenantPool) releaseCurrent(st *clientSessionState, dirty bool) {
	if st.cancelReg != nil {
		st.cancelReg.Unregister(st.gwPID, st.gwSecret)
	}
	st.setBackendInFlight(false)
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
	if st.txWritePermit != nil {
		return st.txWritePermit, true, true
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

func sqlMutatesSessionState(sql string) bool {
	if strings.TrimSpace(sql) == "" {
		return false
	}
	for _, toks := range LexPostgreSQL(sql) {
		if len(toks) == 0 {
			continue
		}
		if toks[0].Kind == TokWord {
			switch toks[0].Upper {
			case "SET", "RESET", "DISCARD":
				return true
			}
		}
		for i := 0; i+1 < len(toks); i++ {
			if toks[i].Kind == TokWord && toks[i].Upper == "SET_CONFIG" &&
				toks[i+1].Kind == TokPunct && toks[i+1].Raw == "(" {
				return true
			}
		}
	}
	return false
}

func evictPreparedStmtOnBackend(b *BackendConn, globalName string) bool {
	if b == nil || b.Conn == nil || globalName == "" {
		return false
	}
	_ = b.Conn.SetDeadline(time.Now().Add(5 * time.Second))
	defer func() { _ = b.Conn.SetDeadline(time.Time{}) }()
	if _, err := b.Conn.Write(BuildCloseMessage('S', globalName)); err != nil {
		return false
	}
	if _, err := b.Conn.Write(BuildSyncMessage()); err != nil {
		return false
	}
	return drainUntilReadyBackend(b)
}

func (p *TenantPool) ensureSessionAndStmts(b *BackendConn, st *clientSessionState) bool {
	if b.PreparedStmts == nil {
		b.PreparedStmts = NewPreparedStmtLRU(DefaultBackendPreparedStmtCap)
	}
	if len(st.sessionVars) > 0 {
		keys := make([]string, 0, len(st.sessionVars))
		for k := range st.sessionVars {
			if strings.EqualFold(k, "air.read_watermark") {
				continue
			}
			keys = append(keys, k)
		}
		sort.Strings(keys)
		var sql strings.Builder
		for _, k := range keys {
			fmt.Fprintf(&sql, "SET %s = %s; ", k, st.sessionVars[k])
		}
		if sql.Len() > 0 {
			if !execSimpleBackend(b, sql.String()) {
				return false
			}
			b.NeedsReset = true
		}
	}
	if len(st.clientStmts) > 0 {
		stmtKeys := make([]string, 0, len(st.clientStmts))
		for k := range st.clientStmts {
			stmtKeys = append(stmtKeys, k)
		}
		sort.Strings(stmtKeys)
		var missing []PreparedDef
		for _, k := range stmtKeys {
			def := st.clientStmts[k]
			// Pass 1: Promote already-cached statements in deterministic order so
			// EvictOneIfFull() in Pass 2 never self-evicts a statement needed by st.
			if !b.PreparedStmts.Contains(def.GlobalName) {
				missing = append(missing, def)
			}
		}
		for _, def := range missing {
			if evicted, didEvict := b.PreparedStmts.EvictOneIfFull(); didEvict {
				if !evictPreparedStmtOnBackend(b, evicted) {
					return false
				}
			}
			if def.IsSQLPrep {
				prepSQL := fmt.Sprintf("PREPARE %s%s AS %s", def.GlobalName, def.TypeList, def.Query)
				if !execSimpleBackend(b, prepSQL) {
					return false
				}
			} else {
				_ = b.Conn.SetDeadline(time.Now().Add(5 * time.Second))
				if _, err := b.Conn.Write(BuildParseMessage(def.GlobalName, def.Query, def.ParamOIDs)); err != nil {
					_ = b.Conn.SetDeadline(time.Time{})
					return false
				}
				if _, err := b.Conn.Write(BuildSyncMessage()); err != nil {
					_ = b.Conn.SetDeadline(time.Time{})
					return false
				}
				if !drainUntilReadyBackend(b) {
					_ = b.Conn.SetDeadline(time.Time{})
					return false
				}
				_ = b.Conn.SetDeadline(time.Time{})
			}
			b.PreparedStmts.Add(def.GlobalName)
		}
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
			TLS:           p.getBackendTLS(),
			Host:          host,
			SockDir:       sockDir,
			Port:          port,
			BackendPID:    b.BackendPID,
			BackendSecret: b.BackendSecret,
			IsPGBackend:   true,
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
		p.recordQueryMetrics(st, qStart, poolWaitUs, bytesIn, relayStats{}, true, 1, PrimaryQueryType(queryType))
		return true, true, false
	}
	st.setBackendInFlight(true)
	p.mu.Lock()
	whost, wsock, wport := p.host, p.sockDir, p.port
	p.mu.Unlock()
	b := st.currentBackend
	stopAfter := context.AfterFunc(ctx, func() {
		if errors.Is(ctx.Err(), context.DeadlineExceeded) {
			b.Close()
		}
	})
	defer stopAfter()
	if st.sessionCtx != nil {
		stopSessionAfter := context.AfterFunc(st.sessionCtx, func() {
			b.Close()
		})
		defer stopSessionAfter()
	}
	stopWatch := watchClientDisconnect(ctx, st.client, func() {
		if st.metrics != nil {
			st.metrics.RecordClientDisconnect()
			st.metrics.RecordQueryCancellation()
		}
		st.cancelActiveQuery()
		sendBackendCancelPG(whost, wsock, wport, b.BackendPID, b.BackendSecret, p.getBackendTLS())
		b.Close()
	})
	defer stopWatch()
	_ = st.currentBackend.Conn.SetWriteDeadline(time.Now().Add(5 * time.Second))
	if _, err := st.currentBackend.Conn.Write(wireMsg); err != nil {
		_ = st.currentBackend.Conn.SetWriteDeadline(time.Time{})
		stopWatch()
		p.releaseCurrent(st, true)
		return false, false, false
	}
	_ = st.currentBackend.Conn.SetWriteDeadline(time.Time{})
	var sawRollback bool
	wrappedHook := func(cb *BackendConn, txStatus byte, hadErr bool, sawCommitTag bool, sawRollbackTag bool) {
		sawRollback = sawRollbackTag
		if onCommitBoundary != nil {
			onCommitBoundary(cb, txStatus, hadErr, sawCommitTag, sawRollbackTag)
		}
	}
	onBeforeReady := func(txStatus byte) {
		st.setTxStatus(txStatus)
		st.setBackendInFlight(false)
		stopWatch()
	}
	rstats, txStatus, hadErr, relayOK := relayUntilReadyWithAllHooks(st.currentBackend, st.client, holdCommitBoundary, wrappedHook, nil, nil, onBeforeReady)
	stopWatch()
	if !relayOK {
		p.releaseCurrent(st, true)
		return false, false, false
	}
	st.setTxStatus(txStatus)
	st.finalizeTxSessionVars(hadErr, sawRollback)
	st.setBackendInFlight(false)
	p.recordQueryMetrics(st, qStart, poolWaitUs, bytesIn, rstats, hadErr, 1, PrimaryQueryType(queryType))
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
	updatedAt := p.readEngineLSNUpdatedAt.Load()
	pushFresh := updatedAt > 0 && time.Since(time.Unix(0, updatedAt)) < 10*time.Second
	if pushFresh && rlsn > 0 && minWriteLSN != ^uint64(0) && (minWriteLSN == 0 || rlsn >= minWriteLSN) {
		if isHalfOpenProbe {
			p.readProbeInFlight.Store(false)
		}
		readHealthy = p.readEngineHealthy.Load()
		if isSusp {
			readHealthy = true
			minWriteLSN = 0
		}
		return rlsn, minWriteLSN, readHealthy
	}
	if tryProbe && !isSusp && minWriteLSN != ^uint64(0) && (isHalfOpenProbe || rlsn == 0 || (minWriteLSN > 0 && rlsn < minWriteLSN)) {
		if rb, err := p.acquireReadBackend(ctx, st.clientID); err == nil && rb != nil {
			if fresh, ok := queryLSNBackend(rb, "SELECT COALESCE(pg_last_wal_replay_lsn(), pg_current_wal_lsn())::text"); ok {
				p.UpdateReadEngineLSN(fresh)
				rlsn = p.readEngineLSN.Load()
			} else {
				p.recordReadEngineSuccess()
			}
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
		if ctx.Err() != nil {
			_, _ = st.client.Write(BuildErrorResponse("ERROR", "57014", ctx.Err().Error()))
			if _, werr := st.client.Write(BuildReadyForQuery(st.txStatus)); werr != nil {
				return true, false, false
			}
			p.recordQueryMetrics(st, qStart, poolWaitUs, bytesIn, relayStats{}, true, 1, queryType)
			return true, true, false
		}
		if p.recordReadEngineFailure() && st.metrics != nil {
			st.metrics.RecordReadBreakerTrip()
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
		if ctx.Err() != nil {
			_, _ = st.client.Write(BuildErrorResponse("ERROR", "57014", ctx.Err().Error()))
			if _, werr := st.client.Write(BuildReadyForQuery(st.txStatus)); werr != nil {
				return true, false, false
			}
			p.recordQueryMetrics(st, qStart, poolWaitUs, bytesIn, relayStats{}, true, 1, queryType)
			return true, true, false
		}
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
		rb.Close()
	})
	defer stopWatch()
	if _, err := rb.Conn.Write(wireMsg); err != nil {
		stopWatch()
		p.releaseReadBackend(rb, true)
		if ctx.Err() != nil {
			_, _ = st.client.Write(BuildErrorResponse("ERROR", "57014", ctx.Err().Error()))
			if _, werr := st.client.Write(BuildReadyForQuery(st.txStatus)); werr != nil {
				return true, false, false
			}
			p.recordQueryMetrics(st, qStart, poolWaitUs, bytesIn, relayStats{}, true, 1, queryType)
			return true, true, false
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
		stopWatch()
		p.releaseReadBackend(rb, true)
		if ctx.Err() != nil {
			_, _ = st.client.Write(BuildErrorResponse("ERROR", "57014", ctx.Err().Error()))
			if _, werr := st.client.Write(BuildReadyForQuery(st.txStatus)); werr != nil {
				return true, false, false
			}
			p.recordQueryMetrics(st, qStart, poolWaitUs, bytesIn, relayStats{}, true, 1, queryType)
			return true, true, false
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
	if firstT == 'E' && ctx.Err() == nil && !isQueryCanceledError(firstBody) && (!p.isSuspended() || isSnapshotBehindError(firstBody)) {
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
				stopWatch()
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
		stopWatch()
		p.releaseReadBackend(rb, txStatus != 'I')
		return false, true, behind
	}
	var rstats relayStats
	var txStatus byte = 'I'
	var hadErr bool
	if firstT == 'E' {
		hadErr = true
	}
	if firstT == 'Z' {
		if len(firstBody) > 0 {
			txStatus = firstBody[0]
		}
		st.setTxStatus(txStatus)
		st.setBackendInFlight(false)
		stopWatch()
		if _, err := st.client.Write(BuildPGMessage(firstT, firstBody)); err != nil {
			p.releaseReadBackend(rb, true)
			return false, false, false
		}
	} else {
		if _, err := st.client.Write(BuildPGMessage(firstT, firstBody)); err != nil {
			stopWatch()
			p.releaseReadBackend(rb, true)
			return false, false, false
		}
		var relayOK bool
		var relayErr bool
		rstats, txStatus, relayErr, relayOK = relayUntilReadyWithAllHooks(rb, st.client, false, nil, nil, nil, func(ts byte) {
			st.setTxStatus(ts)
			st.setBackendInFlight(false)
			stopWatch()
		})
		hadErr = hadErr || relayErr
		if !relayOK {
			stopWatch()
			p.releaseReadBackend(rb, true)
			return false, false, false
		}
	}
	stopWatch()
	rstats.bytesOut += uint64(5 + len(firstBody))
	if firstT == 'D' {
		rstats.rowsReturned++
		rstats.dataRowBytes += uint64(len(firstBody))
	}
	st.setTxStatus(txStatus)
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

	if isReservedReadWatermarkMutation(trimmed) {
		if _, err := st.client.Write(BuildErrorResponse("ERROR", "42501", `permission denied to set parameter "air.read_watermark"`)); err != nil {
			return false
		}
		if _, err := st.client.Write(BuildReadyForQuery(st.txStatus)); err != nil {
			return false
		}
		p.recordQueryMetrics(st, qStart, 0, bytesIn, relayStats{}, true, 1, queryType)
		return true
	}

	if isSetSmugglingSQL(trimmed) {
		if _, err := st.client.Write(BuildErrorResponse("ERROR", "42601", "cannot mix SET/RESET with non-SET statements outside a transaction block")); err != nil {
			return false
		}
		if _, err := st.client.Write(BuildReadyForQuery(st.txStatus)); err != nil {
			return false
		}
		p.recordQueryMetrics(st, qStart, 0, bytesIn, relayStats{}, true, 1, queryType)
		return true
	}

	if IsSessionPinningSQL(trimmed) && !st.sessionPinned {
		if !p.tryPinSession(st) {
			if _, err := st.client.Write(BuildErrorResponse("ERROR", "53300", "session pinning quota exceeded (<= 20% of pool_max_backends)")); err != nil {
				return false
			}
			if _, err := st.client.Write(BuildReadyForQuery(st.txStatus)); err != nil {
				return false
			}
			p.recordQueryMetrics(st, qStart, 0, bytesIn, relayStats{}, true, 1, queryType)
			return true
		}
	}

	if key, val, isLocal, ok := parseSetScopedAST(trimmed); ok {
		if strings.EqualFold(key, "air.read_watermark") {
			if _, err := st.client.Write(BuildErrorResponse("ERROR", "42501", `permission denied to set parameter "air.read_watermark"`)); err != nil {
				return false
			}
			if _, err := st.client.Write(BuildReadyForQuery(st.txStatus)); err != nil {
				return false
			}
			p.recordQueryMetrics(st, qStart, 0, bytesIn, relayStats{}, true, 1, queryType)
			return true
		}
		hadErr, ioOK, ok := p.executeSimpleAndRelay(qctx, st, BuildPGMessage('Q', mbody), bytesIn, qStart, queryType)
		if !ok {
			return ioOK
		}
		if !hadErr && !isLocal {
			st.applySessionVar(key, val)
		}
		if st.currentBackend != nil {
			st.currentBackend.NeedsReset = true
		}
	} else if key, ok := parseResetScopedAST(trimmed); ok {
		if strings.EqualFold(key, "air.read_watermark") {
			if _, err := st.client.Write(BuildErrorResponse("ERROR", "42501", `permission denied to set parameter "air.read_watermark"`)); err != nil {
				return false
			}
			if _, err := st.client.Write(BuildReadyForQuery(st.txStatus)); err != nil {
				return false
			}
			p.recordQueryMetrics(st, qStart, 0, bytesIn, relayStats{}, true, 1, queryType)
			return true
		}
		hadErr, ioOK, ok := p.executeSimpleAndRelay(qctx, st, BuildPGMessage('Q', mbody), bytesIn, qStart, queryType)
		if !ok {
			return ioOK
		}
		if !hadErr {
			st.applySessionReset(key)
			if st.currentBackend != nil {
				st.currentBackend.ReadWatermark = ""
				st.currentBackend.NeedsReset = true
			}
		}
	} else if discardKind, ok := parseDiscardAST(trimmed); ok {
		hadErr, ioOK, ok := p.executeSimpleAndRelay(qctx, st, BuildPGMessage('Q', mbody), bytesIn, qStart, queryType)
		if !ok {
			return ioOK
		}
		if !hadErr {
			if strings.EqualFold(discardKind, "ALL") {
				st.applySessionReset("ALL")
				clear(st.clientStmts)
				if st.currentBackend != nil && st.currentBackend.PreparedStmts != nil {
					st.currentBackend.PreparedStmts.Clear()
				}
			} else if strings.EqualFold(discardKind, "PLANS") {
				clear(st.clientStmts)
				if st.currentBackend != nil && st.currentBackend.PreparedStmts != nil {
					st.currentBackend.PreparedStmts.Clear()
				}
			}
			if st.currentBackend != nil {
				st.currentBackend.ReadWatermark = ""
				st.currentBackend.NeedsReset = true
			}
		}
	} else if sm := rePrepareStmt.FindStringSubmatch(trimmed); sm != nil {
		clientName, typeList, innerQ := sm[1], sm[2], sm[3]
		globalName := virtualPreparedStmtName(innerQ, nil, typeList, true)
		if st.currentBackend != nil && st.currentBackend.PreparedStmts != nil && st.currentBackend.PreparedStmts.Contains(globalName) {
			st.setClientStmt(clientName, PreparedDef{
				ClientName: clientName,
				GlobalName: globalName,
				TypeList:   typeList,
				Query:      innerQ,
				IsSQLPrep:  true,
			})
			if _, err := st.client.Write(BuildPGMessage('C', appendCStr(nil, "PREPARE"))); err != nil {
				return false
			}
			if _, err := st.client.Write(BuildReadyForQuery(st.txStatus)); err != nil {
				return false
			}
			p.recordQueryMetrics(st, qStart, 0, bytesIn, relayStats{}, false, 1, queryType)
			return true
		}
		if st.currentBackend != nil && st.currentBackend.PreparedStmts != nil {
			if evicted, didEvict := st.currentBackend.PreparedStmts.EvictOneIfFull(); didEvict {
				if !evictPreparedStmtOnBackend(st.currentBackend, evicted) {
					p.releaseCurrent(st, true)
					return false
				}
			}
		}
		rewritten := fmt.Sprintf("PREPARE %s%s AS %s", globalName, typeList, innerQ)
		hadErr, ioOK, ok := p.executeSimpleAndRelay(qctx, st, BuildSimpleQuery(rewritten), bytesIn, qStart, queryType)
		if !ok {
			return ioOK
		}
		if !hadErr {
			st.setClientStmt(clientName, PreparedDef{
				ClientName: clientName,
				GlobalName: globalName,
				TypeList:   typeList,
				Query:      innerQ,
				IsSQLPrep:  true,
			})
			if st.currentBackend != nil {
				if st.currentBackend.PreparedStmts == nil {
					st.currentBackend.PreparedStmts = NewPreparedStmtLRU(DefaultBackendPreparedStmtCap)
				}
				st.currentBackend.PreparedStmts.Add(globalName)
			}
		}
	} else if sm := reDeallocStmt.FindStringSubmatch(trimmed); sm != nil {
		cname := sm[1]
		deallocAll := strings.EqualFold(cname, "ALL")
		if !deallocAll {
			if _, ok := st.clientStmts[cname]; ok {
				delete(st.clientStmts, cname)
				if _, err := st.client.Write(BuildPGMessage('C', appendCStr(nil, "DEALLOCATE"))); err != nil {
					return false
				}
				if _, err := st.client.Write(BuildReadyForQuery(st.txStatus)); err != nil {
					return false
				}
				p.recordQueryMetrics(st, qStart, 0, bytesIn, relayStats{}, false, 1, queryType)
				return true
			}
		}
		deallocSQL := "DEALLOCATE " + cname
		if deallocAll {
			deallocSQL = "DEALLOCATE ALL"
		}
		hadErr, ioOK, ok := p.executeSimpleAndRelay(qctx, st, BuildSimpleQuery(deallocSQL), bytesIn, qStart, queryType)
		if !ok {
			return ioOK
		}
		if !hadErr && deallocAll {
			clear(st.clientStmts)
			if st.currentBackend != nil && st.currentBackend.PreparedStmts != nil {
				st.currentBackend.PreparedStmts.Clear()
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
			prevTxStatus := st.txStatus
			hadErr, ioOK, ok := p.executeSimpleAndRelayWithCommitHook(qctx, st, BuildPGMessage('Q', outBody), bytesIn, qStart, queryType, strictRAW && tok.active, onCommit)
			if permit != nil {
				if !ok {
					permit.Release(true)
					if st.txWritePermit == permit {
						st.txWritePermit = nil
					}
				} else if st.txStatus == 'I' {
					permit.Release(hadErr)
					if st.txWritePermit == permit {
						st.txWritePermit = nil
					}
				} else {
					st.txWritePermit = permit
				}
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
			if !hadErr && st.txStatus != 'E' {
				if rawStmts := LexPostgreSQL(trimmed); len(rawStmts) > 1 {
					simTx := prevTxStatus
					if simTx == 0 {
						simTx = 'I'
					}
					for _, stmtToks := range rawStmts {
						if len(stmtToks) == 0 {
							continue
						}
						head := stmtToks[0].Upper
						if head == "BEGIN" || head == "START" {
							simTx = 'T'
							continue
						}
						if head == "COMMIT" || head == "END" {
							simTx = 'I'
							saved := st.txStatus
							st.txStatus = 'I'
							st.finalizeTxSessionVars(false, false)
							st.txStatus = saved
							continue
						}
						if head == "ROLLBACK" || head == "ABORT" {
							// Check if ROLLBACK TO [SAVEPOINT]
							isSavepoint := false
							for _, tk := range stmtToks[1:] {
								if tk.Upper == "TO" {
									isSavepoint = true
									break
								}
							}
							if !isSavepoint {
								simTx = 'I'
								saved := st.txStatus
								st.txStatus = 'I'
								st.finalizeTxSessionVars(false, true)
								st.txStatus = saved
							}
							continue
						}
						startPos := stmtToks[0].Pos
						lastTok := stmtToks[len(stmtToks)-1]
						endPos := lastTok.Pos + len(lastTok.Raw)
						if startPos < 0 || endPos > len(trimmed) || startPos >= endPos {
							continue
						}
						subSQL := trimmed[startPos:endPos]
						saved := st.txStatus
						st.txStatus = simTx
						if k, v, isLoc, ok := parseSetScopedAST(subSQL); ok && !isLoc {
							st.applySessionVar(k, v)
						} else if k, ok := parseResetScopedAST(subSQL); ok {
							st.applySessionReset(k)
						} else if dk, ok := parseDiscardAST(subSQL); ok && strings.EqualFold(dk, "ALL") {
							st.applySessionReset("ALL")
						}
						st.txStatus = saved
					}
				}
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
			if !hadErr && st.currentBackend != nil && sqlMutatesSessionState(trimmed) {
				st.currentBackend.NeedsReset = true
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
	baseQctx, endQuery := st.beginQueryContext()
	defer endQuery()
	qctx, extCancel := context.WithTimeout(baseQctx, p.extQueryTimeout())
	defer extCancel()
	*extBatch = append(*extBatch, extMsg{msgType: terminatorType, body: terminatorBody})
	var bytesIn, execCount uint64
	var batchSQLs []string
	var execSQLs []string
	batchParsed := make(map[string]string)
	batchPortals := make(map[string]string)
	resetExtBatch := func() {
		if st.bufTracker != nil {
			st.bufTracker.ReleaseAll()
		}
		if cap(*extBatch) > 256 {
			*extBatch = nil
		} else {
			// Reuse message slots without retaining their payloads on idle sessions.
			clear(*extBatch)
			*extBatch = (*extBatch)[:0]
		}
		*extBatchBytes = 0
	}
	rejectBatchBeforeForward := func(sqlstate, msg, pq string) bool {
		resetExtBatch()
		if _, err := st.client.Write(BuildErrorResponse("ERROR", sqlstate, msg)); err != nil {
			return false
		}
		if terminatorType == 'S' {
			if _, err := st.client.Write(BuildReadyForQuery(st.txStatus)); err != nil {
				return false
			}
			st.extInFlight = false
			st.extErrored = false
		} else {
			st.extInFlight = true
			st.extErrored = true
		}
		p.recordQueryMetrics(st, qStart, 0, bytesIn, relayStats{}, true, execCount, ClassifyQueryType(pq))
		return true
	}
	for _, m := range *extBatch {
		bytesIn += uint64(5 + len(m.body))
		switch m.msgType {
		case 'P':
			off := 0
			sname := ReadCStr(m.body, &off)
			if pq := ReadCStr(m.body, &off); pq != "" {
				if isReservedReadWatermarkMutation(pq) {
					return rejectBatchBeforeForward("42501", `permission denied to set parameter "air.read_watermark"`, pq)
				}
				if isSetSmugglingSQL(pq) {
					return rejectBatchBeforeForward("42601", "cannot mix SET/RESET with non-SET statements outside a transaction block", pq)
				}
				if isDiscardOrResetSQL(pq) && st.currentBackend != nil {
					st.currentBackend.ReadWatermark = ""
				}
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
	runBatchOnBackend := func(targetB *BackendConn, isReadBackend bool, waitUs uint64, holdCommit bool, onCommit commitBoundaryHook, onBeforeReady func(byte)) int {
		type stmtOpKind uint8
		const (
			stmtOpParse stmtOpKind = iota
			stmtOpSQLPrepare
			stmtOpDeallocAll
			stmtOpDeallocOne
			stmtOpCloseStmt
		)
		type pendingStmtOp struct {
			kind  stmtOpKind
			cname string
			gname string
			def   PreparedDef
		}
		var pendingParses []pendingStmtOp
		var pendingCloses []pendingStmtOp
		var pendingSQLCmds []pendingStmtOp

		batchStmts := make(map[string]PreparedDef, len(st.clientStmts))
		for k, v := range st.clientStmts {
			batchStmts[k] = v
		}
		preparedMsgs := make([]extMsg, 0, len(*extBatch))
		synthTr := &batchSynthTracker{
			synthBefore: []int{0},
		}

		if targetB.PreparedStmts == nil {
			targetB.PreparedStmts = NewPreparedStmtLRU(DefaultBackendPreparedStmtCap)
		}
		for _, pq := range batchSQLs {
			if sqlMutatesSessionState(pq) {
				targetB.NeedsReset = true
				break
			}
		}
		if !isReadBackend {
			newParses := 0
			for _, m := range *extBatch {
				switch m.msgType {
				case 'P':
					_, _, q, oids := RewriteParseBody(m.body, "")
					gn := virtualPreparedStmtName(q, oids, "", false)
					if !targetB.PreparedStmts.Contains(gn) {
						newParses++
					}
				case 'B':
					off := 0
					_ = ReadCStr(m.body, &off)
					sname := ReadCStr(m.body, &off)
					if def, ok := batchStmts[sname]; ok {
						targetB.PreparedStmts.Contains(def.GlobalName)
					}
				case 'D':
					if len(m.body) > 1 && m.body[0] == 'S' {
						off := 1
						sname := ReadCStr(m.body, &off)
						if def, ok := batchStmts[sname]; ok {
							targetB.PreparedStmts.Contains(def.GlobalName)
						}
					}
				}
			}
			for targetB.PreparedStmts.Len()+newParses > targetB.PreparedStmts.cap {
				evicted, didEvict := targetB.PreparedStmts.EvictOneIfFull()
				if !didEvict {
					// Evict oldest even if not full to make room for batch
					if back := targetB.PreparedStmts.order.Back(); back != nil {
						evicted = back.Value.(string)
						targetB.PreparedStmts.Delete(evicted)
						didEvict = true
					}
				}
				if !didEvict {
					break
				}
				if !evictPreparedStmtOnBackend(targetB, evicted) {
					return -1
				}
			}
		}

		onStmtEvent := func(msgType byte, body []byte) {
			switch msgType {
			case '1': // ParseComplete
				if len(pendingParses) > 0 {
					op := pendingParses[0]
					pendingParses = pendingParses[1:]
					st.setClientStmt(op.cname, op.def)
					targetB.PreparedStmts.Add(op.gname)
				}
			case '3': // CloseComplete
				if len(pendingCloses) > 0 {
					op := pendingCloses[0]
					pendingCloses = pendingCloses[1:]
					if op.cname != "" {
						delete(st.clientStmts, op.cname)
					}
				}
			case 'C': // CommandComplete
				tag := parseCommandCompleteTag(body)
				if tag == "PREPARE" || strings.HasPrefix(tag, "DEALLOCATE") {
					if len(pendingSQLCmds) > 0 {
						op := pendingSQLCmds[0]
						pendingSQLCmds = pendingSQLCmds[1:]
						switch op.kind {
						case stmtOpSQLPrepare:
							st.setClientStmt(op.cname, op.def)
							targetB.PreparedStmts.Add(op.gname)
						case stmtOpDeallocAll:
							clear(st.clientStmts)
							targetB.PreparedStmts.Clear()
						case stmtOpDeallocOne:
							delete(st.clientStmts, op.cname)
						}
					}
				}
			}
		}

		for _, m := range *extBatch {
			bt := m.msgType
			bb := m.body
			switch bt {
			case 'P':
				_, cname, query, oids := RewriteParseBody(bb, "")
				trimmedQ := strings.TrimSpace(query)
				gname := virtualPreparedStmtName(query, oids, "", false)
				rewritten := MakeParseBody(gname, query, oids)
				isSQLPrep := false

				if psm := rePrepareStmt.FindStringSubmatch(trimmedQ); psm != nil {
					isSQLPrep = true
					sqlCname, sqlTlist, sqlInner := psm[1], psm[2], psm[3]
					sqlGname := virtualPreparedStmtName(sqlInner, nil, sqlTlist, true)
					query = fmt.Sprintf("PREPARE %s%s AS %s", sqlGname, sqlTlist, sqlInner)
					gname = virtualPreparedStmtName(query, oids, "", false)
					rewritten = MakeParseBody(gname, query, oids)
					sqlDef := PreparedDef{
						ClientName: sqlCname,
						GlobalName: sqlGname,
						TypeList:   sqlTlist,
						Query:      sqlInner,
						IsSQLPrep:  true,
					}
					batchStmts[sqlCname] = sqlDef
					pendingSQLCmds = append(pendingSQLCmds, pendingStmtOp{
						kind:  stmtOpSQLPrepare,
						cname: sqlCname,
						gname: sqlGname,
						def:   sqlDef,
					})
				} else if psm := reExecuteStmt.FindStringSubmatch(trimmedQ); psm != nil {
					if def, ok := batchStmts[psm[2]]; ok {
						query = psm[1] + def.GlobalName + psm[3]
						gname = virtualPreparedStmtName(query, oids, "", false)
						rewritten = MakeParseBody(gname, query, oids)
					}
				} else if psm := reDeallocStmt.FindStringSubmatch(trimmedQ); psm != nil {
					sqlCname := psm[1]
					if strings.EqualFold(sqlCname, "ALL") {
						clear(batchStmts)
						pendingSQLCmds = append(pendingSQLCmds, pendingStmtOp{kind: stmtOpDeallocAll})
					} else if def, ok := batchStmts[sqlCname]; ok {
						query = "DEALLOCATE " + def.GlobalName
						gname = virtualPreparedStmtName(query, oids, "", false)
						rewritten = MakeParseBody(gname, query, oids)
						delete(batchStmts, sqlCname)
						pendingSQLCmds = append(pendingSQLCmds, pendingStmtOp{
							kind:  stmtOpDeallocOne,
							cname: sqlCname,
							gname: def.GlobalName,
						})
					}
				}

				if isDiscardOrResetSQL(query) {
					targetB.ReadWatermark = ""
					targetB.NeedsReset = true
					if st.currentBackend != nil {
						st.currentBackend.ReadWatermark = ""
						st.currentBackend.NeedsReset = true
					}
				}
				if IsSessionPinningSQL(query) && !st.sessionPinned {
					if !p.tryPinSession(st) {
						_, _ = st.client.Write(BuildErrorResponse("ERROR", "53300", "session pinning quota exceeded (<= 20% of pool_max_backends)"))
						if terminatorType == 'S' {
							_, _ = st.client.Write(BuildReadyForQuery(st.txStatus))
						}
						return 1
					}
				}
				def := PreparedDef{
					ClientName: cname,
					GlobalName: gname,
					Query:      query,
					ParamOIDs:  oids,
				}
				batchStmts[cname] = def
				if !isReadBackend && !isSQLPrep && targetB.PreparedStmts.Contains(gname) {
					st.setClientStmt(cname, def)
					synthTr.synthBefore[len(synthTr.steps)]++
					continue
				}
				pendingParses = append(pendingParses, pendingStmtOp{
					kind:  stmtOpParse,
					cname: cname,
					gname: gname,
					def:   def,
				})
				bb = rewritten
			case 'B':
				off := 0
				pname := ReadCStr(bb, &off)
				sname := ReadCStr(bb, &off)
				if def, ok := batchStmts[sname]; ok {
					st.setClientPortal(pname, def.Query)
					if isDiscardOrResetSQL(def.Query) {
						targetB.ReadWatermark = ""
						targetB.NeedsReset = true
						if st.currentBackend != nil {
							st.currentBackend.ReadWatermark = ""
							st.currentBackend.NeedsReset = true
						}
					}
				}
				bb = RewriteBindBody(bb, batchStmts)
			case 'D':
				bb, _ = RewriteNamedOpBody(bb, batchStmts, false)
			case 'C':
				if len(bb) > 0 && bb[0] == 'P' && st.clientPortals != nil {
					off := 1
					pname := ReadCStr(bb, &off)
					delete(st.clientPortals, pname)
				}
				var erased string
				bb, erased = RewriteNamedOpBody(bb, batchStmts, true)
				if erased != "" {
					var gname string
					if def, ok := batchStmts[erased]; ok {
						gname = def.GlobalName
						delete(batchStmts, erased)
					}
					// Decouple client Close('S') from backend eviction: close a non-existent
					// sentinel name so PG returns CloseComplete ('3') while keeping the
					// shared virtualized statement in targetB.PreparedStmts.
					bb = append([]byte{'S'}, appendCStr(nil, "_air_nop_close")...)
					pendingCloses = append(pendingCloses, pendingStmtOp{
						kind:  stmtOpCloseStmt,
						cname: erased,
						gname: gname,
					})
				} else if len(bb) > 0 && bb[0] == 'S' {
					bb = append([]byte{'S'}, appendCStr(nil, "_air_nop_close")...)
					pendingCloses = append(pendingCloses, pendingStmtOp{kind: stmtOpCloseStmt})
				}
			}

			_ = targetB.Conn.SetWriteDeadline(time.Now().Add(5 * time.Second))
			if _, err := targetB.Conn.Write(BuildPGMessage(bt, bb)); err != nil {
				_ = targetB.Conn.SetWriteDeadline(time.Time{})
				if isReadBackend {
					return 0
				}
				return -1
			}
			_ = targetB.Conn.SetWriteDeadline(time.Time{})
			preparedMsgs = append(preparedMsgs, extMsg{msgType: bt, body: bb})
			if bt == 'P' || bt == 'B' || bt == 'D' || bt == 'E' || bt == 'C' {
				synthTr.steps = append(synthTr.steps, bt)
				synthTr.synthBefore = append(synthTr.synthBefore, 0)
			}
		}

		if terminatorType == 'S' {
			if isReadBackend && (!isSusp || strictRAW) {
				const readFallbackBufferCap = 1 << 20 // 1 MiB bounded pre-stream fallback buffer
				rstats, txStatus, hadErr, streamStarted, snapshotBehind, queryCanceled, clientOK := relayReadBackendBatchWithStatusCancel(targetB.Conn, st.client, readFallbackBufferCap, onStmtEvent)
				if !clientOK {
					return -1
				}
				if hadErr && !streamStarted && !queryCanceled {
					// Zero bytes sent to client -> safe to fall back to PostgreSQL.
					if snapshotBehind {
						return 2
					}
					if isSusp {
						return -2
					}
					return 0
				}
				if onBeforeReady != nil {
					onBeforeReady(txStatus)
				}
				st.setTxStatus(txStatus)
				p.recordQueryMetrics(st, qStart, waitUs, bytesIn, rstats, hadErr, execCount, batchQueryType)
				return 1
			}
			rstats, txStatus, hadErr, ok := relayUntilReadyWithAllHooks(targetB, st.client, holdCommit, onCommit, onStmtEvent, synthTr, onBeforeReady)
			if !ok {
				return -1
			}
			batchHadErr = hadErr
			st.setTxStatus(txStatus)
			p.recordQueryMetrics(st, qStart, waitUs, bytesIn, rstats, hadErr, execCount, PrimaryQueryType(batchQueryType))
			if !strictRAW && !isReadBackend && rport > 0 && !hadErr {
				p.recordPrimaryWriteState(st, targetB, batchHasWrite, batchHasDDL)
			}
			return 1
		}

		rstats, hadErr, ok := relayFlushBatchWithAllHooks(targetB, st.client, preparedMsgs, holdCommit, onCommit, onStmtEvent, synthTr)
		if !ok {
			return -1
		}
		batchHadErr = hadErr
		p.recordQueryMetrics(st, qStart, waitUs, bytesIn, rstats, hadErr, execCount, PrimaryQueryType(batchQueryType))
		return 1
	}

	if tryReadEngine {
		reStart := time.Now()
		if st.metrics != nil {
			st.metrics.IncReadEngineInFlight()
		}
		waitStart := time.Now()
		rb, err := p.acquireReadBackend(qctx, st.clientID)
		rwaitUs := uint64(time.Since(waitStart).Microseconds())
		snapshotBehindFallback := false
		if err == nil && rb != nil {
			p.recordReadEngineSuccess()
			wantWatermark := ""
			if strictRAW {
				wantWatermark = formatReadWatermark(strictReqGen, strictReqMinLSN)
			}
			if p.ensureSessionAndStmts(rb, st) && p.ensureReadBackendWatermark(rb, wantWatermark) {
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
						IsPGBackend:   false,
					})
				}
				stopWatch := watchClientDisconnect(qctx, st.client, func() {
					if st.metrics != nil {
						st.metrics.RecordClientDisconnect()
						st.metrics.RecordQueryCancellation()
					}
					st.cancelActiveQuery()
					sendBackendCancel(rhost, rsock, rport, rb.BackendPID, rb.BackendSecret, p.readTLS)
					rb.Close()
				})
				rc := runBatchOnBackend(rb, true, rwaitUs, false, nil, func(txStatus byte) {
					st.setTxStatus(txStatus)
					st.setBackendInFlight(false)
					stopWatch()
				})
				stopWatch()
				if st.cancelReg != nil && rb.BackendPID != 0 {
					st.cancelReg.Unregister(st.gwPID, st.gwSecret)
				}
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
					st.extInFlight = false
					st.extErrored = false
					p.releaseReadBackend(rb, st.txStatus != 'I')
					return true
				}
				if rc == 2 {
					// Read Engine is healthy, but its snapshot is behind the required watermark.
					// Keep the read backend pooled and do not trip the read circuit breaker.
					snapshotBehindFallback = true
					p.releaseReadBackend(rb, false)
				} else if qctx.Err() != nil {
					resetExtBatch()
					p.releaseReadBackend(rb, true)
					if rc != -1 {
						_, _ = st.client.Write(BuildErrorResponse("ERROR", "57014", qctx.Err().Error()))
						if _, werr := st.client.Write(BuildReadyForQuery(st.txStatus)); werr != nil {
							return false
						}
						p.recordQueryMetrics(st, qStart, rwaitUs, bytesIn, relayStats{}, true, execCount, batchQueryType)
						return true
					}
					return false
				} else if rc == -1 {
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
				if qctx.Err() != nil {
					resetExtBatch()
					_, _ = st.client.Write(BuildErrorResponse("ERROR", "57014", qctx.Err().Error()))
					if _, werr := st.client.Write(BuildReadyForQuery(st.txStatus)); werr != nil {
						return false
					}
					p.recordQueryMetrics(st, qStart, rwaitUs, bytesIn, relayStats{}, true, execCount, batchQueryType)
					return true
				}
				if p.recordReadEngineFailure() && st.metrics != nil {
					st.metrics.RecordReadBreakerTrip()
				}
			}
		} else {
			if st.metrics != nil {
				st.metrics.DecReadEngineInFlight()
				st.metrics.RecordReadEngineRequest(time.Since(reStart))
			}
			if qctx.Err() != nil {
				resetExtBatch()
				_, _ = st.client.Write(BuildErrorResponse("ERROR", "57014", qctx.Err().Error()))
				if _, werr := st.client.Write(BuildReadyForQuery(st.txStatus)); werr != nil {
					return false
				}
				p.recordQueryMetrics(st, qStart, rwaitUs, bytesIn, relayStats{}, true, execCount, batchQueryType)
				return true
			}
			if p.recordReadEngineFailure() && st.metrics != nil {
				st.metrics.RecordReadBreakerTrip()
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

	st.setBackendInFlight(true)
	p.mu.Lock()
	whost, wsock, wport := p.host, p.sockDir, p.port
	p.mu.Unlock()
	b := st.currentBackend
	stopAfter := context.AfterFunc(qctx, func() {
		if errors.Is(qctx.Err(), context.DeadlineExceeded) {
			b.Close()
		}
	})
	defer stopAfter()
	if st.sessionCtx != nil {
		stopSessionAfter := context.AfterFunc(st.sessionCtx, func() {
			b.Close()
		})
		defer stopSessionAfter()
	}
	stopWatch := watchClientDisconnect(qctx, st.client, func() {
		if st.metrics != nil {
			st.metrics.RecordClientDisconnect()
			st.metrics.RecordQueryCancellation()
		}
		st.cancelActiveQuery()
		sendBackendCancelPG(whost, wsock, wport, b.BackendPID, b.BackendSecret, p.getBackendTLS())
		b.Close()
	})
	defer stopWatch()
	var onCommit commitBoundaryHook
	if strictRAW && tok.active {
		onCommit = func(cb *BackendConn, txStatus byte, hadErr bool, sawCommitTag bool, sawRollbackTag bool) {
			p.finalizeCommitBoundary(st, cb, &tok, batchHasDDL || st.txHasDDL, txStatus, hadErr, sawCommitTag, sawRollbackTag)
		}
	}
	rc := runBatchOnBackend(st.currentBackend, false, poolWaitUs, strictRAW && tok.active, onCommit, func(txStatus byte) {
		st.setTxStatus(txStatus)
		st.setBackendInFlight(false)
		stopWatch()
	})
	stopWatch()
	if permit != nil {
		if rc < 0 {
			permit.Release(true)
			if st.txWritePermit == permit {
				st.txWritePermit = nil
			}
		} else if st.txStatus == 'I' {
			permit.Release(batchHadErr)
			if st.txWritePermit == permit {
				st.txWritePermit = nil
			}
		} else {
			st.txWritePermit = permit
		}
	}
	resetExtBatch()
	st.setBackendInFlight(false)
	if rc == -1 {
		st.extErrored = true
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
	if terminatorType == 'H' {
		st.extInFlight = true
		if batchHadErr {
			st.extErrored = true
		}
	} else if terminatorType == 'S' {
		if st.clientPortals != nil {
			clear(st.clientPortals)
		}
		p.updateTxCount(st)
		if !batchHadErr {
			st.extInFlight = false
			st.extErrored = false
		} else {
			st.extErrored = true
		}
		if st.txStatus == 'I' && !st.sessionPinned {
			p.releaseCurrent(st, batchHadErr)
		}
	}
	return true
}

func (p *TenantPool) ServeClient(client net.Conn, startupUser, expectedPass string, touchActivity func(), metrics *MetricsRegistry, cancelReg *CancelRegistry, clientIdleTimeoutMS int) {
	p.ServeClientWithPostAuth(client, startupUser, expectedPass, touchActivity, metrics, cancelReg, clientIdleTimeoutMS, nil)
}

func generateCryptoSecret() (uint32, error) {
	var sb [4]byte
	for i := 0; i < 8; i++ {
		if _, err := rand.Read(sb[:]); err != nil {
			return 0, err
		}
		if v := binary.BigEndian.Uint32(sb[:]); v != 0 {
			return v, nil
		}
	}
	return 0, fmt.Errorf("crypto/rand returned zero secret repeatedly")
}

func (p *TenantPool) ServeClientWithPostAuth(client net.Conn, startupUser, expectedPass string, touchActivity func(), metrics *MetricsRegistry, cancelReg *CancelRegistry, clientIdleTimeoutMS int, postAuth func() error) {
	clientID := p.clientSeq.Add(1)
	var gwPID uint32
	if cancelReg != nil {
		gwPID = cancelReg.AllocGWPID()
	} else {
		slot := uint32(clientID & 0xFFFFF)
		if slot == 0 {
			slot = 1
		}
		gwPID = (1 << 20) | slot
	}
	gwSecret, err := generateCryptoSecret()
	if err != nil {
		_ = client.Close()
		return
	}

	if !p.authenticateClientWithHook(client, startupUser, expectedPass, gwPID, gwSecret, metrics, postAuth) {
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
		txStatus:      'I',
		touchActivity: touchActivity,
	}
	if cancelReg != nil {
		cancelReg.RegisterSession(gwPID, gwSecret, st.cancelActiveQuery)
	}
	cleanup := func() {
		sessCancel()
		if st.txWritePermit != nil {
			st.txWritePermit.Release(true)
			st.txWritePermit = nil
		}
		if cancelReg != nil {
			cancelReg.UnregisterSession(gwPID, gwSecret)
		}
		if st.bufTracker != nil {
			st.bufTracker.ReleaseAll()
		}
		if st.sessionPinned {
			p.unpinSession(st)
		}
		if st.inTxCounted {
			p.activeTxCount.Add(-1)
			if gov := p.getWriteGovernor(); gov != nil {
				gov.RecordTxEnd(time.Since(st.txStartedAt))
			}
		}
		p.releaseCurrent(st, st.txStatus != 'I' || st.sessionPinned || st.backendInFlight || st.extInFlight || st.extErrored)
	}
	defer cleanup()

	var extBatch []extMsg
	extBatchBytes := 0

	for {
		if clientIdleTimeoutMS > 0 {
			_ = client.SetReadDeadline(time.Now().Add(time.Duration(clientIdleTimeoutMS) * time.Millisecond))
		}
		mtype, mbody, releaseSlab, err := ReadPGPacketSlab(client)
		if err != nil {
			return
		}
		if clientIdleTimeoutMS > 0 {
			_ = client.SetReadDeadline(time.Time{})
		}

		switch mtype {
		case 'X':
			releaseSlab()
			return
		case 'Q':
			ok := p.handleSimpleQuery(st, mbody)
			releaseSlab()
			if !ok {
				return
			}
		case 'P', 'B', 'D', 'E', 'C':
			if st.bufTracker == nil {
				st.bufTracker = bufBudget.NewSession(sessMaxBytes, sessMaxMsgs)
			}
			pktBytes := 5 + len(mbody)
			if err := st.bufTracker.Reserve(pktBytes); err != nil {
				releaseSlab()
				extBatch = nil
				extBatchBytes = 0
				st.bufTracker.ReleaseAll()
				if metrics != nil {
					metrics.RecordProtocolError()
				}
				_, _ = client.Write(BuildErrorResponse("FATAL", "54000", err.Error()))
				return
			}
			var bodyCopy []byte
			if len(mbody) > 0 {
				bodyCopy = make([]byte, len(mbody))
				copy(bodyCopy, mbody)
			}
			releaseSlab()
			st.extInFlight = true
			extBatchBytes += pktBytes
			extBatch = append(extBatch, extMsg{msgType: mtype, body: bodyCopy})
		case 'S', 'H':
			var bodyCopy []byte
			if len(mbody) > 0 {
				bodyCopy = make([]byte, len(mbody))
				copy(bodyCopy, mbody)
			}
			releaseSlab()
			if !p.handleExtendedBatch(st, mtype, bodyCopy, &extBatch, &extBatchBytes) {
				return
			}
		default:
			releaseSlab()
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

	stopAfter := context.AfterFunc(ctx, func() {
		p.semMu.Lock()
		p.semCond.Broadcast()
		p.semMu.Unlock()
	})
	defer stopAfter()

	deadline := time.Now().Add(10 * time.Second)
	p.semMu.Lock()
	for p.activeBackends >= p.maxBackends {
		if p.draining.Load() {
			p.semMu.Unlock()
			return fmt.Errorf("tenant %s is draining", p.tenantID)
		}
		if err := ctx.Err(); err != nil {
			p.semMu.Unlock()
			return err
		}
		rem := time.Until(deadline)
		if rem <= 0 {
			p.semMu.Unlock()
			return fmt.Errorf("backend connection pool saturated for tenant %s", p.tenantID)
		}
		timer := time.AfterFunc(rem, func() {
			p.semCond.Broadcast()
		})
		p.semCond.Wait()
		timer.Stop()
	}
	if p.draining.Load() {
		p.semMu.Unlock()
		return fmt.Errorf("tenant %s is draining", p.tenantID)
	}
	p.activeBackends++
	p.semMu.Unlock()

	if p.manager != nil {
		if err := p.manager.acquireGlobalBackendSlot(ctx, p.tenantID); err != nil {
			p.releaseTenantSlot()
			return err
		}
		if p.draining.Load() {
			p.releaseSlot()
			return fmt.Errorf("tenant %s is draining", p.tenantID)
		}
	} else if p.draining.Load() {
		p.releaseTenantSlot()
		return fmt.Errorf("tenant %s is draining", p.tenantID)
	}
	return nil
}

func (p *TenantPool) releaseTenantSlot() {
	p.semMu.Lock()
	if p.activeBackends > 0 {
		p.activeBackends--
	}
	p.semCond.Signal()
	p.semMu.Unlock()
}

func (p *TenantPool) releaseSlot() {
	p.releaseTenantSlot()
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
			if b.NeedsReset {
				if !execSimpleBackend(b, "RESET ALL; DEALLOCATE ALL;") {
					b.Close()
					continue
				}
				b.NeedsReset = false
				if b.PreparedStmts != nil {
					b.PreparedStmts.Clear()
				}
				b.ReadWatermark = ""
			} else if now.Sub(b.LastUsed) >= 5*time.Second || extractRawConn(b.Conn) == nil {
				if !execSimpleBackend(b, "") {
					b.Close()
					continue
				}
			} else if isSocketDisconnected(extractRawConn(b.Conn)) {
				b.Close()
				continue
			}
			b.LastClientID = clientID
		} else if now.Sub(b.LastUsed) >= 5*time.Second || extractRawConn(b.Conn) == nil {
			if !execSimpleBackend(b, "") {
				b.Close()
				continue
			}
		} else if isSocketDisconnected(extractRawConn(b.Conn)) {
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
		wroute, werr := p.wakeOnce(ctx, wake, false)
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
		p.mu.Lock()
		host, sockDir, port, pass = p.host, p.sockDir, p.port, p.appPassword
		p.mu.Unlock()
		b, err = p.dialAndStartupCtx(ctx, host, sockDir, port, pass, clientID)
	} else {
		b, err = p.dialAndStartupCtx(ctx, host, sockDir, port, pass, clientID)
		if err != nil && ctx.Err() == nil && wake != nil {
			if wroute, werr := p.wakeOnce(ctx, wake, true); werr == nil && wroute.Port > 0 && ctx.Err() == nil {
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

func (p *TenantPool) wakeOnce(ctx context.Context, wake WakeFn, force bool) (TenantRoute, error) {
	ch := p.wakeGroup.DoChan("wake", func() (any, error) {
		if !force {
			p.mu.Lock()
			if !p.suspended && p.port > 0 {
				rt := TenantRoute{
					TenantID:    p.tenantID,
					State:       "ACTIVE",
					Host:        p.host,
					Port:        p.port,
					SockDir:     p.sockDir,
					AppPassword: p.appPassword,
				}
				p.mu.Unlock()
				return rt, nil
			}
			p.mu.Unlock()
		}
		wroute, werr := wake()
		if werr != nil {
			return TenantRoute{}, werr
		}
		if wroute.Port <= 0 {
			return TenantRoute{}, fmt.Errorf("wake tenant %s returned invalid port %d", p.tenantID, wroute.Port)
		}
		p.UpdateEndpoint(wroute.Host, wroute.SockDir, wroute.Port, wroute.AppPassword)
		return wroute, nil
	})
	select {
	case <-ctx.Done():
		return TenantRoute{}, ctx.Err()
	case res := <-ch:
		if res.Err != nil {
			return TenantRoute{}, res.Err
		}
		return res.Val.(TenantRoute), nil
	}
}

func (p *TenantPool) releaseBackend(b *BackendConn, dirty bool) {
	if b == nil {
		return
	}
	if dirty || b.isClosed() {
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

func (p *TenantPool) acquireReadSlot(ctx context.Context) error {
	if ctx == nil {
		ctx = context.Background()
	}
	if p.draining.Load() {
		return fmt.Errorf("tenant %s is draining", p.tenantID)
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	stopAfter := context.AfterFunc(ctx, func() {
		p.readSemMu.Lock()
		p.readSemCond.Broadcast()
		p.readSemMu.Unlock()
	})
	defer stopAfter()

	deadline := time.Now().Add(10 * time.Second)
	p.readSemMu.Lock()
	limit := p.maxReadBackends
	if limit <= 0 {
		limit = p.maxBackends
	}
	for p.activeReadBackends >= limit {
		if p.draining.Load() {
			p.readSemMu.Unlock()
			return fmt.Errorf("tenant %s is draining", p.tenantID)
		}
		if err := ctx.Err(); err != nil {
			p.readSemMu.Unlock()
			return err
		}
		rem := time.Until(deadline)
		if rem <= 0 {
			p.readSemMu.Unlock()
			return fmt.Errorf("read backend connection pool saturated for tenant %s", p.tenantID)
		}
		timer := time.AfterFunc(rem, func() {
			p.readSemCond.Broadcast()
		})
		p.readSemCond.Wait()
		timer.Stop()
		limit = p.maxReadBackends
		if limit <= 0 {
			limit = p.maxBackends
		}
	}
	if p.draining.Load() {
		p.readSemMu.Unlock()
		return fmt.Errorf("tenant %s is draining", p.tenantID)
	}
	p.activeReadBackends++
	p.readSemMu.Unlock()
	return nil
}

func (p *TenantPool) releaseReadSlot() {
	p.readSemMu.Lock()
	if p.activeReadBackends > 0 {
		p.activeReadBackends--
	}
	p.readSemCond.Signal()
	p.readSemMu.Unlock()
}

func (p *TenantPool) acquireReadBackend(ctx context.Context, clientID uint64) (*BackendConn, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	if err := p.acquireReadSlot(ctx); err != nil {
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
			if b.NeedsReset {
				if !execSimpleBackend(b, "RESET ALL; DEALLOCATE ALL;") {
					b.Close()
					continue
				}
				b.NeedsReset = false
				if b.PreparedStmts != nil {
					b.PreparedStmts.Clear()
				}
				b.ReadWatermark = ""
			} else if now.Sub(b.LastUsed) >= 5*time.Second || extractRawConn(b.Conn) == nil {
				if !execSimpleBackend(b, "") {
					b.Close()
					continue
				}
			} else if isSocketDisconnected(extractRawConn(b.Conn)) {
				b.Close()
				continue
			}
			b.LastClientID = clientID
		} else if now.Sub(b.LastUsed) >= 5*time.Second || extractRawConn(b.Conn) == nil {
			if !execSimpleBackend(b, "") {
				b.Close()
				continue
			}
		} else if isSocketDisconnected(extractRawConn(b.Conn)) {
			b.Close()
			continue
		}
		return b, nil
	}

	p.mu.Lock()
	rhost, rsock, rport, pass, tok := p.readHost, p.readSockDir, p.readPort, p.appPassword, p.readInternalToken
	p.mu.Unlock()
	if tok != "" {
		pass = tok
	}
	if rport <= 0 && rsock == "" {
		p.releaseReadSlot()
		return nil, fmt.Errorf("read engine disabled")
	}
	b, err := p.dialAndStartupCtx(ctx, rhost, rsock, rport, pass, clientID, p.readTLS)
	if err != nil {
		p.releaseReadSlot()
		return nil, err
	}
	return b, nil
}

func (p *TenantPool) releaseReadBackend(b *BackendConn, dirty bool) {
	if b == nil {
		return
	}
	if dirty || b.isClosed() {
		b.Close()
		p.releaseReadSlot()
		return
	}
	b.LastUsed = time.Now()
	p.mu.Lock()
	if len(p.readIdlePool) < p.maxBackends {
		p.readIdlePool = append(p.readIdlePool, b)
		p.mu.Unlock()
		p.releaseReadSlot()
		return
	}
	p.mu.Unlock()
	b.Close()
	p.releaseReadSlot()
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
	} else if bTLS := p.getBackendTLS(); bTLS != nil {
		conn, err = dialPGBackendTLS(ctx, conn, host, bTLS)
		if err != nil {
			return nil, err
		}
	}
	b := &BackendConn{
		Conn:          conn,
		LastClientID:  clientID,
		PreparedStmts: NewPreparedStmtLRU(DefaultBackendPreparedStmtCap),
	}

	_ = b.Conn.SetDeadline(time.Now().Add(5 * time.Second))
	startupParams := map[string]string{
		"user":             p.tenantID,
		"database":         p.tenantID,
		"application_name": "air-pooler",
	}
	if len(readTLS) == 0 {
		startupParams["options"] = "-c idle_in_transaction_session_timeout=60000 -c statement_timeout=30000"
	}
	startup := BuildStartupMessage(startupParams)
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
				_ = b.Conn.SetDeadline(time.Time{})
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
	_ = b.Conn.SetDeadline(time.Now().Add(5 * time.Second))
	defer func() { _ = b.Conn.SetDeadline(time.Time{}) }()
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
	if b == nil {
		return false
	}
	_ = b.Conn.SetDeadline(time.Now().Add(5 * time.Second))
	defer func() { _ = b.Conn.SetDeadline(time.Time{}) }()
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
	return relayUntilReadyWithHooks(b, client, holdCommitBoundary, onCommit, nil)
}

type batchSynthTracker struct {
	steps       []byte
	synthBefore []int
	stepIdx     int
	errored     bool
}

func (tr *batchSynthTracker) emitPending(w io.Writer) bool {
	if tr == nil || tr.errored || tr.stepIdx >= len(tr.synthBefore) {
		return true
	}
	cnt := tr.synthBefore[tr.stepIdx]
	tr.synthBefore[tr.stepIdx] = 0
	for i := 0; i < cnt; i++ {
		if _, err := w.Write(BuildPGMessage('1', nil)); err != nil {
			return false
		}
	}
	return true
}

func (tr *batchSynthTracker) onBackendMsg(t byte, w io.Writer) bool {
	if tr == nil || tr.errored {
		return true
	}
	if t == 'E' {
		tr.errored = true
		return true
	}
	if tr.stepIdx >= len(tr.steps) {
		return true
	}
	cur := tr.steps[tr.stepIdx]
	completed := false
	switch cur {
	case 'P':
		completed = (t == '1')
	case 'B':
		completed = (t == '2')
	case 'C':
		completed = (t == '3')
	case 'D':
		completed = (t == 'T' || t == 'n')
	case 'E':
		completed = (t == 'C' || t == 'I' || t == 's')
	}
	if completed {
		tr.stepIdx++
		return tr.emitPending(w)
	}
	return true
}

func relayUntilReadyWithHooks(b *BackendConn, client io.ReadWriter, holdCommitBoundary bool, onCommit commitBoundaryHook, onStmtEvent func(msgType byte, body []byte)) (stats relayStats, txStatus byte, hadErr bool, ok bool) {
	return relayUntilReadyWithAllHooks(b, client, holdCommitBoundary, onCommit, onStmtEvent, nil, nil)
}

func relayUntilReadyWithAllHooks(b *BackendConn, client io.ReadWriter, holdCommitBoundary bool, onCommit commitBoundaryHook, onStmtEvent func(msgType byte, body []byte), synthTr *batchSynthTracker, onBeforeReady func(byte)) (stats relayStats, txStatus byte, hadErr bool, ok bool) {
	defer func() { _ = b.Conn.SetReadDeadline(time.Time{}) }()
	txStatus = 'I'
	var heldMsgs []byte
	holding := false
	sawCommitTag := false
	sawRollbackTag := false
	if synthTr != nil {
		if !synthTr.emitPending(client) {
			return stats, txStatus, hadErr, false
		}
	}
	const relayFlushThreshold = 32 * 1024
	var outBuf []byte
	flushOut := func() bool {
		if len(outBuf) == 0 {
			return true
		}
		if _, err := client.Write(outBuf); err != nil {
			return false
		}
		outBuf = outBuf[:0]
		return true
	}
	nextDeadlineRefresh := time.Now()
	_ = b.Conn.SetReadDeadline(nextDeadlineRefresh.Add(35 * time.Second))
	nextDeadlineRefresh = nextDeadlineRefresh.Add(5 * time.Second)
	for {
		if now := time.Now(); now.After(nextDeadlineRefresh) {
			_ = b.Conn.SetReadDeadline(now.Add(35 * time.Second))
			nextDeadlineRefresh = now.Add(5 * time.Second)
		}
		t, body, releaseSlab, err := ReadPGPacketSlab(b.Conn)
		if err != nil {
			_ = flushOut()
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
		if onStmtEvent != nil && (t == '1' || t == '3' || t == 'C') {
			onStmtEvent(t, body)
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

		var txByte byte
		if t == 'Z' && len(body) > 0 {
			txByte = body[0]
		}
		pktLen := uint32(4 + len(body))
		var hdr [5]byte
		hdr[0] = t
		hdr[1] = byte(pktLen >> 24)
		hdr[2] = byte(pktLen >> 16)
		hdr[3] = byte(pktLen >> 8)
		hdr[4] = byte(pktLen)

		if holding {
			heldMsgs = append(heldMsgs, hdr[:]...)
			heldMsgs = append(heldMsgs, body...)
			releaseSlab()
			if t == 'Z' && txByte != 0 {
				txStatus = txByte
				if onBeforeReady != nil {
					onBeforeReady(txStatus)
				}
			}
		} else {
			outBuf = append(outBuf, hdr[:]...)
			outBuf = append(outBuf, body...)
			releaseSlab()
			if t == 'Z' && txByte != 0 {
				txStatus = txByte
				if onBeforeReady != nil {
					onBeforeReady(txStatus)
				}
			}
			if len(outBuf) >= relayFlushThreshold || t == 'Z' || t == 'G' || t == 'E' || synthTr != nil {
				if !flushOut() {
					return stats, txStatus, hadErr, false
				}
			}
			if synthTr != nil && t != 'Z' {
				if !synthTr.onBackendMsg(t, client) {
					return stats, txStatus, hadErr, false
				}
			}
		}

		if t == 'G' {
			if !flushOut() {
				return stats, txStatus, hadErr, false
			}
			if !relayCopyIn(b, client) {
				return stats, txStatus, hadErr, false
			}
			continue
		}
		if t == 'Z' && txByte != 0 {
			if !flushOut() {
				return stats, txStatus, hadErr, false
			}
			if onCommit != nil {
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
	return relayFlushBatchWithHooks(b, client, batch, holdCommitBoundary, onCommit, nil)
}

func relayFlushBatchWithHooks(b *BackendConn, client io.ReadWriter, batch []extMsg, holdCommitBoundary bool, onCommit commitBoundaryHook, onStmtEvent func(msgType byte, body []byte)) (stats relayStats, hadErr bool, ok bool) {
	return relayFlushBatchWithAllHooks(b, client, batch, holdCommitBoundary, onCommit, onStmtEvent, nil)
}

func relayFlushBatchWithAllHooks(b *BackendConn, client io.ReadWriter, batch []extMsg, holdCommitBoundary bool, onCommit commitBoundaryHook, onStmtEvent func(msgType byte, body []byte), synthTr *batchSynthTracker) (stats relayStats, hadErr bool, ok bool) {
	defer func() { _ = b.Conn.SetReadDeadline(time.Time{}) }()
	commitPublished := false
	sawCommitTag := false
	sawRollbackTag := false
	if synthTr != nil {
		if !synthTr.emitPending(client) {
			return stats, hadErr, false
		}
	}
	forwardPkt := func() (byte, bool) {
		for {
			_ = b.Conn.SetReadDeadline(time.Now().Add(35 * time.Second))
			t, body, releaseSlab, err := ReadPGPacketSlab(b.Conn)
			if err != nil {
				return 0, false
			}
			stats.bytesOut += uint64(5 + len(body))
			if t == 'D' {
				stats.rowsReturned++
				stats.dataRowBytes += uint64(len(body))
			}
			if t == 'E' {
				hadErr = true
			}
			if onStmtEvent != nil && (t == '1' || t == '3' || t == 'C') {
				onStmtEvent(t, body)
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
			msg := BuildPGMessage(t, body)
			releaseSlab()
			if _, err := client.Write(msg); err != nil {
				return 0, false
			}
			if synthTr != nil {
				if !synthTr.onBackendMsg(t, client) {
					return 0, false
				}
			}
			if t == 'N' || t == 'S' || t == 'A' {
				continue
			}
			return t, true
		}
	}

	for _, m := range batch {
		if m.msgType == 'H' || hadErr {
			break
		}
		switch m.msgType {
		case 'P', 'B', 'C':
			if _, ok := forwardPkt(); !ok {
				return stats, hadErr, false
			}
		case 'D':
			t, ok := forwardPkt()
			if !ok {
				return stats, hadErr, false
			}
			if t == 't' {
				if _, ok := forwardPkt(); !ok {
					return stats, hadErr, false
				}
			}
		case 'E':
			for {
				t, ok := forwardPkt()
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

const maxDRRWaitersPerTenant = 256

type globalSlotWaiter struct {
	ch        chan struct{}
	cancelled atomic.Bool
	granted   bool
}

type drrTenantQueue struct {
	waiters []*globalSlotWaiter
	deficit int
}

// PoolManager is a thread-safe registry of per-tenant TenantPool instances.
type PoolManager struct {
	readTLS        *tls.Config
	maxBackends    int
	idleTimeoutSec int

	mu                      sync.Mutex
	readHost                string
	readSockDir             string
	readPort                int
	internalToken           string
	metering                *MeteringLogger
	writeGov                *WriteGovernor
	bufBudget               *BufferBudget
	sessionBufMaxBytes      int64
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
	drrOrder                []string
	drrQueues               map[string]*drrTenantQueue
	drrCursor               int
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
		drrQueues:               make(map[string]*drrTenantQueue),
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
	pm.dispatchDRRLocked()
	pm.globalSemMu.Unlock()
}

// SetPeerCount updates the active Gateway instance count used to share the aggregate writer limit.
func (pm *PoolManager) SetPeerCount(n int) {
	if n < 1 {
		n = 1
	}
	pm.peerCount.Store(int32(n))
	pm.globalSemMu.Lock()
	pm.dispatchDRRLocked()
	pm.globalSemMu.Unlock()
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

func (pm *PoolManager) effectiveLimitLocked() int {
	if pm.maxAggregateBackends <= 0 {
		return 0
	}
	peers := int(pm.peerCount.Load())
	if peers < 1 {
		peers = 1
	}
	curLimit := pm.maxAggregateBackends / peers
	if curLimit < 1 {
		curLimit = 1
	}
	return curLimit
}

func (pm *PoolManager) dispatchDRRLocked() {
	if len(pm.drrOrder) == 0 {
		return
	}
	curLimit := pm.effectiveLimitLocked()
	for len(pm.drrOrder) > 0 && (curLimit == 0 || pm.activeGlobalBackends < curLimit) {
		if pm.drrCursor >= len(pm.drrOrder) {
			pm.drrCursor = 0
		}
		tid := pm.drrOrder[pm.drrCursor]
		q := pm.drrQueues[tid]
		if q == nil || len(q.waiters) == 0 {
			delete(pm.drrQueues, tid)
			pm.drrOrder = append(pm.drrOrder[:pm.drrCursor], pm.drrOrder[pm.drrCursor+1:]...)
			continue
		}
		q.deficit++
		dispatched := false
		for q.deficit > 0 && len(q.waiters) > 0 && (curLimit == 0 || pm.activeGlobalBackends < curLimit) {
			w := q.waiters[0]
			q.waiters = q.waiters[1:]
			if w.cancelled.Load() {
				continue
			}
			pm.activeGlobalBackends++
			q.deficit--
			w.granted = true
			close(w.ch)
			dispatched = true
		}
		if len(q.waiters) == 0 {
			delete(pm.drrQueues, tid)
			pm.drrOrder = append(pm.drrOrder[:pm.drrCursor], pm.drrOrder[pm.drrCursor+1:]...)
			continue
		}
		pm.drrCursor++
		if !dispatched && curLimit > 0 && pm.activeGlobalBackends >= curLimit {
			break
		}
	}
}

func (pm *PoolManager) removeDRRWaiterLocked(tenantID string, target *globalSlotWaiter) {
	q := pm.drrQueues[tenantID]
	if q == nil {
		return
	}
	for i, w := range q.waiters {
		if w == target {
			q.waiters = append(q.waiters[:i], q.waiters[i+1:]...)
			break
		}
	}
	if len(q.waiters) == 0 {
		delete(pm.drrQueues, tenantID)
		for i, tid := range pm.drrOrder {
			if tid == tenantID {
				pm.drrOrder = append(pm.drrOrder[:i], pm.drrOrder[i+1:]...)
				if pm.drrCursor > i && pm.drrCursor > 0 {
					pm.drrCursor--
				}
				break
			}
		}
	}
}

func (pm *PoolManager) acquireGlobalBackendSlot(ctx context.Context, tenantID string) error {
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return err
	}

	pm.globalSemMu.Lock()
	curLimit := pm.effectiveLimitLocked()
	if curLimit == 0 || (pm.activeGlobalBackends < curLimit && len(pm.drrOrder) == 0) {
		pm.activeGlobalBackends++
		pm.globalSemMu.Unlock()
		return nil
	}
	if pm.drrQueues == nil {
		pm.drrQueues = make(map[string]*drrTenantQueue)
	}
	q := pm.drrQueues[tenantID]
	if q == nil {
		q = &drrTenantQueue{}
		pm.drrQueues[tenantID] = q
		pm.drrOrder = append(pm.drrOrder, tenantID)
	}
	if len(q.waiters) >= maxDRRWaitersPerTenant {
		pm.globalSemMu.Unlock()
		return fmt.Errorf("global slot wait queue full for tenant %s", tenantID)
	}
	w := &globalSlotWaiter{ch: make(chan struct{})}
	q.waiters = append(q.waiters, w)
	pm.globalSemMu.Unlock()

	timer := time.NewTimer(10 * time.Second)
	defer timer.Stop()

	select {
	case <-w.ch:
		return nil
	case <-ctx.Done():
		w.cancelled.Store(true)
		pm.globalSemMu.Lock()
		alreadyGranted := w.granted
		if !alreadyGranted {
			pm.removeDRRWaiterLocked(tenantID, w)
		}
		pm.globalSemMu.Unlock()
		if alreadyGranted {
			pm.releaseGlobalBackendSlot()
		}
		return ctx.Err()
	case <-timer.C:
		w.cancelled.Store(true)
		pm.globalSemMu.Lock()
		alreadyGranted := w.granted
		if !alreadyGranted {
			pm.removeDRRWaiterLocked(tenantID, w)
		}
		peers := int(pm.peerCount.Load())
		if peers < 1 {
			peers = 1
		}
		active := pm.activeGlobalBackends
		maxAgg := pm.maxAggregateBackends
		pm.globalSemMu.Unlock()
		if alreadyGranted {
			pm.releaseGlobalBackendSlot()
		}
		return fmt.Errorf("aggregate writer backend connection limit reached (%d/%d across %d gateway(s))", active, maxAgg, peers)
	}
}

func (pm *PoolManager) releaseGlobalBackendSlot() {
	pm.globalSemMu.Lock()
	if pm.activeGlobalBackends > 0 {
		pm.activeGlobalBackends--
	}
	pm.dispatchDRRLocked()
	pm.globalSemMu.Unlock()
}

// UpdateTenantReadEngineLSN updates a tenant pool's cached read-engine LSN from the push stream.
func (pm *PoolManager) UpdateTenantReadEngineLSN(tenantID string, lsn uint64) {
	if pm == nil || tenantID == "" || lsn == 0 {
		return
	}
	pm.mu.Lock()
	p := pm.pools[tenantID]
	pm.mu.Unlock()
	if p != nil {
		p.UpdateReadEngineLSN(lsn)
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

// SetInternalToken configures the shared internal token used by TenantPools when authenticating to read-engine.
func (pm *PoolManager) SetInternalToken(token string) {
	pm.mu.Lock()
	defer pm.mu.Unlock()
	pm.internalToken = token
	for _, p := range pm.pools {
		if p != nil {
			p.mu.Lock()
			p.readInternalToken = token
			p.mu.Unlock()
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
	p.readInternalToken = pm.internalToken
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

func relayReadBackendBatchWithStatus(readConn, clientConn net.Conn, fallbackCap int, onStmtEvent ...func(msgType byte, body []byte)) (rstats relayStats, txStatus byte, hadErr, streamStarted, snapshotBehind, clientOK bool) {
	rstats, txStatus, hadErr, streamStarted, snapshotBehind, _, clientOK = relayReadBackendBatchWithStatusCancel(readConn, clientConn, fallbackCap, onStmtEvent...)
	return
}

func relayReadBackendBatchWithStatusCancel(readConn, clientConn net.Conn, fallbackCap int, onStmtEvent ...func(msgType byte, body []byte)) (rstats relayStats, txStatus byte, hadErr, streamStarted, snapshotBehind, queryCanceled, clientOK bool) {
	defer func() { _ = readConn.SetReadDeadline(time.Time{}) }()
	const flushChunkBytes = 64 * 1024
	if fallbackCap <= 0 {
		fallbackCap = 1 << 20
	}
	txStatus = 'I'
	clientOK = true
	outBuf := make([]byte, 0, 4096)
	var stmtEvents []extMsg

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
		_ = readConn.SetReadDeadline(time.Now().Add(35 * time.Second))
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
			if isQueryCanceledError(b) {
				queryCanceled = true
			}
		case '1', '3', 'C':
			if len(onStmtEvent) > 0 && onStmtEvent[0] != nil {
				stmtEvents = append(stmtEvents, extMsg{msgType: t, body: b})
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
		} else if !hadErr || queryCanceled {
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

	if hadErr && !streamStarted && !queryCanceled {
		return
	}
	if len(onStmtEvent) > 0 && onStmtEvent[0] != nil {
		for _, ev := range stmtEvents {
			onStmtEvent[0](ev.msgType, ev.body)
		}
	}
	if !flushOut() {
		return
	}
	return
}

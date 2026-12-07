package gateway

import (
	"bytes"
	"context"
	"crypto/rand"
	"crypto/rsa"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/binary"
	"fmt"
	"io"
	"math/big"
	"net"
	"os"
	"runtime"
	"runtime/debug"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/Mahadi-rsio/air/internal/meshtransport"
	"google.golang.org/grpc"
)

func generateTestSelfSignedTLS(t *testing.T) (*tls.Config, *tls.Config) {
	t.Helper()
	priv, err := rsa.GenerateKey(rand.Reader, 2048)
	if err != nil {
		t.Fatalf("generate rsa key: %v", err)
	}
	tmpl := x509.Certificate{
		SerialNumber: big.NewInt(1),
		Subject:      pkix.Name{CommonName: "127.0.0.1"},
		NotBefore:    time.Now().Add(-time.Hour),
		NotAfter:     time.Now().Add(24 * time.Hour),
		KeyUsage:     x509.KeyUsageKeyEncipherment | x509.KeyUsageDigitalSignature,
		ExtKeyUsage:  []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth},
		IPAddresses:  []net.IP{net.ParseIP("127.0.0.1")},
	}
	der, err := x509.CreateCertificate(rand.Reader, &tmpl, &tmpl, &priv.PublicKey, priv)
	if err != nil {
		t.Fatalf("create cert: %v", err)
	}
	cert := tls.Certificate{
		Certificate: [][]byte{der},
		PrivateKey:  priv,
	}
	pool := x509.NewCertPool()
	parsed, _ := x509.ParseCertificate(der)
	pool.AddCert(parsed)
	srvCfg := &tls.Config{Certificates: []tls.Certificate{cert}}
	cliCfg := &tls.Config{RootCAs: pool, ServerName: "127.0.0.1"}
	return srvCfg, cliCfg
}

// --- P2-1: Epoll EPOLLRDHUP + TLS close_notify + stopWatch C1 invariant ---

func TestP2_1_EpollDisconnectAndTLSCloseNotify(t *testing.T) {
	// 1. Plaintext TCP: pipelined data does NOT trigger disconnect, subsequent Close() triggers EPOLLRDHUP.
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
	defer ln.Close()

	srvCh := make(chan net.Conn, 1)
	go func() {
		if c, err := ln.Accept(); err == nil {
			srvCh <- c
		}
	}()
	cli, err := net.Dial("tcp", ln.Addr().String())
	if err != nil {
		t.Fatalf("dial: %v", err)
	}
	srv := <-srvCh
	defer srv.Close()

	var fired atomic.Int32
	stopWatch := watchClientDisconnect(context.Background(), srv, func() {
		fired.Add(1)
	})

	if _, err := cli.Write([]byte("PIPELINED_DATA")); err != nil {
		t.Fatalf("write pipelined: %v", err)
	}
	time.Sleep(25 * time.Millisecond)
	if fired.Load() != 0 {
		t.Fatalf("pipelined data must not trigger disconnect, got %d", fired.Load())
	}

	_ = cli.Close()
	deadline := time.Now().Add(500 * time.Millisecond)
	for fired.Load() == 0 && time.Now().Before(deadline) {
		time.Sleep(5 * time.Millisecond)
	}
	if fired.Load() != 1 {
		t.Fatalf("expected 1 disconnect callback on TCP close, got %d", fired.Load())
	}
	stopWatch()

	// 2. stopWatch() C1 invariant: after stopWatch() returns, closing client must NOT fire callback.
	ln2, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen2: %v", err)
	}
	defer ln2.Close()
	srvCh2 := make(chan net.Conn, 1)
	go func() {
		if c, err := ln2.Accept(); err == nil {
			srvCh2 <- c
		}
	}()
	cli2, err := net.Dial("tcp", ln2.Addr().String())
	if err != nil {
		t.Fatalf("dial2: %v", err)
	}
	srv2 := <-srvCh2
	defer srv2.Close()

	var firedAfterStop atomic.Int32
	stop2 := watchClientDisconnect(context.Background(), srv2, func() {
		firedAfterStop.Add(1)
	})
	stop2()
	_ = cli2.Close()
	time.Sleep(30 * time.Millisecond)
	if firedAfterStop.Load() != 0 {
		t.Fatalf("onDisconnect fired after stopWatch() returned: %d", firedAfterStop.Load())
	}

	// 3. TLS close_notify (record type 0x15 in TLS 1.2) triggers disconnect without closing underlying TCP socket.
	srvTLS, cliTLS := generateTestSelfSignedTLS(t)
	srvTLS.MaxVersion = tls.VersionTLS12
	cliTLS.MaxVersion = tls.VersionTLS12
	ln3, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen3: %v", err)
	}
	defer ln3.Close()
	tlsSrvCh := make(chan *tls.Conn, 1)
	go func() {
		c, err := ln3.Accept()
		if err != nil {
			return
		}
		tc := tls.Server(c, srvTLS)
		if err := tc.Handshake(); err == nil {
			tlsSrvCh <- tc
		} else {
			_ = c.Close()
		}
	}()
	rawCli, err := net.Dial("tcp", ln3.Addr().String())
	if err != nil {
		t.Fatalf("dial3: %v", err)
	}
	defer rawCli.Close()
	tcCli := tls.Client(rawCli, cliTLS)
	if err := tcCli.Handshake(); err != nil {
		t.Fatalf("client TLS handshake: %v", err)
	}
	tcSrv := <-tlsSrvCh
	defer tcSrv.Close()

	var tlsFired atomic.Int32
	stopTLS := watchClientDisconnect(context.Background(), tcSrv, func() {
		tlsFired.Add(1)
	})
	defer stopTLS()

	// CloseWrite sends TLS close_notify (0x15) without closing the TCP socket.
	if err := tcCli.CloseWrite(); err != nil {
		t.Fatalf("TLS CloseWrite: %v", err)
	}
	deadline = time.Now().Add(500 * time.Millisecond)
	for tlsFired.Load() == 0 && time.Now().Before(deadline) {
		time.Sleep(5 * time.Millisecond)
	}
	if tlsFired.Load() != 1 {
		t.Fatalf("expected TLS close_notify to trigger onDisconnect, got %d", tlsFired.Load())
	}
}

// --- P2-2: Global Virtualized Prepared-Statement Cache + LRU Eviction + Cross-Client Sharing ---

func TestP2_2_VirtualizedStmtLRUAndSharing(t *testing.T) {
	// 1. Deterministic naming & LRU eviction
	n1 := virtualPreparedStmtName("  SELECT $1  ", []uint32{23}, "", false)
	n2 := virtualPreparedStmtName("SELECT $1", []uint32{23}, "", false)
	if n1 != n2 || !strings.HasPrefix(n1, "_air_v_") {
		t.Fatalf("expected identical _air_v_ name for normalized SQL, got %q vs %q", n1, n2)
	}
	n3 := virtualPreparedStmtName("SELECT $1", []uint32{25}, "", false)
	if n1 == n3 {
		t.Fatalf("expected distinct name for different paramOIDs, both %q", n1)
	}

	lru := NewPreparedStmtLRU(2)
	if _, ev := lru.Add("a"); ev {
		t.Fatal("unexpected eviction")
	}
	if _, ev := lru.Add("b"); ev {
		t.Fatal("unexpected eviction")
	}
	// Touch "a" so "b" becomes LRU
	if !lru.Contains("a") {
		t.Fatal("expected Contains(a) true")
	}
	evicted, didEvict := lru.Add("c")
	if !didEvict || evicted != "b" {
		t.Fatalf("expected eviction of 'b', got evicted=%q didEvict=%v", evicted, didEvict)
	}

	// 2. End-to-end cross-client sharing + decoupled Close('S')
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen mock pg: %v", err)
	}
	defer ln.Close()

	var parseCount atomic.Int32
	var closeNames []string
	var closeMu sync.Mutex

	go func() {
		for {
			c, err := ln.Accept()
			if err != nil {
				return
			}
			go func(conn net.Conn) {
				defer conn.Close()
				_, _, _, _ = readStartupPacket(conn)
				_, _ = conn.Write(BuildAuthOK())
				_, _ = conn.Write(BuildBackendKeyData(100, 200))
				_, _ = conn.Write(BuildReadyForQuery('I'))

				for {
					mt, mb, rerr := ReadPGPacket(conn)
					if rerr != nil {
						return
					}
					switch mt {
					case 'X':
						return
					case 'Q':
						_, _ = conn.Write(BuildPGMessage('C', appendCStr(nil, "SELECT 1")))
						_, _ = conn.Write(BuildReadyForQuery('I'))
					case 'P':
						parseCount.Add(1)
						_, _ = conn.Write(BuildPGMessage('1', nil))
					case 'B':
						_, _ = conn.Write(BuildPGMessage('2', nil))
					case 'E':
						_, _ = conn.Write(buildPGDataRow("42"))
						_, _ = conn.Write(BuildPGMessage('C', appendCStr(nil, "SELECT 1")))
					case 'C':
						if len(mb) > 0 && mb[0] == 'S' {
							off := 1
							name := ReadCStr(mb, &off)
							closeMu.Lock()
							closeNames = append(closeNames, name)
							closeMu.Unlock()
						}
						_, _ = conn.Write(BuildPGMessage('3', nil))
					case 'S':
						_, _ = conn.Write(BuildReadyForQuery('I'))
					}
				}
			}(c)
		}
	}()

	port := ln.Addr().(*net.TCPAddr).Port
	pool := NewTenantPool("t_vstmt", "127.0.0.1", "", port, "pw", 1, 60)
	pool.SetAuthMethod("cleartext")
	defer pool.Close()

	gwLn, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen gw: %v", err)
	}
	defer gwLn.Close()
	go func() {
		for {
			c, err := gwLn.Accept()
			if err != nil {
				return
			}
			go func(conn net.Conn) {
				defer conn.Close()
				_, _, _, _ = readStartupPacket(conn)
				pool.ServeClient(conn, "t_vstmt", "pw", nil, nil, nil, 0)
			}(c)
		}
	}()

	dialClient := func() net.Conn {
		c, err := net.Dial("tcp", gwLn.Addr().String())
		if err != nil {
			t.Fatalf("dial gw: %v", err)
		}
		_, _ = c.Write(BuildStartupMessage(map[string]string{"user": "t_vstmt", "database": "t_vstmt"}))
		for {
			mt, mb, err := ReadPGPacket(c)
			if err != nil {
				t.Fatalf("startup read: %v", err)
			}
			if mt == 'R' && len(mb) >= 4 && binary.BigEndian.Uint32(mb[:4]) == 3 {
				_, _ = c.Write(BuildPasswordMessage("pw"))
				continue
			}
			if mt == 'Z' {
				return c
			}
		}
	}

	// Client 1: Parse "s1", Bind, Execute, Close('S', "s1"), Sync
	c1 := dialClient()
	_, _ = c1.Write(BuildParseMessage("s1", "SELECT $1", []uint32{23}))
	_, _ = c1.Write(BuildPGMessage('B', append(appendCStr(nil, ""), appendCStr(nil, "s1")...)))
	_, _ = c1.Write(BuildPGMessage('E', appendCStr(nil, "")))
	_, _ = c1.Write(BuildCloseMessage('S', "s1"))
	_, _ = c1.Write(BuildSyncMessage())
	for {
		mt, _, err := ReadPGPacket(c1)
		if err != nil {
			t.Fatalf("c1 read: %v", err)
		}
		if mt == 'Z' {
			break
		}
	}
	_ = c1.Close()

	if got := parseCount.Load(); got != 1 {
		t.Fatalf("expected 1 backend Parse after client 1, got %d", got)
	}
	closeMu.Lock()
	for _, cn := range closeNames {
		if strings.HasPrefix(cn, "_air_v_") {
			closeMu.Unlock()
			t.Fatalf("client Close('S') must NOT evict shared virtualized stmt %q on backend", cn)
		}
	}
	closeMu.Unlock()

	// Client 2: Parse "s2" with same SQL & OID -> must reuse backend cached _air_v_ with 0 new Parse!
	c2 := dialClient()
	_, _ = c2.Write(BuildParseMessage("s2", "SELECT $1", []uint32{23}))
	_, _ = c2.Write(BuildPGMessage('B', append(appendCStr(nil, ""), appendCStr(nil, "s2")...)))
	_, _ = c2.Write(BuildPGMessage('E', appendCStr(nil, "")))
	_, _ = c2.Write(BuildSyncMessage())
	sawParseComplete := false
	for {
		mt, _, err := ReadPGPacket(c2)
		if err != nil {
			t.Fatalf("c2 read: %v", err)
		}
		if mt == '1' {
			sawParseComplete = true
		}
		if mt == 'Z' {
			break
		}
	}
	_ = c2.Close()

	if !sawParseComplete {
		t.Fatal("expected synthesized ParseComplete ('1') for client 2")
	}
	if got := parseCount.Load(); got != 1 {
		t.Fatalf("expected backend Parse count to remain 1 (cache hit across clients), got %d", got)
	}
}

// --- P2-3: DRR Fairness + 16KB Slab + Pre-Auth Token Bucket ---

func TestP2_3_DRRFairnessUnderGlobalSaturation(t *testing.T) {
	pm := NewPoolManager(16, 60)
	pm.SetAggregateMaxBackends(2)

	// Tenant A holds both global slots initially.
	if err := pm.acquireGlobalBackendSlot(context.Background(), "tenant_a"); err != nil {
		t.Fatalf("acquire a1: %v", err)
	}
	if err := pm.acquireGlobalBackendSlot(context.Background(), "tenant_a"); err != nil {
		t.Fatalf("acquire a2: %v", err)
	}

	var grantOrder []string
	var orderMu sync.Mutex
	var wg sync.WaitGroup

	// Enqueue 10 waiters for noisy tenant_a, then 2 waiters for healthy tenant_b.
	for i := 0; i < 10; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			if err := pm.acquireGlobalBackendSlot(context.Background(), "tenant_a"); err == nil {
				orderMu.Lock()
				grantOrder = append(grantOrder, "tenant_a")
				orderMu.Unlock()
				time.Sleep(5 * time.Millisecond)
				pm.releaseGlobalBackendSlot()
			}
		}()
	}
	time.Sleep(15 * time.Millisecond)
	for i := 0; i < 2; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			if err := pm.acquireGlobalBackendSlot(context.Background(), "tenant_b"); err == nil {
				orderMu.Lock()
				grantOrder = append(grantOrder, "tenant_b")
				orderMu.Unlock()
				time.Sleep(5 * time.Millisecond)
				pm.releaseGlobalBackendSlot()
			}
		}()
	}
	time.Sleep(15 * time.Millisecond)

	// Release initial 2 slots to start DRR dispatch.
	pm.releaseGlobalBackendSlot()
	pm.releaseGlobalBackendSlot()
	wg.Wait()

	// Verify tenant_b was served early (within first 4 grants), not starved behind all 10 tenant_a waiters.
	bIdx := -1
	for i, tid := range grantOrder {
		if tid == "tenant_b" {
			bIdx = i
			break
		}
	}
	if bIdx < 0 || bIdx >= 4 {
		t.Fatalf("expected DRR to serve tenant_b early without starvation, got grantOrder=%v", grantOrder)
	}
}

func TestP2_3_SlabBufferPoolAndPreAuthLimiter(t *testing.T) {
	bp := getSlab()
	if len(*bp) != SlabSize || SlabSize != 16384 {
		t.Fatalf("expected 16384-byte slab, got %d", len(*bp))
	}
	putSlab(bp)

	// Test ReadPGPacketSlab with <=16KB and >16KB payloads
	smallPayload := bytes.Repeat([]byte{'a'}, 1024)
	largePayload := bytes.Repeat([]byte{'b'}, 20000)
	var wire bytes.Buffer
	wire.Write(BuildPGMessage('D', smallPayload))
	wire.Write(BuildPGMessage('D', largePayload))

	mt, body, rel, err := ReadPGPacketSlab(&wire)
	if err != nil || mt != 'D' || !bytes.Equal(body, smallPayload) {
		t.Fatalf("small slab read failed: mt=%c len=%d err=%v", mt, len(body), err)
	}
	rel()

	mt, body, rel, err = ReadPGPacketSlab(&wire)
	if err != nil || mt != 'D' || !bytes.Equal(body, largePayload) {
		t.Fatalf("large slab read failed: mt=%c len=%d err=%v", mt, len(body), err)
	}
	rel()

	// Pre-auth token bucket with bounded LRU
	lim := NewIPTokenBucketLimiter(10, 3, 2)
	now := time.Now()
	for i := 0; i < 3; i++ {
		if !lim.AllowAt("10.0.0.1:1234", now) {
			t.Fatalf("expected burst %d to be allowed", i)
		}
	}
	if lim.AllowAt("10.0.0.1:1234", now) {
		t.Fatal("expected 4th request to be rate-limited")
	}
	if !lim.AllowAt("10.0.0.1:1234", now.Add(200*time.Millisecond)) {
		t.Fatal("expected refill after 200ms")
	}
	// LRU bound check (maxEntries = 2)
	_ = lim.AllowAt("10.0.0.2:1111", now)
	_ = lim.AllowAt("10.0.0.3:2222", now)
	if got := lim.TrackedIPs(); got > 2 {
		t.Fatalf("expected bounded tracked IPs <= 2, got %d", got)
	}
}

// --- P2-4: O(1) CancelRouter + crypto/rand gwSecret + per-IP token bucket ---

func TestP2_4_O1CancelRouterAndCryptoSecret(t *testing.T) {
	sec, err := generateCryptoSecret()
	if err != nil || sec == 0 {
		t.Fatalf("expected non-zero crypto secret, got %d err=%v", sec, err)
	}

	reg1 := NewCancelRegistry()
	reg1.SetNodeID(42)
	pid1 := reg1.AllocGWPID()
	if uint16(pid1>>20) != 42 {
		t.Fatalf("expected nodeID 42 in upper 12 bits, got %d", pid1>>20)
	}

	reg2 := NewCancelRegistry()
	reg2.SetNodeID(43)
	pid2 := reg2.AllocGWPID()
	var cancelled2 atomic.Bool
	reg2.RegisterSession(pid2, 9999, func() { cancelled2.Store(true) })

	// Start peer 43 mesh gRPC server
	meshLn, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen mesh: %v", err)
	}
	defer meshLn.Close()
	meshSrv := grpc.NewServer(meshtransport.ServerOptions(nil)...)
	registerGatewayMeshService(meshSrv, &gatewayMeshService{
		internalToken: "tok",
		cancelReg:     reg2,
	})
	go func() { _ = meshSrv.Serve(meshLn) }()
	defer meshSrv.Stop()

	router := NewCancelRouter(reg1, "tok", []string{"127.0.0.1:1"}, "", 9093)
	defer router.Close()
	router.SetNodeID(42)
	router.SetNodePeer(43, meshLn.Addr().String())

	// O(1) direct forward to peer 43 without hitting dead fallback peer 127.0.0.1:1
	if !router.ForwardCancel(context.Background(), pid2, 9999) {
		t.Fatal("expected O(1) ForwardCancel to peer 43 to succeed")
	}
	if !cancelled2.Load() {
		t.Fatal("expected peer 43 session cancel callback to fire")
	}

	// O(1) local miss for own nodeID 42 returns false without contacting peers
	if router.ForwardCancel(context.Background(), pid1, 12345) {
		t.Fatal("expected false for unknown local secret")
	}
}

// --- P2-5: Zero-RTT <5s Healthy Checkout + Dirty-Flagged Reset ---

func TestP2_5_ZeroRTTCheckoutAndDirtyReset(t *testing.T) {
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen mock pg: %v", err)
	}
	defer ln.Close()

	var emptyQueries atomic.Int32
	var resetQueries atomic.Int32

	go func() {
		for {
			c, err := ln.Accept()
			if err != nil {
				return
			}
			go func(conn net.Conn) {
				defer conn.Close()
				_, _, _, _ = readStartupPacket(conn)
				_, _ = conn.Write(BuildAuthOK())
				_, _ = conn.Write(BuildBackendKeyData(101, 202))
				_, _ = conn.Write(BuildReadyForQuery('I'))

				for {
					mt, mb, rerr := ReadPGPacket(conn)
					if rerr != nil {
						return
					}
					if mt == 'X' {
						return
					}
					if mt == 'Q' {
						off := 0
						sql := ReadCStr(mb, &off)
						if sql == "" {
							emptyQueries.Add(1)
						}
						if strings.Contains(sql, "RESET ALL") {
							resetQueries.Add(1)
						}
						_, _ = conn.Write(BuildPGMessage('C', appendCStr(nil, "OK")))
						_, _ = conn.Write(BuildReadyForQuery('I'))
					}
				}
			}(c)
		}
	}()

	port := ln.Addr().(*net.TCPAddr).Port
	pool := NewTenantPool("t_0rtt", "127.0.0.1", "", port, "pw", 2, 60)
	defer pool.Close()

	// Client 1 checks out, doesn't dirty session, releases.
	b1, err := pool.acquireBackend(context.Background(), 1)
	if err != nil {
		t.Fatalf("acquire 1: %v", err)
	}
	b1.PreparedStmts.Add("_air_v_keepme")
	pool.releaseBackend(b1, false)

	// Client 2 checks out within <5s when !NeedsReset -> 0-RTT (no empty query, no RESET ALL, LRU preserved).
	b2, err := pool.acquireBackend(context.Background(), 2)
	if err != nil {
		t.Fatalf("acquire 2: %v", err)
	}
	if emptyQueries.Load() != 0 || resetQueries.Load() != 0 {
		t.Fatalf("expected 0-RTT checkout, got empty=%d reset=%d", emptyQueries.Load(), resetQueries.Load())
	}
	if !b2.PreparedStmts.Peek("_air_v_keepme") {
		t.Fatal("expected PreparedStmts LRU to be preserved when !NeedsReset")
	}

	// Mark dirty and release -> Client 3 must trigger RESET ALL; DEALLOCATE ALL; and clear LRU.
	b2.NeedsReset = true
	pool.releaseBackend(b2, false)

	b3, err := pool.acquireBackend(context.Background(), 3)
	if err != nil {
		t.Fatalf("acquire 3: %v", err)
	}
	if resetQueries.Load() != 1 {
		t.Fatalf("expected 1 RESET ALL on dirty client switch, got %d", resetQueries.Load())
	}
	if b3.NeedsReset {
		t.Fatal("expected NeedsReset cleared after reset")
	}
	if b3.PreparedStmts.Len() != 0 {
		t.Fatalf("expected PreparedStmts LRU cleared after reset, got len=%d", b3.PreparedStmts.Len())
	}
	pool.releaseBackend(b3, false)
}

// --- P2-6: Push LSN Fast-Path & Pinning Containment (<= 20%) + Drain Eviction ---

func TestP2_6_PushLSNAndPinningContainment(t *testing.T) {
	pm := NewPoolManager(10, 60)
	pool := pm.GetOrCreate(TenantRoute{
		TenantID:    "t_pin",
		State:       "ACTIVE",
		Host:        "127.0.0.1",
		Port:        1,
		AppPassword: "pw",
	}, nil)
	defer pm.CloseAll()

	// 1. Push LSN fast-path skips queryLSNBackend RTT
	pm.UpdateTenantReadEngineLSN("t_pin", 0x2000)
	stProbe := &clientSessionState{sessionWriteLSN: 0x1000}
	rlsn, minLSN, healthy := pool.syncReadEngineForQuery(context.Background(), stProbe, false, true)
	if !healthy || rlsn != 0x2000 || minLSN != 0x1000 {
		t.Fatalf("expected fresh push LSN fast-path, got rlsn=%x minLSN=%x healthy=%v", rlsn, minLSN, healthy)
	}

	// 2. Pinning containment: maxBackends=10 -> <= 20% = 2 pinned sessions max
	if got := pool.maxPinnedClients(); got != 2 {
		t.Fatalf("expected maxPinnedClients=2 for maxBackends=10, got %d", got)
	}
	c1Srv, c1Cli := net.Pipe()
	defer c1Srv.Close()
	defer c1Cli.Close()
	c2Srv, c2Cli := net.Pipe()
	defer c2Srv.Close()
	defer c2Cli.Close()

	st1 := &clientSessionState{clientID: 1, client: c1Srv, txStatus: 'I'}
	st1.setTxStatus('I')
	st2 := &clientSessionState{clientID: 2, client: c2Srv, txStatus: 'I'}
	st2.setTxStatus('I')
	st3 := &clientSessionState{clientID: 3, txStatus: 'I'}
	st3.setTxStatus('I')

	if !pool.tryPinSession(st1) || !pool.tryPinSession(st2) {
		t.Fatal("expected first 2 pinned sessions to succeed")
	}
	if pool.tryPinSession(st3) {
		t.Fatal("expected 3rd pinned session to be rejected by <=20% quota")
	}

	// Active in-transaction pinned session vetoes RequestDrain
	st2.setTxStatus('T')
	if err := pool.RequestDrain(50 * time.Millisecond); err == nil {
		t.Fatal("expected RequestDrain to be vetoed by in-tx pinned session")
	}
	pool.CancelDrain()

	// Idle pinned sessions are evicted on RequestDrain
	st2.setTxStatus('I')
	// Simulate ServeClient cleanup on socket close
	go func() {
		buf := make([]byte, 1)
		_, _ = c1Cli.Read(buf)
		pool.unpinSession(st1)
	}()
	go func() {
		buf := make([]byte, 1)
		_, _ = c2Cli.Read(buf)
		pool.unpinSession(st2)
	}()

	if err := pool.RequestDrain(200 * time.Millisecond); err != nil {
		t.Fatalf("expected RequestDrain to evict idle pinned sessions and succeed, got: %v", err)
	}
	if pool.pinnedClients.Load() != 0 {
		t.Fatalf("expected 0 pinned clients after drain eviction, got %d", pool.pinnedClients.Load())
	}
}

func TestP2_4_GatewayNodeIDDerivation(t *testing.T) {
	id1 := DeriveGatewayNodeID("gw-1", "10.0.0.1:5432")
	id2 := DeriveGatewayNodeID("gw-2", "10.0.0.2:5432")
	if id1 == 0 || id1 > 0xFFF || id2 == 0 || id2 > 0xFFF {
		t.Fatalf("nodeIDs out of 12-bit non-zero range: %d, %d", id1, id2)
	}
	if id1 == id2 {
		t.Fatalf("expected distinct derived nodeIDs, both %d", id1)
	}
	_ = fmt.Sprintf("ok:%d:%d", id1, id2)
	_ = io.EOF
}

// --- Cycle 1 Fix Regression Tests ---

func TestP2_1_TLS13CloseNotifyAndPipelinedData(t *testing.T) {
	srvTLS, cliTLS := generateTestSelfSignedTLS(t)
	srvTLS.MinVersion = tls.VersionTLS13
	cliTLS.MinVersion = tls.VersionTLS13

	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
	defer ln.Close()

	srvCh := make(chan *peekableTLSConn, 1)
	go func() {
		c, err := ln.Accept()
		if err != nil {
			return
		}
		tc := tls.Server(c, srvTLS)
		if err := tc.Handshake(); err == nil {
			srvCh <- newPeekableTLSConn(tc)
		} else {
			_ = c.Close()
		}
	}()

	rawCli, err := net.Dial("tcp", ln.Addr().String())
	if err != nil {
		t.Fatalf("dial: %v", err)
	}
	defer rawCli.Close()
	tcCli := tls.Client(rawCli, cliTLS)
	if err := tcCli.Handshake(); err != nil {
		t.Fatalf("client TLS 1.3 handshake: %v", err)
	}
	ptSrv := <-srvCh
	defer ptSrv.Close()

	// 1. Pipelined TLS 1.3 data must NOT trigger disconnect and must be readable intact.
	var fired atomic.Int32
	stopWatch := watchClientDisconnect(context.Background(), ptSrv, func() {
		fired.Add(1)
	})
	if _, err := tcCli.Write([]byte("HELLO_TLS13")); err != nil {
		t.Fatalf("write pipelined TLS 1.3: %v", err)
	}
	time.Sleep(30 * time.Millisecond)
	if fired.Load() != 0 {
		t.Fatalf("pipelined TLS 1.3 data must not trigger disconnect, got %d", fired.Load())
	}
	got := make([]byte, len("HELLO_TLS13"))
	if _, err := io.ReadFull(ptSrv, got); err != nil {
		t.Fatalf("read pipelined TLS 1.3: %v", err)
	}
	if string(got) != "HELLO_TLS13" {
		t.Fatalf("corrupted pipelined TLS 1.3 data: got %q", string(got))
	}
	stopWatch()

	// 2. TLS 1.3 encrypted close_notify (0x17) must trigger disconnect via peekableTLSConn.
	var fired2 atomic.Int32
	stopWatch2 := watchClientDisconnect(context.Background(), ptSrv, func() {
		fired2.Add(1)
	})
	defer stopWatch2()
	if err := tcCli.CloseWrite(); err != nil {
		t.Fatalf("TLS 1.3 CloseWrite: %v", err)
	}
	deadline := time.Now().Add(500 * time.Millisecond)
	for fired2.Load() == 0 && time.Now().Before(deadline) {
		time.Sleep(5 * time.Millisecond)
	}
	if fired2.Load() != 1 {
		t.Fatalf("expected TLS 1.3 encrypted close_notify to trigger onDisconnect, got %d", fired2.Load())
	}
}

func TestP2_2_PipelinedParseHitOrderingAndErrorSuppression(t *testing.T) {
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen mock pg: %v", err)
	}
	defer ln.Close()

	go func() {
		for {
			c, err := ln.Accept()
			if err != nil {
				return
			}
			go func(conn net.Conn) {
				defer conn.Close()
				_, _, _, _ = readStartupPacket(conn)
				_, _ = conn.Write(BuildAuthOK())
				_, _ = conn.Write(BuildBackendKeyData(110, 220))
				_, _ = conn.Write(BuildReadyForQuery('I'))

				inErr := false
				for {
					mt, mb, rerr := ReadPGPacket(conn)
					if rerr != nil {
						return
					}
					if mt == 'X' {
						return
					}
					if mt == 'S' {
						inErr = false
						_, _ = conn.Write(BuildReadyForQuery('I'))
						continue
					}
					if inErr {
						continue
					}
					switch mt {
					case 'P':
						off := 0
						_ = ReadCStr(mb, &off)
						q := ReadCStr(mb, &off)
						if strings.Contains(q, "BAD_SQL") {
							inErr = true
							_, _ = conn.Write(BuildErrorResponse("ERROR", "42601", "syntax error"))
						} else {
							_, _ = conn.Write(BuildPGMessage('1', nil))
						}
					case 'B':
						_, _ = conn.Write(BuildPGMessage('2', nil))
					case 'E':
						_, _ = conn.Write(BuildPGMessage('C', appendCStr(nil, "SELECT 1")))
					}
				}
			}(c)
		}
	}()

	port := ln.Addr().(*net.TCPAddr).Port
	pool := NewTenantPool("t_pipe", "127.0.0.1", "", port, "pw", 1, 60)
	pool.SetAuthMethod("cleartext")
	defer pool.Close()

	gwLn, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen gw: %v", err)
	}
	defer gwLn.Close()
	go func() {
		for {
			c, err := gwLn.Accept()
			if err != nil {
				return
			}
			go func(conn net.Conn) {
				defer conn.Close()
				_, _, _, _ = readStartupPacket(conn)
				pool.ServeClient(conn, "t_pipe", "pw", nil, nil, nil, 0)
			}(c)
		}
	}()

	dial := func() net.Conn {
		c, err := net.Dial("tcp", gwLn.Addr().String())
		if err != nil {
			t.Fatalf("dial: %v", err)
		}
		_, _ = c.Write(BuildStartupMessage(map[string]string{"user": "t_pipe", "database": "t_pipe"}))
		for {
			mt, mb, err := ReadPGPacket(c)
			if err != nil {
				t.Fatalf("startup: %v", err)
			}
			if mt == 'R' && len(mb) >= 4 && binary.BigEndian.Uint32(mb[:4]) == 3 {
				_, _ = c.Write(BuildPasswordMessage("pw"))
				continue
			}
			if mt == 'Z' {
				return c
			}
		}
	}

	readTypesUntilZ := func(c net.Conn) string {
		var types []byte
		for {
			mt, _, err := ReadPGPacket(c)
			if err != nil {
				t.Fatalf("read packet: %v", err)
			}
			types = append(types, mt)
			if mt == 'Z' {
				return string(types)
			}
		}
	}

	// Warm up cached statement "SELECT $1"
	c1 := dial()
	_, _ = c1.Write(BuildParseMessage("warm", "SELECT $1", []uint32{23}))
	_, _ = c1.Write(BuildSyncMessage())
	if got := readTypesUntilZ(c1); got != "1Z" {
		t.Fatalf("warmup got %q, want 1Z", got)
	}

	// 1. Pipelined [Parse(miss), Bind, Execute, Parse(hit), Bind, Execute, Sync] -> "12C12CZ"
	var batch1 bytes.Buffer
	batch1.Write(BuildParseMessage("m1", "SELECT $1 + 1", []uint32{23}))
	batch1.Write(BuildPGMessage('B', append(appendCStr(nil, ""), appendCStr(nil, "m1")...)))
	batch1.Write(BuildPGMessage('E', appendCStr(nil, "")))
	batch1.Write(BuildParseMessage("h1", "SELECT $1", []uint32{23}))
	batch1.Write(BuildPGMessage('B', append(appendCStr(nil, ""), appendCStr(nil, "h1")...)))
	batch1.Write(BuildPGMessage('E', appendCStr(nil, "")))
	batch1.Write(BuildSyncMessage())
	_, _ = c1.Write(batch1.Bytes())
	if got := readTypesUntilZ(c1); got != "12C12CZ" {
		t.Fatalf("pipelined Parse(miss)+Parse(hit) got %q, want 12C12CZ", got)
	}

	// 2. Pipelined [Parse(err), Bind, Execute, Parse(hit), Bind, Execute, Sync] -> "EZ" (no premature '1')
	var batch2 bytes.Buffer
	batch2.Write(BuildParseMessage("bad", "BAD_SQL", nil))
	batch2.Write(BuildPGMessage('B', append(appendCStr(nil, ""), appendCStr(nil, "bad")...)))
	batch2.Write(BuildPGMessage('E', appendCStr(nil, "")))
	batch2.Write(BuildParseMessage("h2", "SELECT $1", []uint32{23}))
	batch2.Write(BuildPGMessage('B', append(appendCStr(nil, ""), appendCStr(nil, "h2")...)))
	batch2.Write(BuildPGMessage('E', appendCStr(nil, "")))
	batch2.Write(BuildSyncMessage())
	_, _ = c1.Write(batch2.Bytes())
	if got := readTypesUntilZ(c1); got != "EZ" {
		t.Fatalf("pipelined Parse(err)+Parse(hit) got %q, want EZ", got)
	}
	_ = c1.Close()
}

func TestP2_4_CancelRouterNodePeerParsing(t *testing.T) {
	reg := NewCancelRegistry()
	reg.SetNodeID(10)
	cr := NewCancelRouter(reg, "tok", []string{"11=127.0.0.1:9111", "127.0.0.1:9222"}, "", 9093)
	defer cr.Close()
	cr.mu.Lock()
	gotPeer11 := cr.nodePeers[11]
	cr.mu.Unlock()
	if gotPeer11 != "127.0.0.1:9111" {
		t.Fatalf("expected nodePeers[11]=127.0.0.1:9111, got %q", gotPeer11)
	}
}

func TestP2_5_SimpleQuerySetConfigAndMultiStmtNeedsReset(t *testing.T) {
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen mock pg: %v", err)
	}
	defer ln.Close()

	var resetCount atomic.Int32
	go func() {
		for {
			c, err := ln.Accept()
			if err != nil {
				return
			}
			go func(conn net.Conn) {
				defer conn.Close()
				_, _, _, _ = readStartupPacket(conn)
				_, _ = conn.Write(BuildAuthOK())
				_, _ = conn.Write(BuildBackendKeyData(111, 222))
				_, _ = conn.Write(BuildReadyForQuery('I'))

				for {
					mt, mb, rerr := ReadPGPacket(conn)
					if rerr != nil {
						return
					}
					if mt == 'X' {
						return
					}
					if mt == 'Q' {
						off := 0
						sql := ReadCStr(mb, &off)
						if strings.Contains(sql, "RESET ALL") {
							resetCount.Add(1)
						}
						_, _ = conn.Write(BuildPGMessage('C', appendCStr(nil, "OK")))
						_, _ = conn.Write(BuildReadyForQuery('I'))
					}
				}
			}(c)
		}
	}()

	port := ln.Addr().(*net.TCPAddr).Port
	pool := NewTenantPool("t_sc", "127.0.0.1", "", port, "pw", 1, 60)
	pool.SetAuthMethod("cleartext")
	defer pool.Close()

	gwLn, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen gw: %v", err)
	}
	defer gwLn.Close()
	go func() {
		for {
			c, err := gwLn.Accept()
			if err != nil {
				return
			}
			go func(conn net.Conn) {
				defer conn.Close()
				_, _, _, _ = readStartupPacket(conn)
				pool.ServeClient(conn, "t_sc", "pw", nil, nil, nil, 0)
			}(c)
		}
	}()

	runSimple := func(sql string) {
		c, err := net.Dial("tcp", gwLn.Addr().String())
		if err != nil {
			t.Fatalf("dial: %v", err)
		}
		defer c.Close()
		_, _ = c.Write(BuildStartupMessage(map[string]string{"user": "t_sc", "database": "t_sc"}))
		for {
			mt, mb, err := ReadPGPacket(c)
			if err != nil {
				t.Fatalf("startup: %v", err)
			}
			if mt == 'R' && len(mb) >= 4 && binary.BigEndian.Uint32(mb[:4]) == 3 {
				_, _ = c.Write(BuildPasswordMessage("pw"))
				continue
			}
			if mt == 'Z' {
				break
			}
		}
		_, _ = c.Write(BuildSimpleQuery(sql))
		for {
			mt, _, err := ReadPGPacket(c)
			if err != nil {
				t.Fatalf("query read: %v", err)
			}
			if mt == 'Z' {
				break
			}
		}
	}

	// Client 1 runs set_config(...) -> must mark NeedsReset=true
	runSimple("SELECT set_config('work_mem', '16MB', false)")
	// Client 2 runs multi-statement BEGIN; SET ...; COMMIT; -> must trigger RESET ALL from Client 1 AND mark NeedsReset=true
	runSimple("BEGIN; SET work_mem = '32MB'; COMMIT;")
	// Client 3 runs clean SELECT 1 -> must trigger RESET ALL from Client 2
	runSimple("SELECT 1")

	if got := resetCount.Load(); got != 2 {
		t.Fatalf("expected 2 RESET ALL calls after set_config and BEGIN;SET;COMMIT, got %d", got)
	}
}

func TestP2_6_RequestDrainPostCommitIdlePinnedEviction(t *testing.T) {
	pool := NewTenantPool("t_drain_commit", "127.0.0.1", "", 1, "pw", 10, 60)
	defer pool.Close()

	c1Srv, c1Cli := net.Pipe()
	defer c1Srv.Close()
	defer c1Cli.Close()

	st := &clientSessionState{clientID: 1, client: c1Srv}
	st.setTxStatus('T')
	if !pool.tryPinSession(st) {
		t.Fatal("expected pin to succeed")
	}

	go func() {
		buf := make([]byte, 1)
		_, _ = c1Cli.Read(buf)
		pool.unpinSession(st)
	}()

	// Transition from 'T' -> 'I' after 30ms (simulating COMMIT during drain wait)
	go func() {
		time.Sleep(30 * time.Millisecond)
		st.setTxStatus('I')
	}()

	if err := pool.RequestDrain(300 * time.Millisecond); err != nil {
		t.Fatalf("expected RequestDrain to wait for COMMIT and evict newly idle pinned session, got: %v", err)
	}
	if pool.pinnedClients.Load() != 0 {
		t.Fatalf("expected 0 pinned clients after drain, got %d", pool.pinnedClients.Load())
	}
}

func TestP2_2_EnsureSessionAndStmtsNoSelfEviction(t *testing.T) {
	srv, cli := net.Pipe()
	defer srv.Close()
	defer cli.Close()

	pool := NewTenantPool("t_self_evict", "127.0.0.1", "", 1, "pw", 4, 60)
	defer pool.Close()

	lru := NewPreparedStmtLRU(2)
	lru.Add("B") // B is LRU
	lru.Add("A") // A is MRU
	b := &BackendConn{
		Conn:          srv,
		PreparedStmts: lru,
	}
	st := &clientSessionState{
		clientStmts: map[string]PreparedDef{
			"sb": {ClientName: "sb", GlobalName: "B", Query: "SELECT 2"},
			"sc": {ClientName: "sc", GlobalName: "C", Query: "SELECT 3"},
		},
	}

	var closedNames []string
	var parsedNames []string
	var wg sync.WaitGroup
	wg.Add(1)
	go func() {
		defer wg.Done()
		for {
			mt, mb, err := ReadPGPacket(cli)
			if err != nil {
				return
			}
			switch mt {
			case 'C':
				off := 1
				closedNames = append(closedNames, ReadCStr(mb, &off))
			case 'P':
				off := 0
				parsedNames = append(parsedNames, ReadCStr(mb, &off))
			case 'S':
				if len(closedNames) > len(parsedNames) {
					_, _ = cli.Write(BuildPGMessage('3', nil))
				} else {
					_, _ = cli.Write(BuildPGMessage('1', nil))
				}
				_, _ = cli.Write(BuildReadyForQuery('I'))
			}
		}
	}()

	if !pool.ensureSessionAndStmts(b, st) {
		t.Fatal("ensureSessionAndStmts failed")
	}
	_ = srv.Close()
	wg.Wait()

	if !b.PreparedStmts.Peek("B") || !b.PreparedStmts.Peek("C") || b.PreparedStmts.Peek("A") {
		t.Fatalf("expected {B, C} in LRU after ensureSessionAndStmts, got A=%v B=%v C=%v",
			b.PreparedStmts.Peek("A"), b.PreparedStmts.Peek("B"), b.PreparedStmts.Peek("C"))
	}
	if len(closedNames) != 1 || closedNames[0] != "A" {
		t.Fatalf("expected A to be evicted (not B), got closedNames=%v", closedNames)
	}
	if len(parsedNames) != 1 || parsedNames[0] != "C" {
		t.Fatalf("expected only C to be parsed, got parsedNames=%v", parsedNames)
	}
}

func TestP2_1_TLS13PipelinedDataThenCloseNotifyWhileWatching(t *testing.T) {
	srvTLS, cliTLS := generateTestSelfSignedTLS(t)
	srvTLS.MinVersion = tls.VersionTLS13
	cliTLS.MinVersion = tls.VersionTLS13

	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
	defer ln.Close()

	srvCh := make(chan *peekableTLSConn, 1)
	go func() {
		c, err := ln.Accept()
		if err != nil {
			return
		}
		tc := tls.Server(c, srvTLS)
		if err := tc.Handshake(); err == nil {
			srvCh <- newPeekableTLSConn(tc)
		} else {
			_ = c.Close()
		}
	}()

	rawCli, err := net.Dial("tcp", ln.Addr().String())
	if err != nil {
		t.Fatalf("dial: %v", err)
	}
	defer rawCli.Close()
	tcCli := tls.Client(rawCli, cliTLS)
	if err := tcCli.Handshake(); err != nil {
		t.Fatalf("client TLS 1.3 handshake: %v", err)
	}
	ptSrv := <-srvCh
	defer ptSrv.Close()

	var fired atomic.Int32
	stopWatch := watchClientDisconnect(context.Background(), ptSrv, func() {
		fired.Add(1)
	})
	defer stopWatch()

	// Send pipelined data while watcher is armed
	if _, err := tcCli.Write([]byte("PIPELINED_QUERY_1")); err != nil {
		t.Fatalf("write pipelined: %v", err)
	}
	time.Sleep(30 * time.Millisecond)
	if fired.Load() != 0 {
		t.Fatalf("pipelined data must not trigger disconnect, got %d", fired.Load())
	}

	// Without stopping the watcher, send TLS 1.3 close_notify -> EPOLLIN must still be armed and detect it!
	if err := tcCli.CloseWrite(); err != nil {
		t.Fatalf("TLS 1.3 CloseWrite: %v", err)
	}
	deadline := time.Now().Add(500 * time.Millisecond)
	for fired.Load() == 0 && time.Now().Before(deadline) {
		time.Sleep(5 * time.Millisecond)
	}
	if fired.Load() != 1 {
		t.Fatalf("expected TLS 1.3 close_notify after pipelined data to trigger onDisconnect, got %d", fired.Load())
	}

	// Verify pipelined data was buffered intact and not lost
	got := make([]byte, len("PIPELINED_QUERY_1"))
	if _, err := io.ReadFull(ptSrv, got); err != nil {
		t.Fatalf("read buffered pipelined data: %v", err)
	}
	if string(got) != "PIPELINED_QUERY_1" {
		t.Fatalf("corrupted pipelined data: got %q", string(got))
	}
}

func TestP2_1_PeekableTLSConcurrentReadAndPeek(t *testing.T) {
	srvTLS, cliTLS := generateTestSelfSignedTLS(t)
	srvTLS.MinVersion = tls.VersionTLS13
	cliTLS.MinVersion = tls.VersionTLS13

	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
	defer ln.Close()

	srvCh := make(chan *peekableTLSConn, 1)
	go func() {
		c, err := ln.Accept()
		if err != nil {
			return
		}
		tc := tls.Server(c, srvTLS)
		if err := tc.Handshake(); err == nil {
			srvCh <- newPeekableTLSConn(tc)
		} else {
			_ = c.Close()
		}
	}()

	rawCli, err := net.Dial("tcp", ln.Addr().String())
	if err != nil {
		t.Fatalf("dial: %v", err)
	}
	defer rawCli.Close()
	tcCli := tls.Client(rawCli, cliTLS)
	if err := tcCli.Handshake(); err != nil {
		t.Fatalf("handshake: %v", err)
	}
	ptSrv := <-srvCh
	defer ptSrv.Close()

	const totalChunks = 50
	var want bytes.Buffer
	for i := 0; i < totalChunks; i++ {
		fmt.Fprintf(&want, "CHUNK_%04d|", i)
	}
	wantStr := want.String()

	var wg sync.WaitGroup
	wg.Add(1)
	go func() {
		defer wg.Done()
		for i := 0; i < totalChunks; i++ {
			_, _ = fmt.Fprintf(tcCli, "CHUNK_%04d|", i)
			time.Sleep(time.Millisecond)
		}
		_ = tcCli.CloseWrite()
	}()

	// Concurrent PeekCloseNotify while ReadAll drains the stream — must preserve exact byte order
	peekDone := make(chan struct{})
	go func() {
		defer close(peekDone)
		for {
			disc, _ := ptSrv.PeekCloseNotify()
			if disc {
				return
			}
			time.Sleep(time.Millisecond)
		}
	}()

	gotBytes, err := io.ReadAll(ptSrv)
	if err != nil {
		t.Fatalf("ReadAll: %v", err)
	}
	wg.Wait()
	<-peekDone
	if string(gotBytes) != wantStr {
		t.Fatalf("stream reordering or corruption: got len=%d want len=%d", len(gotBytes), len(wantStr))
	}
}

func TestP2_2_BatchDescribeSPromotionBeforeEviction(t *testing.T) {
	backendGw, backendMock := net.Pipe()
	defer backendGw.Close()
	defer backendMock.Close()
	clientGw, clientMock := net.Pipe()
	defer clientGw.Close()
	defer clientMock.Close()

	pool := NewTenantPool("t_desc_promo", "127.0.0.1", "", 1, "pw", 4, 60)
	defer pool.Close()

	gA := virtualPreparedStmtName("SELECT 1", nil, "", false)
	gB := virtualPreparedStmtName("SELECT 2", nil, "", false)
	gC := virtualPreparedStmtName("SELECT 3", nil, "", false)

	lru := NewPreparedStmtLRU(2)
	lru.Add(gB) // B is LRU
	lru.Add(gA) // A is MRU

	b := &BackendConn{
		Conn:          backendGw,
		PreparedStmts: lru,
	}
	st := &clientSessionState{
		client:         clientGw,
		currentBackend: b,
		txStatus:       'I',
		clientStmts: map[string]PreparedDef{
			"sb": {ClientName: "sb", GlobalName: gB, Query: "SELECT 2"},
		},
	}

	var closedNames []string
	var describedNames []string
	var wg sync.WaitGroup
	wg.Add(1)
	go func() {
		defer wg.Done()
		var pending [][]byte
		for {
			mt, mb, err := ReadPGPacket(backendMock)
			if err != nil {
				return
			}
			switch mt {
			case 'C':
				off := 1
				closedNames = append(closedNames, ReadCStr(mb, &off))
				pending = append(pending, BuildPGMessage('3', nil))
			case 'D':
				off := 1
				describedNames = append(describedNames, ReadCStr(mb, &off))
				pending = append(pending, BuildPGMessage('t', []byte{0, 0}), BuildPGMessage('n', nil))
			case 'P':
				pending = append(pending, BuildPGMessage('1', nil))
			case 'S':
				for _, msg := range pending {
					_, _ = backendMock.Write(msg)
				}
				pending = pending[:0]
				_, _ = backendMock.Write(BuildReadyForQuery('I'))
			}
		}
	}()

	// Batch: Describe('S', "sb") + Parse("sc", "SELECT 3") + Sync
	// B is LRU at capacity 2, but Describe('S', "sb") must promote B so A is evicted instead of B!
	extBatch := []extMsg{
		{msgType: 'D', body: append([]byte{'S'}, appendCStr(nil, "sb")...)},
		{msgType: 'P', body: MakeParseBody("sc", "SELECT 3", nil)},
	}
	extBytes := 0
	clientDone := make(chan struct{})
	go func() {
		defer close(clientDone)
		for {
			mt, _, err := ReadPGPacket(clientMock)
			if err != nil || mt == 'Z' {
				return
			}
		}
	}()

	if !pool.handleExtendedBatch(st, 'S', nil, &extBatch, &extBytes) {
		t.Fatal("handleExtendedBatch failed")
	}
	for _, message := range extBatch[:cap(extBatch)] {
		if message.body != nil {
			t.Fatal("completed batch retained a frontend message payload")
		}
	}
	<-clientDone
	_ = clientGw.Close()
	_ = backendGw.Close()
	wg.Wait()

	if !b.PreparedStmts.Peek(gB) || !b.PreparedStmts.Peek(gC) || b.PreparedStmts.Peek(gA) {
		t.Fatalf("expected {B, C} in LRU after Describe('S', B)+Parse(C), got A=%v B=%v C=%v",
			b.PreparedStmts.Peek(gA), b.PreparedStmts.Peek(gB), b.PreparedStmts.Peek(gC))
	}
	if len(closedNames) != 1 || closedNames[0] != gA {
		t.Fatalf("expected A (%s) to be evicted, got closedNames=%v", gA, closedNames)
	}
}

func readGatewayProcVmRSSMiB() (float64, error) {
	data, err := os.ReadFile("/proc/self/status")
	if err != nil {
		return 0, err
	}
	for _, line := range strings.Split(string(data), "\n") {
		if strings.HasPrefix(line, "VmRSS:") {
			fields := strings.Fields(line)
			if len(fields) >= 2 {
				kb, err := strconv.ParseFloat(fields[1], 64)
				if err != nil {
					return 0, err
				}
				return kb / 1024.0, nil
			}
		}
	}
	return 0, fmt.Errorf("VmRSS not found in /proc/self/status")
}

func authPipeStartup(c net.Conn, user, db, password string) error {
	startup := BuildStartupMessage(map[string]string{
		"user":     user,
		"database": db,
	})
	if _, err := c.Write(startup); err != nil {
		return err
	}
	for {
		mt, body, err := ReadPGPacket(c)
		if err != nil {
			return err
		}
		switch mt {
		case 'R':
			if len(body) < 4 {
				return fmt.Errorf("short auth packet")
			}
			authType := binary.BigEndian.Uint32(body[:4])
			switch authType {
			case 0:
			case 3:
				pwMsg := BuildPasswordMessage(password)
				if _, err := c.Write(pwMsg); err != nil {
					return err
				}
			case 5:
				return fmt.Errorf("unexpected md5 auth in pipe test")
			default:
				return fmt.Errorf("unsupported auth type %d", authType)
			}
		case 'Z':
			return nil
		case 'E':
			return fmt.Errorf("pg error during startup: %v", readPGErrorFields(body))
		}
	}
}

func runPipeSimpleQuery(c net.Conn, sql string) error {
	pkt := BuildSimpleQuery(sql)
	if _, err := c.Write(pkt); err != nil {
		return err
	}
	for {
		mt, body, err := ReadPGPacket(c)
		if err != nil {
			return err
		}
		if mt == 'E' {
			return fmt.Errorf("pg error on query: %v", readPGErrorFields(body))
		}
		if mt == 'Z' {
			return nil
		}
	}
}

func TestP2_TenThousandConcurrentClients_RSSAndP99(t *testing.T) {
	const totalClients = 10008
	const numTenants = 8

	// Mock PG17 backend on TCP (at most 32 pooled sockets, well under container ulimit -n).
	pgLn, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen mock pg: %v", err)
	}
	defer pgLn.Close()
	pgPort := pgLn.Addr().(*net.TCPAddr).Port

	var pgWG sync.WaitGroup
	pgWG.Add(1)
	go func() {
		defer pgWG.Done()
		for {
			c, err := pgLn.Accept()
			if err != nil {
				return
			}
			pgWG.Add(1)
			go func(conn net.Conn) {
				defer pgWG.Done()
				defer conn.Close()
				if _, _, _, err := readStartupPacket(conn); err != nil {
					return
				}
				_, _ = conn.Write(BuildAuthOK())
				_, _ = conn.Write(BuildBackendKeyData(101, 202))
				_, _ = conn.Write(BuildReadyForQuery('I'))

				for {
					mt, body, err := ReadPGPacket(conn)
					if err != nil || mt == 'X' {
						return
					}
					if mt == 'Q' {
						sql := strings.TrimRight(string(body), "\x00")
						if strings.Contains(sql, "pg_sleep") {
							time.Sleep(15 * time.Millisecond)
						}
						_, _ = conn.Write(BuildPGMessage('C', append([]byte("SELECT 1"), 0)))
						_, _ = conn.Write(BuildReadyForQuery('I'))
					}
				}
			}(c)
		}
	}()

	cfg := DefaultConfig()
	cfg.PoolMode = true
	cfg.RequireTLS = false
	cfg.AuthMethod = "cleartext"
	cfg.PoolMaxBackends = 8
	cfg.MaxAggregateBackends = 32
	cfg.MaxClientConns = 16384
	cfg.MaxTenantClientConns = 4096
	cfg.MaxUserClientConns = 4096
	cfg.AuthTimeoutMS = 10000
	cfg.ClientIdleTimeoutMS = 0

	disc, err := NewTenantDiscovery(cfg)
	if err != nil {
		t.Fatalf("NewTenantDiscovery: %v", err)
	}
	disc.cacheMu.Lock()
	for i := 0; i < numTenants; i++ {
		tid := fmt.Sprintf("t_10k_%d", i)
		disc.cache[tid] = TenantRoute{
			TenantID:    tid,
			State:       "ACTIVE",
			Host:        "127.0.0.1",
			Port:        pgPort,
			AppPassword: "secret",
		}
	}
	disc.synced.Store(true)
	disc.cacheMu.Unlock()
	pools := NewPoolManager(cfg.PoolMaxBackends, 60)
	pools.SetAggregateMaxBackends(cfg.MaxAggregateBackends)
	metrics := NewMetricsRegistry(cfg.MaxClientConns, cfg.MaxTenantClientConns, cfg.MaxUserClientConns)
	creg := NewCancelRegistry()

	baseGoroutines := runtime.NumGoroutine()

	heldClients := make([]net.Conn, totalClients)
	var authedWG sync.WaitGroup
	var srvWG sync.WaitGroup
	var authErr atomic.Int64

	// Cap concurrent startup handshakes slightly to avoid CPU thrash under -race,
	// while keeping ALL 10,008 authenticated connections open simultaneously in heldClients.
	dialSem := make(chan struct{}, 256)

	for i := 0; i < totalClients; i++ {
		authedWG.Add(1)
		srvWG.Add(1)
		dialSem <- struct{}{}

		go func(idx int) {
			tid := fmt.Sprintf("t_10k_%d", idx%numTenants)
			cCli, cSrv := net.Pipe()

			go func() {
				defer srvWG.Done()
				if !metrics.TryAcquireGlobal() {
					_ = cSrv.Close()
					return
				}
				HandleClientConnection(cSrv, cfg, nil, disc, pools, metrics, creg)
			}()

			if err := authPipeStartup(cCli, tid, tid, "secret"); err != nil {
				authErr.Add(1)
				<-dialSem
				authedWG.Done()
				_ = cCli.Close()
				return
			}
			heldClients[idx] = cCli
			<-dialSem
			authedWG.Done()
		}(i)
	}

	closeHeld := func() {
		for _, c := range heldClients {
			if c != nil {
				_, _ = c.Write([]byte{'X', 0, 0, 0, 4})
				_ = c.Close()
			}
		}
	}

	authedWG.Wait()
	if got := authErr.Load(); got > 0 {
		closeHeld()
		srvWG.Wait()
		t.Fatalf("expected 0 auth errors across %d simultaneous clients, got %d", totalClients, got)
	}

	// Reclaim transient startup/auth allocations, then verify RSS < 180 MiB while all 10,008 authenticated connections are open simultaneously.
	runtime.GC()
	debug.FreeOSMemory()
	rssMiB, rssErr := readGatewayProcVmRSSMiB()
	if rssErr != nil {
		t.Logf("readGatewayProcVmRSSMiB error: %v", rssErr)
	} else {
		t.Logf("10k simultaneous clients open: VmRSS=%.2f MiB (race=%v)", rssMiB, raceEnabled)
		if !raceEnabled && rssMiB >= 180.0 {
			closeHeld()
			srvWG.Wait()
			t.Fatalf("VmRSS %.2f MiB exceeded 180 MiB limit with %d simultaneous clients", rssMiB, totalClients)
		}
	}

	// Saturation p99 check while 10,008 clients are held open:
	// noisy tenant t_10k_0 saturates PoolMaxBackends=8 while healthy tenants t_10k_1..7 query concurrently.
	stopSat := make(chan struct{})
	var satWG sync.WaitGroup
	for i := 0; i < 16; i++ {
		satWG.Add(1)
		go func() {
			defer satWG.Done()
			cCli, cSrv := net.Pipe()
			srvWG.Add(1)
			go func() {
				defer srvWG.Done()
				if !metrics.TryAcquireGlobal() {
					_ = cSrv.Close()
					return
				}
				HandleClientConnection(cSrv, cfg, nil, disc, pools, metrics, creg)
			}()
			defer cCli.Close()
			if err := authPipeStartup(cCli, "t_10k_0", "t_10k_0", "secret"); err != nil {
				return
			}
			for {
				select {
				case <-stopSat:
					_, _ = cCli.Write([]byte{'X', 0, 0, 0, 4})
					return
				default:
				}
				if err := runPipeSimpleQuery(cCli, "SELECT pg_sleep(0.015)"); err != nil {
					return
				}
			}
		}()
	}

	var latMu sync.Mutex
	latencies := make([]time.Duration, 0, 140)
	var healthyErr atomic.Int64
	var healthyWG sync.WaitGroup
	for i := 0; i < 14; i++ {
		healthyWG.Add(1)
		go func(w int) {
			defer healthyWG.Done()
			tid := fmt.Sprintf("t_10k_%d", 1+(w%(numTenants-1)))
			cCli, cSrv := net.Pipe()
			srvWG.Add(1)
			go func() {
				defer srvWG.Done()
				if !metrics.TryAcquireGlobal() {
					_ = cSrv.Close()
					return
				}
				HandleClientConnection(cSrv, cfg, nil, disc, pools, metrics, creg)
			}()
			defer cCli.Close()
			if err := authPipeStartup(cCli, tid, tid, "secret"); err != nil {
				healthyErr.Add(1)
				return
			}
			for q := 0; q < 10; q++ {
				qStart := time.Now()
				if err := runPipeSimpleQuery(cCli, "SELECT 1"); err != nil {
					healthyErr.Add(1)
					return
				}
				d := time.Since(qStart)
				latMu.Lock()
				latencies = append(latencies, d)
				latMu.Unlock()
			}
			_, _ = cCli.Write([]byte{'X', 0, 0, 0, 4})
		}(i)
	}
	healthyWG.Wait()
	close(stopSat)
	satWG.Wait()

	if healthyErr.Load() > 0 || len(latencies) == 0 {
		closeHeld()
		srvWG.Wait()
		t.Fatalf("healthy queries under saturation failed: err=%d samples=%d", healthyErr.Load(), len(latencies))
	}
	slices.Sort(latencies)
	p99 := latencies[int(float64(len(latencies)-1)*0.99)]
	maxP99 := 500 * time.Millisecond
	if raceEnabled {
		maxP99 = 2 * time.Second
	}
	t.Logf("10k simultaneous clients saturation p99=%v (limit=%v, samples=%d)", p99, maxP99, len(latencies))
	if p99 > maxP99 {
		closeHeld()
		srvWG.Wait()
		t.Fatalf("healthy tenant p99 checkout latency under saturation too high: %v > %v", p99, maxP99)
	}

	// Teardown all 10,008 connections and verify zero goroutine leaks.
	closeHeld()
	srvWG.Wait()
	pools.CloseAll()
	_ = pgLn.Close()
	pgWG.Wait()

	deadline := time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) {
		runtime.GC()
		if runtime.NumGoroutine() <= baseGoroutines+20 {
			break
		}
		time.Sleep(50 * time.Millisecond)
	}
	afterGoroutines := runtime.NumGoroutine()
	t.Logf("10k teardown goroutines before=%d after=%d", baseGoroutines, afterGoroutines)
	if afterGoroutines > baseGoroutines+25 {
		t.Fatalf("goroutine leak detected after 10k teardown: before=%d after=%d", baseGoroutines, afterGoroutines)
	}
}

func TestP2_ReadEngineSimpleQueryCancelRequest_NoPrimaryFallback(t *testing.T) {
	var pgQueryCount atomic.Int32
	pgLn, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen pg: %v", err)
	}
	defer pgLn.Close()
	go func() {
		for {
			c, err := pgLn.Accept()
			if err != nil {
				return
			}
			go func(conn net.Conn) {
				defer conn.Close()
				_, _ = ReadStartupPacketForTest(conn)
				_, _ = conn.Write(BuildAuthOK())
				_, _ = conn.Write(BuildBackendKeyData(1111, 2222))
				_, _ = conn.Write(BuildReadyForQuery('I'))
				for {
					mt, _, rerr := ReadPGPacket(conn)
					if rerr != nil || mt == 'X' {
						return
					}
					if mt == 'Q' {
						pgQueryCount.Add(1)
						_, _ = conn.Write(BuildPGMessage('C', appendCStr(nil, "SELECT 1")))
						_, _ = conn.Write(BuildReadyForQuery('I'))
					}
				}
			}(c)
		}
	}()

	const rePID uint32 = 9001
	const reSecret uint32 = 4242
	var reCancelCount atomic.Int32
	queryStarted := make(chan struct{}, 1)
	var cancelMu sync.Mutex
	cancelCh := make(chan struct{})
	cancelClosed := false
	triggerCancel := func() {
		cancelMu.Lock()
		if !cancelClosed {
			close(cancelCh)
			cancelClosed = true
		}
		cancelMu.Unlock()
	}

	reLn, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen re: %v", err)
	}
	defer reLn.Close()
	go func() {
		for {
			c, err := reLn.Accept()
			if err != nil {
				return
			}
			go func(conn net.Conn) {
				defer conn.Close()
				isCancel, pid, secret, _ := readStartupPacket(conn)
				if isCancel {
					if pid == rePID && secret == reSecret {
						reCancelCount.Add(1)
						triggerCancel()
					}
					return
				}
				_, _ = conn.Write(BuildAuthOK())
				_, _ = conn.Write(BuildBackendKeyData(rePID, reSecret))
				_, _ = conn.Write(BuildReadyForQuery('I'))
				for {
					mt, body, rerr := ReadPGPacket(conn)
					if rerr != nil || mt == 'X' {
						return
					}
					if mt != 'Q' {
						continue
					}
					off := 0
					q := ReadCStr(body, &off)
					if strings.HasPrefix(strings.ToUpper(strings.TrimSpace(q)), "SET ") || strings.TrimSpace(q) == "" {
						_, _ = conn.Write(BuildPGMessage('C', appendCStr(nil, "SET")))
						_, _ = conn.Write(BuildReadyForQuery('I'))
						continue
					}
					if strings.Contains(q, "pg_last_wal_replay_lsn") {
						var row []byte
						row = binary.BigEndian.AppendUint16(row, 1)
						lsn := "0/1000000"
						row = binary.BigEndian.AppendUint32(row, uint32(len(lsn)))
						row = append(row, lsn...)
						_, _ = conn.Write(BuildPGMessage('D', row))
						_, _ = conn.Write(BuildPGMessage('C', appendCStr(nil, "SELECT 1")))
						_, _ = conn.Write(BuildReadyForQuery('I'))
						continue
					}
					if strings.Contains(q, "slow") {
						select {
						case queryStarted <- struct{}{}:
						default:
						}
						select {
						case <-cancelCh:
							_, _ = conn.Write(BuildErrorResponse("ERROR", "57014", "canceling statement due to user request"))
							_, _ = conn.Write(BuildReadyForQuery('I'))
						case <-time.After(5 * time.Second):
							_, _ = conn.Write(BuildPGMessage('C', appendCStr(nil, "SELECT 1")))
							_, _ = conn.Write(BuildReadyForQuery('I'))
						}
						continue
					}
					_, _ = conn.Write(BuildPGMessage('C', appendCStr(nil, "SELECT 1")))
					_, _ = conn.Write(BuildReadyForQuery('I'))
				}
			}(c)
		}
	}()

	pgPort := pgLn.Addr().(*net.TCPAddr).Port
	rePort := reLn.Addr().(*net.TCPAddr).Port
	pool := NewTenantPool("t_re_simple_cancel", "127.0.0.1", "", pgPort, "pw", 4, 60)
	pool.SetAuthMethod("cleartext")
	pool.SetReadEngineEndpoint("127.0.0.1", "", rePort)
	defer pool.Close()

	cancelReg := NewCancelRegistry()
	metrics := NewMetricsRegistry(100, 100, 100)
	srv, cli := net.Pipe()
	defer cli.Close()
	go pool.ServeClient(srv, "t_re_simple_cancel", "pw", nil, metrics, cancelReg, 0)

	// Cleartext auth and capture gwPID/gwSecret from BackendKeyData.
	_, _, _ = ReadPGPacket(cli)
	_, _ = cli.Write(BuildPasswordMessage("pw"))
	var gwPID, gwSecret uint32
	for {
		mt, body, err := ReadPGPacket(cli)
		if err != nil {
			t.Fatalf("auth read: %v", err)
		}
		if mt == 'K' && len(body) >= 8 {
			gwPID = binary.BigEndian.Uint32(body[0:4])
			gwSecret = binary.BigEndian.Uint32(body[4:8])
		}
		if mt == 'Z' {
			break
		}
	}
	if gwPID == 0 {
		t.Fatal("expected non-zero BackendKeyData gwPID")
	}

	// Send slow read query routed to ReadEngine.
	if _, err := cli.Write(BuildSimpleQuery("SELECT /* slow */ 1")); err != nil {
		t.Fatalf("write slow query: %v", err)
	}
	select {
	case <-queryStarted:
	case <-time.After(3 * time.Second):
		t.Fatal("timed out waiting for ReadEngine to receive simple slow query")
	}

	// Dispatch CancelRequest via CancelRegistry.
	cancelReg.CancelSession(gwPID, gwSecret)
	target, ok := cancelReg.Lookup(gwPID, gwSecret)
	if !ok {
		t.Fatal("expected ReadEngine CancelTarget to be registered in CancelRegistry")
	}
	if target.IsPGBackend {
		t.Fatal("expected ReadEngine CancelTarget to have IsPGBackend=false")
	}
	sendBackendCancel(target.Host, target.SockDir, target.Port, target.BackendPID, target.BackendSecret, target.TLS)

	// Expect 57014 ErrorResponse + ReadyForQuery('I') from ReadEngine.
	var saw57014, sawReady bool
	for !sawReady {
		mt, body, err := ReadPGPacket(cli)
		if err != nil {
			t.Fatalf("read cancel response: %v", err)
		}
		switch mt {
		case 'E':
			if isQueryCanceledError(body) {
				saw57014 = true
			} else {
				t.Fatalf("expected 57014 error, got %v", readPGErrorFields(body))
			}
		case 'Z':
			if len(body) == 0 || body[0] != 'I' {
				t.Fatalf("expected ReadyForQuery('I'), got %q", body)
			}
			sawReady = true
		}
	}
	if !saw57014 {
		t.Fatal("expected SQLSTATE 57014 ErrorResponse")
	}
	if got := reCancelCount.Load(); got != 1 {
		t.Fatalf("expected ReadEngine CancelRequest count=1, got %d", got)
	}
	if got := pgQueryCount.Load(); got != 0 {
		t.Fatalf("expected zero PG17 primary fallback queries, got %d", got)
	}
	if got := metrics.readEngineFallback.Load(); got != 0 {
		t.Fatalf("expected zero readEngineFallback metric, got %d", got)
	}

	// Session must survive and execute follow-up query cleanly.
	if err := runPipeSimpleQuery(cli, "SELECT 1"); err != nil {
		t.Fatalf("follow-up query after ReadEngine simple CancelRequest failed: %v", err)
	}
	if got := pgQueryCount.Load(); got != 0 {
		t.Fatalf("expected follow-up read query to stay on ReadEngine, got pgQueryCount=%d", got)
	}
}

func TestP2_ReadEngineExtendedQueryCancelRequest_NoPrimaryFallback(t *testing.T) {
	var pgQueryCount atomic.Int32
	pgLn, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen pg: %v", err)
	}
	defer pgLn.Close()
	go func() {
		for {
			c, err := pgLn.Accept()
			if err != nil {
				return
			}
			go func(conn net.Conn) {
				defer conn.Close()
				_, _ = ReadStartupPacketForTest(conn)
				_, _ = conn.Write(BuildAuthOK())
				_, _ = conn.Write(BuildBackendKeyData(1112, 2223))
				_, _ = conn.Write(BuildReadyForQuery('I'))
				for {
					mt, _, rerr := ReadPGPacket(conn)
					if rerr != nil || mt == 'X' {
						return
					}
					if mt == 'S' {
						pgQueryCount.Add(1)
						_, _ = conn.Write(BuildPGMessage('1', nil))
						_, _ = conn.Write(BuildPGMessage('2', nil))
						_, _ = conn.Write(BuildPGMessage('C', appendCStr(nil, "SELECT 1")))
						_, _ = conn.Write(BuildReadyForQuery('I'))
					}
				}
			}(c)
		}
	}()

	const rePID uint32 = 9002
	const reSecret uint32 = 5353
	var reCancelCount atomic.Int32
	queryStarted := make(chan struct{}, 1)
	var cancelMu sync.Mutex
	cancelCh := make(chan struct{})
	cancelClosed := false
	triggerCancel := func() {
		cancelMu.Lock()
		if !cancelClosed {
			close(cancelCh)
			cancelClosed = true
		}
		cancelMu.Unlock()
	}

	reLn, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen re: %v", err)
	}
	defer reLn.Close()
	go func() {
		for {
			c, err := reLn.Accept()
			if err != nil {
				return
			}
			go func(conn net.Conn) {
				defer conn.Close()
				isCancel, pid, secret, _ := readStartupPacket(conn)
				if isCancel {
					if pid == rePID && secret == reSecret {
						reCancelCount.Add(1)
						triggerCancel()
					}
					return
				}
				_, _ = conn.Write(BuildAuthOK())
				_, _ = conn.Write(BuildBackendKeyData(rePID, reSecret))
				_, _ = conn.Write(BuildReadyForQuery('I'))
				var slowExec bool
				for {
					mt, body, rerr := ReadPGPacket(conn)
					if rerr != nil || mt == 'X' {
						return
					}
					switch mt {
					case 'Q':
						off := 0
						q := ReadCStr(body, &off)
						if strings.Contains(q, "pg_last_wal_replay_lsn") {
							var row []byte
							row = binary.BigEndian.AppendUint16(row, 1)
							lsn := "0/1000000"
							row = binary.BigEndian.AppendUint32(row, uint32(len(lsn)))
							row = append(row, lsn...)
							_, _ = conn.Write(BuildPGMessage('D', row))
						}
						_, _ = conn.Write(BuildPGMessage('C', appendCStr(nil, "SELECT 1")))
						_, _ = conn.Write(BuildReadyForQuery('I'))
					case 'P':
						off := 0
						_ = ReadCStr(body, &off)
						q := ReadCStr(body, &off)
						if strings.Contains(q, "slow") {
							slowExec = true
						}
						_, _ = conn.Write(BuildPGMessage('1', nil))
					case 'B':
						_, _ = conn.Write(BuildPGMessage('2', nil))
					case 'E':
						if slowExec {
							select {
							case queryStarted <- struct{}{}:
							default:
							}
							select {
							case <-cancelCh:
								_, _ = conn.Write(BuildErrorResponse("ERROR", "57014", "canceling statement due to user request"))
							case <-time.After(5 * time.Second):
								_, _ = conn.Write(BuildPGMessage('C', appendCStr(nil, "SELECT 1")))
							}
							slowExec = false
						} else {
							_, _ = conn.Write(BuildPGMessage('C', appendCStr(nil, "SELECT 1")))
						}
					case 'S':
						_, _ = conn.Write(BuildReadyForQuery('I'))
					}
				}
			}(c)
		}
	}()

	pgPort := pgLn.Addr().(*net.TCPAddr).Port
	rePort := reLn.Addr().(*net.TCPAddr).Port
	pool := NewTenantPool("t_re_ext_cancel", "127.0.0.1", "", pgPort, "pw", 4, 60)
	pool.SetAuthMethod("cleartext")
	pool.SetReadEngineEndpoint("127.0.0.1", "", rePort)
	defer pool.Close()

	cancelReg := NewCancelRegistry()
	metrics := NewMetricsRegistry(100, 100, 100)
	srv, cli := net.Pipe()
	defer cli.Close()
	go pool.ServeClient(srv, "t_re_ext_cancel", "pw", nil, metrics, cancelReg, 0)

	// Cleartext auth and capture gwPID/gwSecret from BackendKeyData.
	_, _, _ = ReadPGPacket(cli)
	_, _ = cli.Write(BuildPasswordMessage("pw"))
	var gwPID, gwSecret uint32
	for {
		mt, body, err := ReadPGPacket(cli)
		if err != nil {
			t.Fatalf("auth read: %v", err)
		}
		if mt == 'K' && len(body) >= 8 {
			gwPID = binary.BigEndian.Uint32(body[0:4])
			gwSecret = binary.BigEndian.Uint32(body[4:8])
		}
		if mt == 'Z' {
			break
		}
	}
	if gwPID == 0 {
		t.Fatal("expected non-zero BackendKeyData gwPID")
	}

	buildBind := func(portal, stmt string) []byte {
		var b []byte
		b = appendCStr(b, portal)
		b = appendCStr(b, stmt)
		b = binary.BigEndian.AppendUint16(b, 0)
		b = binary.BigEndian.AppendUint16(b, 0)
		b = binary.BigEndian.AppendUint16(b, 0)
		return BuildPGMessage('B', b)
	}
	buildExecute := func(portal string) []byte {
		var b []byte
		b = appendCStr(b, portal)
		b = binary.BigEndian.AppendUint32(b, 0)
		return BuildPGMessage('E', b)
	}

	// Send extended query batch routed to ReadEngine.
	var batch []byte
	batch = append(batch, BuildParseMessage("s1", "SELECT /* slow */ 1", nil)...)
	batch = append(batch, buildBind("", "s1")...)
	batch = append(batch, buildExecute("")...)
	batch = append(batch, BuildSyncMessage()...)
	if _, err := cli.Write(batch); err != nil {
		t.Fatalf("write extended batch: %v", err)
	}

	select {
	case <-queryStarted:
	case <-time.After(3 * time.Second):
		t.Fatal("timed out waiting for ReadEngine to receive extended slow query")
	}

	// Dispatch CancelRequest via CancelRegistry.
	cancelReg.CancelSession(gwPID, gwSecret)
	target, ok := cancelReg.Lookup(gwPID, gwSecret)
	if !ok {
		t.Fatal("expected ReadEngine CancelTarget to be registered during extended query")
	}
	if target.IsPGBackend {
		t.Fatal("expected ReadEngine CancelTarget to have IsPGBackend=false")
	}
	sendBackendCancel(target.Host, target.SockDir, target.Port, target.BackendPID, target.BackendSecret, target.TLS)

	// Expect 57014 ErrorResponse + ReadyForQuery('I') from ReadEngine.
	var saw57014, sawReady bool
	for !sawReady {
		mt, body, err := ReadPGPacket(cli)
		if err != nil {
			t.Fatalf("read extended cancel response: %v", err)
		}
		switch mt {
		case 'E':
			if isQueryCanceledError(body) {
				saw57014 = true
			} else {
				t.Fatalf("expected 57014 error, got %v", readPGErrorFields(body))
			}
		case 'Z':
			if len(body) == 0 || body[0] != 'I' {
				t.Fatalf("expected ReadyForQuery('I'), got %q", body)
			}
			sawReady = true
		}
	}
	if !saw57014 {
		t.Fatal("expected SQLSTATE 57014 ErrorResponse for extended query")
	}
	if got := reCancelCount.Load(); got != 1 {
		t.Fatalf("expected ReadEngine CancelRequest count=1, got %d", got)
	}
	if got := pgQueryCount.Load(); got != 0 {
		t.Fatalf("expected zero PG17 primary fallback queries, got %d", got)
	}
	if got := metrics.readEngineFallback.Load(); got != 0 {
		t.Fatalf("expected zero readEngineFallback metric, got %d", got)
	}

	// Session must survive and execute follow-up extended query cleanly.
	var follow []byte
	follow = append(follow, BuildParseMessage("s2", "SELECT 1", nil)...)
	follow = append(follow, buildBind("", "s2")...)
	follow = append(follow, buildExecute("")...)
	follow = append(follow, BuildSyncMessage()...)
	if _, err := cli.Write(follow); err != nil {
		t.Fatalf("write follow-up extended batch: %v", err)
	}
	var sawCmd, sawFollowReady bool
	for !sawFollowReady {
		mt, body, err := ReadPGPacket(cli)
		if err != nil {
			t.Fatalf("read follow-up extended response: %v", err)
		}
		switch mt {
		case 'E':
			t.Fatalf("unexpected error on follow-up extended query: %v", readPGErrorFields(body))
		case 'C':
			sawCmd = true
		case 'Z':
			if len(body) == 0 || body[0] != 'I' {
				t.Fatalf("expected ReadyForQuery('I') on follow-up, got %q", body)
			}
			sawFollowReady = true
		}
	}
	if !sawCmd {
		t.Fatal("expected CommandComplete on follow-up extended query")
	}
	if got := pgQueryCount.Load(); got != 0 {
		t.Fatalf("expected follow-up extended read query to stay on ReadEngine, got pgQueryCount=%d", got)
	}
}

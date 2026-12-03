package production_e2e_test

import (
	"bufio"
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/hmac"
	"crypto/pbkdf2"
	"crypto/rand"
	"crypto/sha256"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/base64"
	"encoding/binary"
	"encoding/pem"
	"errors"
	"fmt"
	"io"
	"math/big"
	"net"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/Mahadi-rsio/air/internal/gateway"
	"github.com/Mahadi-rsio/air/internal/pb"
	"github.com/Mahadi-rsio/air/internal/readadapter"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
)

const (
	pgProtocolV3      uint32 = 196608 // 3 << 16
	pgSSLRequestCode  uint32 = 80877103
	pgCancelRequest   uint32 = 80877102
	pgGSSENCRequest   uint32 = 80877104
)

// generateTestCert creates an ephemeral self-signed ECDSA P-256 certificate in t.TempDir()
// supporting SNI (*.air.local, tenant_a.air.local, tenant_b.air.local, 127.0.0.1, plus dnsNames).
func generateTestCert(t *testing.T, dnsNames ...string) (certPath, keyPath string, tlsCert tls.Certificate, caPool *x509.CertPool) {
	t.Helper()

	priv, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatalf("generate ECDSA key: %v", err)
	}

	serialLimit := new(big.Int).Lsh(big.NewInt(1), 128)
	serial, err := rand.Int(rand.Reader, serialLimit)
	if err != nil {
		t.Fatalf("generate serial: %v", err)
	}

	names := []string{"*.air.local", "tenant_a.air.local", "tenant_b.air.local", "localhost"}
	seen := make(map[string]struct{}, len(names)+len(dnsNames))
	for _, n := range names {
		seen[n] = struct{}{}
	}
	for _, n := range dnsNames {
		if n != "" {
			if _, ok := seen[n]; !ok {
				names = append(names, n)
				seen[n] = struct{}{}
			}
		}
	}

	now := time.Now()
	tmpl := &x509.Certificate{
		SerialNumber: serial,
		Subject:      pkix.Name{CommonName: "*.air.local"},
		NotBefore:    now.Add(-1 * time.Hour),
		NotAfter:     now.Add(24 * time.Hour),
		KeyUsage:     x509.KeyUsageKeyEncipherment | x509.KeyUsageDigitalSignature | x509.KeyUsageCertSign,
		ExtKeyUsage:  []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth, x509.ExtKeyUsageClientAuth},
		DNSNames:     names,
		IPAddresses:  []net.IP{net.ParseIP("127.0.0.1")},
		IsCA:         true,
		BasicConstraintsValid: true,
	}

	der, err := x509.CreateCertificate(rand.Reader, tmpl, tmpl, &priv.PublicKey, priv)
	if err != nil {
		t.Fatalf("create certificate: %v", err)
	}

	certPEM := pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: der})
	keyDER, err := x509.MarshalECPrivateKey(priv)
	if err != nil {
		t.Fatalf("marshal EC key: %v", err)
	}
	keyPEM := pem.EncodeToMemory(&pem.Block{Type: "EC PRIVATE KEY", Bytes: keyDER})

	dir := t.TempDir()
	certPath = filepath.Join(dir, "cert.pem")
	keyPath = filepath.Join(dir, "key.pem")
	if err := os.WriteFile(certPath, certPEM, 0o600); err != nil {
		t.Fatalf("write cert: %v", err)
	}
	if err := os.WriteFile(keyPath, keyPEM, 0o600); err != nil {
		t.Fatalf("write key: %v", err)
	}

	tlsCert, err = tls.X509KeyPair(certPEM, keyPEM)
	if err != nil {
		t.Fatalf("load X509KeyPair: %v", err)
	}
	caPool = x509.NewCertPool()
	if !caPool.AppendCertsFromPEM(certPEM) {
		t.Fatalf("append cert to pool failed")
	}
	return certPath, keyPath, tlsCert, caPool
}

// mockControlPlane implements pb.AirDBControlServer for opaque-box E2E tests.
type mockControlPlane struct {
	pb.UnimplementedAirDBControlServer

	mu        sync.RWMutex
	tenants   map[string]*pb.TenantRouteResponse
	wakeCount atomic.Int64
	wakeDelay time.Duration
	touchCount atomic.Int64

	grpcSrv *grpc.Server
	ln      net.Listener
	addr    string
}

func newMockControlPlane(t *testing.T) *mockControlPlane {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen mockControlPlane: %v", err)
	}
	srv := grpc.NewServer()
	mc := &mockControlPlane{
		tenants: make(map[string]*pb.TenantRouteResponse),
		grpcSrv: srv,
		ln:      ln,
		addr:    ln.Addr().String(),
	}
	pb.RegisterAirDBControlServer(srv, mc)
	go func() {
		_ = srv.Serve(ln)
	}()
	return mc
}

func (m *mockControlPlane) Close() {
	if m.grpcSrv != nil {
		m.grpcSrv.Stop()
	}
	if m.ln != nil {
		_ = m.ln.Close()
	}
}

func (m *mockControlPlane) Addr() string {
	return m.addr
}

func (m *mockControlPlane) SetTenant(resp *pb.TenantRouteResponse) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.tenants[resp.TenantId] = resp
}

func (m *mockControlPlane) GetTenantRoute(ctx context.Context, req *pb.TenantRequest) (*pb.TenantRouteResponse, error) {
	m.mu.RLock()
	resp, ok := m.tenants[req.TenantId]
	var cloned *pb.TenantRouteResponse
	if ok && resp != nil {
		cloned = proto.Clone(resp).(*pb.TenantRouteResponse)
	}
	m.mu.RUnlock()
	if !ok {
		return nil, status.Errorf(codes.NotFound, "tenant %q not found", req.TenantId)
	}
	return cloned, nil
}

func (m *mockControlPlane) WakeTenant(ctx context.Context, req *pb.TenantRequest) (*pb.TenantRouteResponse, error) {
	m.wakeCount.Add(1)
	if m.wakeDelay > 0 {
		select {
		case <-time.After(m.wakeDelay):
		case <-ctx.Done():
			return nil, status.Error(codes.DeadlineExceeded, "wake cancelled")
		}
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	resp, ok := m.tenants[req.TenantId]
	if !ok {
		return nil, status.Errorf(codes.NotFound, "tenant %q not found", req.TenantId)
	}
	active := proto.Clone(resp).(*pb.TenantRouteResponse)
	active.State = "ACTIVE"
	m.tenants[req.TenantId] = active
	return proto.Clone(active).(*pb.TenantRouteResponse), nil
}

func (m *mockControlPlane) TouchActivity(ctx context.Context, req *pb.TenantRequest) (*pb.Empty, error) {
	m.touchCount.Add(1)
	return &pb.Empty{}, nil
}

func (m *mockControlPlane) BatchTouchActivity(ctx context.Context, req *pb.BatchTouchActivityRequest) (*pb.Empty, error) {
	m.touchCount.Add(int64(len(req.TenantIds)))
	return &pb.Empty{}, nil
}

func (m *mockControlPlane) ListDatabases(ctx context.Context, req *pb.ListDatabasesRequest) (*pb.ListDatabasesResponse, error) {
	m.mu.RLock()
	defer m.mu.RUnlock()
	out := make([]*pb.DatabaseInfo, 0, len(m.tenants))
	for _, tr := range m.tenants {
		out = append(out, &pb.DatabaseInfo{
			TenantId:   tr.TenantId,
			State:      tr.State,
			DirectPort: tr.Port,
		})
	}
	return &pb.ListDatabasesResponse{Databases: out}, nil
}

func (m *mockControlPlane) WatchTenantChanges(req *pb.WatchTenantsRequest, stream grpc.ServerStreamingServer[pb.TenantChangeEvent]) error {
	<-stream.Context().Done()
	return nil
}

// mockPG17Server is a lightweight in-process PG v3 wire server for E2E tests.
type mockPG17Server struct {
	ln        net.Listener
	addr      string
	port      int
	TLSConfig *tls.Config
	AuthMode  string // "trust", "cleartext", "scram-sha-256"
	Password  string

	lsn atomic.Uint64

	mu            sync.Mutex
	executedSQL   []string
	parseCalls    []string
	bindCalls     int
	executeCalls  int
	closeCalls    int
	activeQueries map[uint64]context.CancelFunc
	conns         map[net.Conn]struct{}
	nextPID       atomic.Uint32

	OnSimpleQuery func(ctx context.Context, sql string) (handled bool, errSQLSTATE, errMsg string)
	OnDisconnect  func(sql string) bool

	closed atomic.Bool
	wg     sync.WaitGroup
}

func newMockPG17Server(t *testing.T, authMode, password string, tlsCfg *tls.Config) *mockPG17Server {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen mockPG17Server: %v", err)
	}
	s := &mockPG17Server{
		ln:            ln,
		addr:          ln.Addr().String(),
		port:          ln.Addr().(*net.TCPAddr).Port,
		TLSConfig:     tlsCfg,
		AuthMode:      authMode,
		Password:      password,
		activeQueries: make(map[uint64]context.CancelFunc),
		conns:         make(map[net.Conn]struct{}),
	}
	s.lsn.Store(0x01000000)
	s.nextPID.Store(1000)
	s.wg.Add(1)
	go s.acceptLoop()
	return s
}

func (s *mockPG17Server) Port() int    { return s.port }
func (s *mockPG17Server) Addr() string { return s.addr }
func (s *mockPG17Server) LSN() uint64  { return s.lsn.Load() }
func (s *mockPG17Server) SetLSN(v uint64) {
	s.lsn.Store(v)
}

func (s *mockPG17Server) ExecutedSQL() []string {
	s.mu.Lock()
	defer s.mu.Unlock()
	out := make([]string, len(s.executedSQL))
	copy(out, s.executedSQL)
	return out
}

func (s *mockPG17Server) Counts() (parses, binds, executes, closes int) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return len(s.parseCalls), s.bindCalls, s.executeCalls, s.closeCalls
}

func (s *mockPG17Server) Close() {
	if s.closed.Swap(true) {
		return
	}
	_ = s.ln.Close()
	s.mu.Lock()
	for c := range s.conns {
		_ = c.Close()
	}
	s.mu.Unlock()
	s.wg.Wait()
}

func (s *mockPG17Server) acceptLoop() {
	defer s.wg.Done()
	for {
		c, err := s.ln.Accept()
		if err != nil {
			return
		}
		s.mu.Lock()
		s.conns[c] = struct{}{}
		s.mu.Unlock()
		s.wg.Add(1)
		go func(conn net.Conn) {
			defer s.wg.Done()
			defer func() {
				s.mu.Lock()
				delete(s.conns, conn)
				s.mu.Unlock()
				_ = conn.Close()
			}()
			s.serveConn(conn)
		}(c)
	}
}

func (s *mockPG17Server) serveConn(conn net.Conn) {
	var hdr [8]byte
	if _, err := io.ReadFull(conn, hdr[:]); err != nil {
		return
	}
	mlen := binary.BigEndian.Uint32(hdr[0:4])
	code := binary.BigEndian.Uint32(hdr[4:8])

	for i := 0; i < 2; i++ {
		if mlen == 8 && code == pgGSSENCRequest {
			if _, err := conn.Write([]byte{'N'}); err != nil {
				return
			}
		} else if mlen == 8 && code == pgSSLRequestCode {
			if s.TLSConfig != nil {
				if _, err := conn.Write([]byte{'S'}); err != nil {
					return
				}
				tlsConn := tls.Server(conn, s.TLSConfig)
				if err := tlsConn.Handshake(); err != nil {
					return
				}
				conn = tlsConn
			} else {
				if _, err := conn.Write([]byte{'N'}); err != nil {
					return
				}
			}
		} else {
			break
		}
		if _, err := io.ReadFull(conn, hdr[:]); err != nil {
			return
		}
		mlen = binary.BigEndian.Uint32(hdr[0:4])
		code = binary.BigEndian.Uint32(hdr[4:8])
	}

	if mlen == 16 && code == pgCancelRequest {
		var cancelBody [8]byte
		if _, err := io.ReadFull(conn, cancelBody[:]); err != nil {
			return
		}
		pid := binary.BigEndian.Uint32(cancelBody[0:4])
		secret := binary.BigEndian.Uint32(cancelBody[4:8])
		key := (uint64(pid) << 32) | uint64(secret)
		s.mu.Lock()
		cancelFn := s.activeQueries[key]
		s.mu.Unlock()
		if cancelFn != nil {
			cancelFn()
		}
		return
	}

	if code != pgProtocolV3 || mlen < 8 || mlen > 65536 {
		return
	}
	body := make([]byte, mlen-8)
	if len(body) > 0 {
		if _, err := io.ReadFull(conn, body); err != nil {
			return
		}
	}

	if !s.authenticate(conn) {
		return
	}

	pid := s.nextPID.Add(1)
	secret := pid ^ 0xA5A55A5A
	key := (uint64(pid) << 32) | uint64(secret)

	_, _ = conn.Write(buildPGMsg('R', be32Bytes(0)))
	_, _ = conn.Write(buildPGParamStatus("server_version", "17.0"))
	_, _ = conn.Write(buildPGParamStatus("client_encoding", "UTF8"))
	_, _ = conn.Write(buildPGBackendKeyData(pid, secret))
	_, _ = conn.Write(buildPGReady('I'))

	txStatus := byte('I')
	stmts := make(map[string]string)
	stmtParams := make(map[string][]uint32)
	portals := make(map[string]string)
	gucs := make(map[string]string)
	pendingGUCs := make(map[string]string)
	var pipeBuf []byte

	flushPipe := func() error {
		if len(pipeBuf) == 0 {
			return nil
		}
		_, err := conn.Write(pipeBuf)
		pipeBuf = pipeBuf[:0]
		return err
	}

	for {
		mtype, mbody, err := readPGMsg(conn)
		if err != nil || mtype == 'X' {
			return
		}
		switch mtype {
		case 'Q':
			sql := readCStr(mbody)
			s.mu.Lock()
			s.executedSQL = append(s.executedSQL, sql)
			s.mu.Unlock()

			if s.OnDisconnect != nil && s.OnDisconnect(sql) {
				return
			}

			qCtx, qCancel := context.WithCancel(context.Background())
			s.mu.Lock()
			s.activeQueries[key] = qCancel
			s.mu.Unlock()

			resp, newTx := s.handleSimpleQuery(qCtx, sql, txStatus, gucs, pendingGUCs)
			txStatus = newTx

			s.mu.Lock()
			delete(s.activeQueries, key)
			s.mu.Unlock()
			qCancel()

			if _, err := conn.Write(resp); err != nil {
				return
			}
		case 'P':
			stmtName, off := readCStrOff(mbody, 0)
			query, off := readCStrOff(mbody, off)
			var paramOIDs []uint32
			if off+2 <= len(mbody) {
				nParams := int(binary.BigEndian.Uint16(mbody[off : off+2]))
				off += 2
				for i := 0; i < nParams && off+4 <= len(mbody); i++ {
					paramOIDs = append(paramOIDs, binary.BigEndian.Uint32(mbody[off:off+4]))
					off += 4
				}
			}
			// Infer $1..$N if client sent 0 param OIDs
			if len(paramOIDs) == 0 {
				maxParam := 0
				for i := 0; i+1 < len(query); i++ {
					if query[i] == '$' && query[i+1] >= '1' && query[i+1] <= '9' {
						n := int(query[i+1] - '0')
						if n > maxParam {
							maxParam = n
						}
					}
				}
				for i := 0; i < maxParam; i++ {
					paramOIDs = append(paramOIDs, 23) // INT4OID
				}
			}
			stmts[stmtName] = query
			stmtParams[stmtName] = paramOIDs
			s.mu.Lock()
			s.parseCalls = append(s.parseCalls, query)
			s.mu.Unlock()
			pipeBuf = append(pipeBuf, buildPGMsg('1', nil)...)
		case 'B':
			portalName, off := readCStrOff(mbody, 0)
			stmtName, _ := readCStrOff(mbody, off)
			portals[portalName] = stmts[stmtName]
			s.mu.Lock()
			s.bindCalls++
			s.mu.Unlock()
			pipeBuf = append(pipeBuf, buildPGMsg('2', nil)...)
		case 'D':
			if len(mbody) >= 1 {
				kind := mbody[0]
				name := readCStr(mbody[1:])
				var q string
				if kind == 'S' {
					q = stmts[name]
				} else {
					q = portals[name]
				}
				upper := strings.ToUpper(strings.TrimSpace(q))
				if kind == 'S' {
					oids := stmtParams[name]
					var tBody []byte
					tBody = append(tBody, be16Bytes(uint16(len(oids)))...)
					for _, oid := range oids {
						if oid == 0 {
							oid = 25
						}
						tBody = append(tBody, be32Bytes(oid)...)
					}
					pipeBuf = append(pipeBuf, buildPGMsg('t', tBody)...)
				}
				if strings.HasPrefix(upper, "SELECT") {
					pipeBuf = append(pipeBuf, buildRowDesc("val")...)
				} else {
					pipeBuf = append(pipeBuf, buildPGMsg('n', nil)...)
				}
			}
		case 'E':
			portalName, off := readCStrOff(mbody, 0)
			maxRows := int32(0)
			if off+4 <= len(mbody) {
				maxRows = int32(binary.BigEndian.Uint32(mbody[off : off+4]))
			}
			q := portals[portalName]
			s.mu.Lock()
			s.executeCalls++
			s.executedSQL = append(s.executedSQL, q)
			s.mu.Unlock()

			upper := strings.ToUpper(strings.TrimSpace(q))
			if strings.HasPrefix(upper, "INSERT") || strings.HasPrefix(upper, "UPDATE") || strings.HasPrefix(upper, "DELETE") {
				s.lsn.Add(0x100)
				tag := "INSERT 0 1"
				if strings.HasPrefix(upper, "UPDATE") {
					tag = "UPDATE 1"
				} else if strings.HasPrefix(upper, "DELETE") {
					tag = "DELETE 1"
				}
				pipeBuf = append(pipeBuf, buildPGMsg('C', append(make([]byte, 0, len(tag)+1), append([]byte(tag), 0)...))...)
			} else if strings.HasPrefix(upper, "SELECT") {
				rows := []string{"row1", "row2", "row3"}
				limit := len(rows)
				suspended := false
				if maxRows > 0 && int(maxRows) < limit {
					limit = int(maxRows)
					suspended = true
				}
				for i := 0; i < limit; i++ {
					pipeBuf = append(pipeBuf, buildDataRow(rows[i])...)
				}
				if suspended {
					pipeBuf = append(pipeBuf, buildPGMsg('s', nil)...)
				} else {
					pipeBuf = append(pipeBuf, buildPGMsg('C', []byte("SELECT "+strconv.Itoa(limit)+"\x00"))...)
				}
			} else {
				pipeBuf = append(pipeBuf, buildPGMsg('C', []byte("OK\x00"))...)
			}
		case 'C':
			if len(mbody) >= 1 {
				kind := mbody[0]
				name := readCStr(mbody[1:])
				if kind == 'S' {
					delete(stmts, name)
				} else {
					delete(portals, name)
				}
			}
			s.mu.Lock()
			s.closeCalls++
			s.mu.Unlock()
			pipeBuf = append(pipeBuf, buildPGMsg('3', nil)...)
		case 'H':
			if err := flushPipe(); err != nil {
				return
			}
		case 'S':
			pipeBuf = append(pipeBuf, buildPGReady(txStatus)...)
			if err := flushPipe(); err != nil {
				return
			}
		}
	}
}

func (s *mockPG17Server) authenticate(conn net.Conn) bool {
	switch s.AuthMode {
	case "", "trust":
		return true
	case "cleartext":
		_, _ = conn.Write(buildPGMsg('R', be32Bytes(3)))
		mtype, body, err := readPGMsg(conn)
		if err != nil || mtype != 'p' {
			return false
		}
		pw := readCStr(body)
		if pw != s.Password {
			_, _ = conn.Write(buildPGError("FATAL", "28P01", "password authentication failed"))
			return false
		}
		return true
	case "scram-sha-256":
		var saslBody []byte
		saslBody = append(saslBody, []byte("SCRAM-SHA-256\x00\x00")...)
		_, _ = conn.Write(buildPGMsg('R', append(be32Bytes(10), saslBody...)))
		mtype, body, err := readPGMsg(conn)
		if err != nil || mtype != 'p' {
			return false
		}
		_, off := readCStrOff(body, 0)
		if off+4 > len(body) {
			return false
		}
		cLen := int(binary.BigEndian.Uint32(body[off : off+4]))
		if off+4+cLen > len(body) {
			return false
		}
		clientFirst := string(body[off+4 : off+4+cLen])
		clientFirstBare := strings.TrimPrefix(clientFirst, "n,,")
		var cNonce string
		for _, tok := range strings.Split(clientFirstBare, ",") {
			if strings.HasPrefix(tok, "r=") {
				cNonce = tok[2:]
			}
		}
		var srvRand [12]byte
		_, _ = rand.Read(srvRand[:])
		sNonce := cNonce + base64.StdEncoding.EncodeToString(srvRand[:])
		salt := []byte("mock-scram-salt!")
		iters := 4096
		serverFirst := fmt.Sprintf("r=%s,s=%s,i=%d", sNonce, base64.StdEncoding.EncodeToString(salt), iters)
		_, _ = conn.Write(buildPGMsg('R', append(be32Bytes(11), []byte(serverFirst)...)))

		mtype, body, err = readPGMsg(conn)
		if err != nil || mtype != 'p' {
			return false
		}
		clientFinal := string(body)
		var proofB64 string
		var withoutProofParts []string
		for _, tok := range strings.Split(clientFinal, ",") {
			if strings.HasPrefix(tok, "p=") {
				proofB64 = tok[2:]
			} else {
				withoutProofParts = append(withoutProofParts, tok)
			}
		}
		clientFinalWithoutProof := strings.Join(withoutProofParts, ",")
		saltedPW, err := pbkdf2.Key(sha256.New, s.Password, salt, iters, 32)
		if err != nil {
			return false
		}
		clientKey := hmacSHA256Bytes(saltedPW, "Client Key")
		storedKey := sha256Sum(clientKey)
		serverKey := hmacSHA256Bytes(saltedPW, "Server Key")
		authMsg := clientFirstBare + "," + serverFirst + "," + clientFinalWithoutProof
		clientSig := hmacSHA256Bytes(storedKey, authMsg)
		gotProof, err := base64.StdEncoding.DecodeString(proofB64)
		if err != nil || len(gotProof) != 32 {
			_, _ = conn.Write(buildPGError("FATAL", "28P01", "SCRAM auth failed"))
			return false
		}
		for i := range clientKey {
			if (clientKey[i] ^ clientSig[i]) != gotProof[i] {
				_, _ = conn.Write(buildPGError("FATAL", "28P01", "SCRAM password mismatch"))
				return false
			}
		}
		serverSig := hmacSHA256Bytes(serverKey, authMsg)
		serverFinal := "v=" + base64.StdEncoding.EncodeToString(serverSig)
		_, _ = conn.Write(buildPGMsg('R', append(be32Bytes(12), []byte(serverFinal)...)))
		return true
	default:
		return false
	}
}

func (s *mockPG17Server) handleSimpleQuery(ctx context.Context, rawSQL string, txStatus byte, gucs, pendingGUCs map[string]string) ([]byte, byte) {
	if s.OnSimpleQuery != nil {
		if handled, code, msg := s.OnSimpleQuery(ctx, rawSQL); handled {
			if code != "" {
				var out []byte
				out = append(out, buildPGError("ERROR", code, msg)...)
				if txStatus == 'T' {
					txStatus = 'E'
				}
				out = append(out, buildPGReady(txStatus)...)
				return out, txStatus
			}
		}
	}

	var out []byte
	stmts := splitSemi(rawSQL)
	if len(stmts) == 0 {
		out = append(out, buildPGMsg('I', nil)...)
		out = append(out, buildPGReady(txStatus)...)
		return out, txStatus
	}

	for _, stmt := range stmts {
		trimmed := strings.TrimSpace(stmt)
		if trimmed == "" {
			continue
		}
		upper := strings.ToUpper(trimmed)

		if txStatus == 'E' && !strings.HasPrefix(upper, "ROLLBACK") && !strings.HasPrefix(upper, "COMMIT") {
			out = append(out, buildPGError("ERROR", "25P02", "current transaction is aborted, commands ignored until end of transaction block")...)
			continue
		}

		switch {
		case strings.Contains(upper, "PG_LAST_WAL_REPLAY_LSN") || strings.Contains(upper, "PG_CURRENT_WAL_LSN"):
			col := "pg_current_wal_lsn"
			if strings.Contains(upper, "PG_LAST_WAL_REPLAY_LSN") {
				col = "pg_last_wal_replay_lsn"
			}
			lsnStr := fmt.Sprintf("0/%08X", s.lsn.Load())
			out = append(out, buildRowDesc(col)...)
			out = append(out, buildDataRow(lsnStr)...)
			out = append(out, buildPGMsg('C', []byte("SELECT 1\x00"))...)
		case strings.Contains(upper, "PG_SLEEP"):
			dur := 5 * time.Second
			if idx := strings.Index(upper, "PG_SLEEP("); idx >= 0 {
				rest := upper[idx+len("PG_SLEEP("):]
				if end := strings.IndexByte(rest, ')'); end > 0 {
					if sec, err := strconv.ParseFloat(strings.TrimSpace(rest[:end]), 64); err == nil && sec >= 0 {
						dur = time.Duration(sec * float64(time.Second))
					}
				}
			}
			select {
			case <-time.After(dur):
				out = append(out, buildRowDesc("pg_sleep")...)
				out = append(out, buildDataRow("")...)
				out = append(out, buildPGMsg('C', []byte("SELECT 1\x00"))...)
			case <-ctx.Done():
				out = append(out, buildPGError("ERROR", "57014", "canceling statement due to user request")...)
				if txStatus == 'T' {
					txStatus = 'E'
				}
			}
		case upper == "BEGIN" || strings.HasPrefix(upper, "BEGIN "):
			txStatus = 'T'
			out = append(out, buildPGMsg('C', []byte("BEGIN\x00"))...)
		case upper == "COMMIT" || strings.HasPrefix(upper, "COMMIT "):
			for k, v := range pendingGUCs {
				gucs[k] = v
				delete(pendingGUCs, k)
			}
			txStatus = 'I'
			out = append(out, buildPGMsg('C', []byte("COMMIT\x00"))...)
		case upper == "ROLLBACK" || strings.HasPrefix(upper, "ROLLBACK "):
			for k := range pendingGUCs {
				delete(pendingGUCs, k)
			}
			txStatus = 'I'
			out = append(out, buildPGMsg('C', []byte("ROLLBACK\x00"))...)
		case strings.HasPrefix(upper, "DISCARD ALL"):
			for k := range gucs {
				delete(gucs, k)
			}
			for k := range pendingGUCs {
				delete(pendingGUCs, k)
			}
			out = append(out, buildPGMsg('C', []byte("DISCARD ALL\x00"))...)
		case strings.HasPrefix(upper, "RESET ALL"):
			for k := range gucs {
				delete(gucs, k)
			}
			out = append(out, buildPGMsg('C', []byte("RESET\x00"))...)
		case strings.HasPrefix(upper, "SET "):
			if eq := strings.IndexByte(trimmed, '='); eq > 4 {
				k := strings.ToLower(strings.TrimSpace(strings.TrimPrefix(trimmed[:eq], "SET")))
				k = strings.TrimPrefix(k, "local ")
				k = strings.TrimPrefix(k, "session ")
				k = strings.TrimSpace(k)
				v := strings.Trim(strings.TrimSpace(trimmed[eq+1:]), "'\"")
				if txStatus == 'T' {
					pendingGUCs[k] = v
				} else {
					gucs[k] = v
				}
			}
			out = append(out, buildPGMsg('C', []byte("SET\x00"))...)
		case strings.HasPrefix(upper, "SHOW "):
			k := strings.ToLower(strings.TrimSpace(trimmed[5:]))
			val := gucs[k]
			if v, ok := pendingGUCs[k]; ok {
				val = v
			}
			out = append(out, buildRowDesc(k)...)
			out = append(out, buildDataRow(val)...)
			out = append(out, buildPGMsg('C', []byte("SELECT 1\x00"))...)
		case strings.HasPrefix(upper, "INSERT") || strings.HasPrefix(upper, "UPDATE") || strings.HasPrefix(upper, "DELETE"):
			s.lsn.Add(0x100)
			tag := "INSERT 0 1"
			if strings.HasPrefix(upper, "UPDATE") {
				tag = "UPDATE 1"
			} else if strings.HasPrefix(upper, "DELETE") {
				tag = "DELETE 1"
			}
			out = append(out, buildPGMsg('C', append([]byte(tag), 0))...)
		case strings.HasPrefix(upper, "SELECT"):
			out = append(out, buildRowDesc("col")...)
			out = append(out, buildDataRow("1")...)
			out = append(out, buildPGMsg('C', []byte("SELECT 1\x00"))...)
		default:
			out = append(out, buildPGMsg('C', []byte("OK\x00"))...)
		}
	}
	out = append(out, buildPGReady(txStatus)...)
	return out, txStatus
}

// pgWireMsg represents a single PG v3 backend or frontend message.
type pgWireMsg struct {
	Type byte
	Body []byte
}

// rawPGClient is a low-level PG v3 TCP/TLS wire client for opaque-box protocol testing.
type rawPGClient struct {
	conn net.Conn
	r    *bufio.Reader
}

func dialRawPG(addr string) (*rawPGClient, error) {
	conn, err := net.DialTimeout("tcp", addr, 5*time.Second)
	if err != nil {
		return nil, err
	}
	return &rawPGClient{conn: conn, r: bufio.NewReader(conn)}, nil
}

func (c *rawPGClient) Close() error {
	if c.conn != nil {
		return c.conn.Close()
	}
	return nil
}

func (c *rawPGClient) SetDeadline(t time.Time) error {
	return c.conn.SetDeadline(t)
}

func (c *rawPGClient) sendSSLRequest() (byte, error) {
	var pkt [8]byte
	binary.BigEndian.PutUint32(pkt[0:4], 8)
	binary.BigEndian.PutUint32(pkt[4:8], pgSSLRequestCode)
	if _, err := c.conn.Write(pkt[:]); err != nil {
		return 0, err
	}
	b, err := c.r.ReadByte()
	if err != nil {
		return 0, err
	}
	return b, nil
}

func (c *rawPGClient) upgradeTLS(tlsCfg *tls.Config) error {
	tlsConn := tls.Client(c.conn, tlsCfg)
	if err := tlsConn.Handshake(); err != nil {
		return err
	}
	c.conn = tlsConn
	c.r = bufio.NewReader(tlsConn)
	return nil
}

func (c *rawPGClient) sendStartup(params map[string]string) error {
	var body []byte
	for k, v := range params {
		body = append(body, k...)
		body = append(body, 0)
		body = append(body, v...)
		body = append(body, 0)
	}
	body = append(body, 0)

	pkt := make([]byte, 8+len(body))
	binary.BigEndian.PutUint32(pkt[0:4], uint32(len(pkt)))
	binary.BigEndian.PutUint32(pkt[4:8], pgProtocolV3)
	copy(pkt[8:], body)
	_, err := c.conn.Write(pkt)
	return err
}

func (c *rawPGClient) sendPassword(pw string) error {
	body := append([]byte(pw), 0)
	_, err := c.conn.Write(buildPGMsg('p', body))
	return err
}

func (c *rawPGClient) sendSimpleQuery(sql string) error {
	_, err := c.conn.Write(buildPGMsg('Q', append([]byte(sql), 0)))
	return err
}

func (c *rawPGClient) sendParse(stmt, sql string, paramOIDs []uint32) error {
	var body []byte
	body = append(body, stmt...)
	body = append(body, 0)
	body = append(body, sql...)
	body = append(body, 0)
	body = append(body, be16Bytes(uint16(len(paramOIDs)))...)
	for _, oid := range paramOIDs {
		body = append(body, be32Bytes(oid)...)
	}
	_, err := c.conn.Write(buildPGMsg('P', body))
	return err
}

func (c *rawPGClient) sendBind(portal, stmt string, params [][]byte) error {
	var body []byte
	body = append(body, portal...)
	body = append(body, 0)
	body = append(body, stmt...)
	body = append(body, 0)
	body = append(body, be16Bytes(0)...) // param format codes (all text)
	body = append(body, be16Bytes(uint16(len(params)))...)
	for _, p := range params {
		if p == nil {
			body = append(body, be32Bytes(0xFFFFFFFF)...)
		} else {
			body = append(body, be32Bytes(uint32(len(p)))...)
			body = append(body, p...)
		}
	}
	body = append(body, be16Bytes(0)...) // result format codes (all text)
	_, err := c.conn.Write(buildPGMsg('B', body))
	return err
}

func (c *rawPGClient) sendDescribe(kind byte, name string) error {
	var body []byte
	body = append(body, kind)
	body = append(body, name...)
	body = append(body, 0)
	_, err := c.conn.Write(buildPGMsg('D', body))
	return err
}

func (c *rawPGClient) sendExecute(portal string, maxRows int32) error {
	var body []byte
	body = append(body, portal...)
	body = append(body, 0)
	body = append(body, be32Bytes(uint32(maxRows))...)
	_, err := c.conn.Write(buildPGMsg('E', body))
	return err
}

func (c *rawPGClient) sendFlush() error {
	_, err := c.conn.Write(buildPGMsg('H', nil))
	return err
}

func (c *rawPGClient) sendSync() error {
	_, err := c.conn.Write(buildPGMsg('S', nil))
	return err
}

func (c *rawPGClient) sendClose(kind byte, name string) error {
	var body []byte
	body = append(body, kind)
	body = append(body, name...)
	body = append(body, 0)
	_, err := c.conn.Write(buildPGMsg('C', body))
	return err
}

func (c *rawPGClient) sendCopyData(data []byte) error {
	_, err := c.conn.Write(buildPGMsg('d', data))
	return err
}

func (c *rawPGClient) sendCopyDone() error {
	_, err := c.conn.Write(buildPGMsg('c', nil))
	return err
}

func (c *rawPGClient) sendTerminate() error {
	_, err := c.conn.Write(buildPGMsg('X', nil))
	return err
}

func sendRawCancelRequest(addr string, pid, secret uint32, tlsCfg *tls.Config) error {
	conn, err := net.DialTimeout("tcp", addr, 5*time.Second)
	if err != nil {
		return err
	}
	defer conn.Close()
	if tlsCfg != nil {
		var ssl [8]byte
		binary.BigEndian.PutUint32(ssl[0:4], 8)
		binary.BigEndian.PutUint32(ssl[4:8], pgSSLRequestCode)
		if _, err := conn.Write(ssl[:]); err != nil {
			return err
		}
		var b [1]byte
		if _, err := io.ReadFull(conn, b[:]); err != nil || b[0] != 'S' {
			return fmt.Errorf("expected 'S' for SSLRequest on cancel")
		}
		tc := tls.Client(conn, tlsCfg)
		if err := tc.Handshake(); err != nil {
			return err
		}
		conn = tc
	}
	var pkt [16]byte
	binary.BigEndian.PutUint32(pkt[0:4], 16)
	binary.BigEndian.PutUint32(pkt[4:8], pgCancelRequest)
	binary.BigEndian.PutUint32(pkt[8:12], pid)
	binary.BigEndian.PutUint32(pkt[12:16], secret)
	_, err = conn.Write(pkt[:])
	return err
}

func (c *rawPGClient) readMsg() (byte, []byte, error) {
	return readPGMsg(c.r)
}

func (c *rawPGClient) readUntilReady() ([]pgWireMsg, byte, error) {
	var msgs []pgWireMsg
	for {
		mtype, body, err := c.readMsg()
		if err != nil {
			return msgs, 0, err
		}
		msgs = append(msgs, pgWireMsg{Type: mtype, Body: body})
		if mtype == 'Z' {
			tx := byte('I')
			if len(body) > 0 {
				tx = body[0]
			}
			return msgs, tx, nil
		}
	}
}

func (c *rawPGClient) authStartup(user, database, password string) (pid, secret uint32, err error) {
	if err := c.sendStartup(map[string]string{"user": user, "database": database}); err != nil {
		return 0, 0, err
	}
	for {
		mtype, body, err := c.readMsg()
		if err != nil {
			return 0, 0, err
		}
		switch mtype {
		case 'R':
			if len(body) < 4 {
				return 0, 0, errors.New("short Auth message")
			}
			authType := binary.BigEndian.Uint32(body[:4])
			switch authType {
			case 0:
				// AuthOK
			case 3:
				if err := c.sendPassword(password); err != nil {
					return 0, 0, err
				}
			case 10:
				if err := gateway.SCRAMSHA256ClientAuth(c.conn, user, password); err != nil {
					return 0, 0, err
				}
			default:
				return 0, 0, fmt.Errorf("unsupported auth type %d", authType)
			}
		case 'K':
			if len(body) >= 8 {
				pid = binary.BigEndian.Uint32(body[0:4])
				secret = binary.BigEndian.Uint32(body[4:8])
			}
		case 'E':
			return 0, 0, parsePGError(body)
		case 'Z':
			return pid, secret, nil
		}
	}
}

func parsePGError(body []byte) error {
	var code, msg string
	i := 0
	for i < len(body) && body[i] != 0 {
		fieldType := body[i]
		i++
		val, next := readCStrOff(body, i)
		i = next
		switch fieldType {
		case 'C':
			code = val
		case 'M':
			msg = val
		}
	}
	return fmt.Errorf("PGERROR %s: %s", code, msg)
}

func hasPGErrorCode(msgs []pgWireMsg, sqlstate string) bool {
	for _, m := range msgs {
		if m.Type == 'E' && strings.Contains(parsePGError(m.Body).Error(), "PGERROR "+sqlstate+":") {
			return true
		}
	}
	return false
}

func hasPGError(msgs []pgWireMsg) bool {
	for _, m := range msgs {
		if m.Type == 'E' {
			return true
		}
	}
	return false
}

// e2eClusterConfig configures an isolated in-process E2E cluster.
type e2eClusterConfig struct {
	RequireTLS           bool
	UseTLS               bool
	InternalToken        string
	PoolMaxBackends      int
	MaxAggregateBackends int
	MaxClientConns       int
	MaxTenantClientConns int
	AuthTimeoutMS        int
	ClientIdleTimeoutMS  int
	WriteGovernorEnabled bool
	WriteMaxGlobal       int
	WriteMaxPerTenant    int
	EnableReadEngine     bool
	ReadEngineAuth       bool
	PGAuthMode           string
	PGPassword           string
}

// e2eCluster wires mockControlPlane, mockPG17Server, SQLiteReadServer, and real gateway components.
type e2eCluster struct {
	t           *testing.T
	cfg         gateway.Config
	ctrl        *mockControlPlane
	pg          *mockPG17Server
	readSrv     *readadapter.SQLiteReadServer
	discovery   *gateway.TenantDiscovery
	pools       *gateway.PoolManager
	metrics     *gateway.MetricsRegistry
	cancelReg   *gateway.CancelRegistry
	cancelRtr   *gateway.CancelRouter
	writeGov    *gateway.WriteGovernor
	lifecycle   *gateway.GatewayLifecycle
	adminHTTP   *gateway.AdminHTTPServer
	adminGRPC   *gateway.AdminGRPCServer
	adminGRPCPort int
	tlsCtx      *gateway.TLSContext
	caPool      *x509.CertPool
	gwLn        net.Listener
	gwAddr      string

	connsMu sync.Mutex
	conns   map[net.Conn]struct{}
	closed  atomic.Bool
	wg      sync.WaitGroup
}

func newE2ECluster(t *testing.T, opts e2eClusterConfig) *e2eCluster {
	t.Helper()

	if opts.PoolMaxBackends <= 0 {
		opts.PoolMaxBackends = 8
	}
	if opts.AuthTimeoutMS <= 0 {
		opts.AuthTimeoutMS = 5000
	}
	if opts.PGAuthMode == "" {
		opts.PGAuthMode = "trust"
	}
	if opts.PGPassword == "" {
		opts.PGPassword = "secret"
	}
	if opts.InternalToken == "" {
		opts.InternalToken = "test-internal-token"
	}

	ctrl := newMockControlPlane(t)
	pg := newMockPG17Server(t, opts.PGAuthMode, opts.PGPassword, nil)

	var readSrv *readadapter.SQLiteReadServer
	if opts.EnableReadEngine {
		reToken := ""
		if opts.ReadEngineAuth {
			reToken = opts.InternalToken
		}
		var err error
		readSrv, err = readadapter.NewSQLiteReadServer(readadapter.SQLiteServerConfig{
			ListenHost:    "127.0.0.1",
			PGPort:        0,
			DataDir:       t.TempDir(),
			InternalToken: reToken,
			EnforceAuth:   opts.ReadEngineAuth,
		})
		if err != nil {
			ctrl.Close()
			pg.Close()
			t.Fatalf("NewSQLiteReadServer: %v", err)
		}
		if err := readSrv.Start(); err != nil {
			ctrl.Close()
			pg.Close()
			t.Fatalf("SQLiteReadServer.Start: %v", err)
		}
	}

	gwCfg := gateway.DefaultConfig()
	gwCfg.GatewayAddr = "127.0.0.1:0"
	gwCfg.GRPCAddr = ctrl.Addr()
	gwCfg.InternalToken = opts.InternalToken
	gwCfg.RequireTLS = opts.RequireTLS
	gwCfg.PoolMode = true
	gwCfg.PoolMaxBackends = opts.PoolMaxBackends
	gwCfg.MaxAggregateBackends = opts.MaxAggregateBackends
	if opts.MaxClientConns > 0 {
		gwCfg.MaxClientConns = opts.MaxClientConns
	}
	if opts.MaxTenantClientConns > 0 {
		gwCfg.MaxTenantClientConns = opts.MaxTenantClientConns
	}
	gwCfg.AuthTimeoutMS = opts.AuthTimeoutMS
	gwCfg.ClientIdleTimeoutMS = opts.ClientIdleTimeoutMS
	gwCfg.WriteGovernorEnabled = opts.WriteGovernorEnabled
	if opts.WriteMaxGlobal > 0 {
		gwCfg.WriteMaxGlobal = opts.WriteMaxGlobal
	}
	if opts.WriteMaxPerTenant > 0 {
		gwCfg.WriteMaxPerTenant = opts.WriteMaxPerTenant
	}

	var tlsCtx *gateway.TLSContext
	var caPool *x509.CertPool
	if opts.UseTLS || opts.RequireTLS {
		certPath, keyPath, _, pool := generateTestCert(t)
		gwCfg.TLSCertPath = certPath
		gwCfg.TLSKeyPath = keyPath
		caPool = pool
		tlsCtx = &gateway.TLSContext{}
		if err := tlsCtx.Init(certPath, keyPath); err != nil {
			t.Fatalf("TLSContext.Init: %v", err)
		}
	} else {
		tlsCtx = &gateway.TLSContext{}
		_ = tlsCtx.Init("", "")
	}

	metrics := gateway.NewMetricsRegistry(gwCfg.MaxClientConns, gwCfg.MaxTenantClientConns, gwCfg.MaxUserClientConns)
	cancelReg := gateway.NewCancelRegistry()
	pools := gateway.NewPoolManager(gwCfg.PoolMaxBackends, gwCfg.PoolIdleTimeoutSec)
	if opts.MaxAggregateBackends > 0 {
		pools.SetAggregateMaxBackends(opts.MaxAggregateBackends)
	}
	if readSrv != nil {
		pools.SetReadEngineEndpoint("127.0.0.1", "", readSrv.Port())
	}

	var writeGov *gateway.WriteGovernor
	if opts.WriteGovernorEnabled {
		writeGov = gateway.NewWriteGovernor(gwCfg)
		pools.SetWriteGovernor(writeGov)
	}

	discovery, err := gateway.NewTenantDiscovery(gwCfg)
	if err != nil {
		t.Fatalf("NewTenantDiscovery: %v", err)
	}
	discovery.SetMetrics(metrics)
	discovery.MarkSynced()

	lifecycle := gateway.NewGatewayLifecycle("gw-e2e-1", gwCfg.RequireTLS, tlsCtx, discovery, pools, metrics, nil, nil, nil)
	cancelRtr := gateway.NewCancelRouter(cancelReg, opts.InternalToken, nil, "", 0)

	adminHTTP := gateway.NewAdminHTTPServer("127.0.0.1:0", opts.InternalToken, discovery, pools, metrics)
	adminHTTP.SetLifecycle(lifecycle, nil)
	if err := adminHTTP.Start(); err != nil {
		t.Fatalf("AdminHTTPServer.Start: %v", err)
	}

	adminGRPC := gateway.NewAdminGRPCServer("127.0.0.1:0", opts.InternalToken, pools, metrics)
	adminGRPC.SetMeshHandlers(cancelReg, lifecycle)
	adminPort, err := adminGRPC.Start()
	if err != nil {
		t.Fatalf("AdminGRPCServer.Start: %v", err)
	}

	gwLn, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen gateway: %v", err)
	}

	c := &e2eCluster{
		t:             t,
		cfg:           gwCfg,
		ctrl:          ctrl,
		pg:            pg,
		readSrv:       readSrv,
		discovery:     discovery,
		pools:         pools,
		metrics:       metrics,
		cancelReg:     cancelReg,
		cancelRtr:     cancelRtr,
		writeGov:      writeGov,
		lifecycle:     lifecycle,
		adminHTTP:     adminHTTP,
		adminGRPC:     adminGRPC,
		adminGRPCPort: adminPort,
		tlsCtx:        tlsCtx,
		caPool:        caPool,
		gwLn:          gwLn,
		gwAddr:        gwLn.Addr().String(),
		conns:         make(map[net.Conn]struct{}),
	}

	c.wg.Add(1)
	go c.acceptLoop()
	t.Cleanup(c.Close)
	return c
}

func (c *e2eCluster) acceptLoop() {
	defer c.wg.Done()
	for {
		conn, err := c.gwLn.Accept()
		if err != nil {
			return
		}
		if !c.metrics.TryAcquireGlobal() {
			_ = conn.Close()
			continue
		}
		c.connsMu.Lock()
		c.conns[conn] = struct{}{}
		c.connsMu.Unlock()
		c.wg.Add(1)
		go func(nc net.Conn) {
			defer c.wg.Done()
			defer func() {
				c.connsMu.Lock()
				delete(c.conns, nc)
				c.connsMu.Unlock()
			}()
			gateway.HandleClientConnectionWithLifecycle(
				nc,
				c.cfg,
				c.tlsCtx,
				c.discovery,
				c.pools,
				c.metrics,
				c.cancelReg,
				c.cancelRtr,
				c.lifecycle,
			)
		}(conn)
	}
}

func (c *e2eCluster) RegisterActiveTenant(tenantID, password string) {
	route := &pb.TenantRouteResponse{
		TenantId:    tenantID,
		State:       "ACTIVE",
		Host:        "127.0.0.1",
		Port:        int32(c.pg.Port()),
		AppPassword: password,
	}
	c.ctrl.SetTenant(route)
	c.discovery.UpsertRoute(gateway.TenantRoute{
		TenantID:    tenantID,
		State:       "ACTIVE",
		Host:        "127.0.0.1",
		Port:        c.pg.Port(),
		AppPassword: password,
	})
}

func (c *e2eCluster) Close() {
	if c.closed.Swap(true) {
		return
	}
	_ = c.gwLn.Close()
	c.connsMu.Lock()
	for nc := range c.conns {
		_ = nc.Close()
	}
	c.connsMu.Unlock()
	c.wg.Wait()
	c.adminGRPC.Stop()
	c.adminHTTP.Stop()
	c.discovery.Stop()
	c.pools.CloseAll()
	if c.readSrv != nil {
		_ = c.readSrv.Stop()
	}
	c.pg.Close()
	c.ctrl.Close()
}

// Low-level PG v3 wire helpers

func be16Bytes(v uint16) []byte {
	var b [2]byte
	binary.BigEndian.PutUint16(b[:], v)
	return b[:]
}

func be32Bytes(v uint32) []byte {
	var b [4]byte
	binary.BigEndian.PutUint32(b[:], v)
	return b[:]
}

func buildPGMsg(mtype byte, body []byte) []byte {
	out := make([]byte, 5+len(body))
	out[0] = mtype
	binary.BigEndian.PutUint32(out[1:5], uint32(4+len(body)))
	copy(out[5:], body)
	return out
}

func buildPGParamStatus(k, v string) []byte {
	var b []byte
	b = append(b, k...)
	b = append(b, 0)
	b = append(b, v...)
	b = append(b, 0)
	return buildPGMsg('S', b)
}

func buildPGBackendKeyData(pid, secret uint32) []byte {
	var b [8]byte
	binary.BigEndian.PutUint32(b[0:4], pid)
	binary.BigEndian.PutUint32(b[4:8], secret)
	return buildPGMsg('K', b[:])
}

func buildPGReady(txStatus byte) []byte {
	return buildPGMsg('Z', []byte{txStatus})
}

func buildPGError(sev, code, msg string) []byte {
	var b []byte
	b = append(b, 'S')
	b = append(b, sev...)
	b = append(b, 0)
	b = append(b, 'C')
	b = append(b, code...)
	b = append(b, 0)
	b = append(b, 'M')
	b = append(b, msg...)
	b = append(b, 0, 0)
	return buildPGMsg('E', b)
}

func buildRowDesc(cols ...string) []byte {
	var b []byte
	b = append(b, be16Bytes(uint16(len(cols)))...)
	for _, col := range cols {
		b = append(b, col...)
		b = append(b, 0)
		b = append(b, be32Bytes(0)...)          // table OID
		b = append(b, be16Bytes(0)...)          // col attr
		b = append(b, be32Bytes(25)...)         // TEXT OID
		b = append(b, be16Bytes(0xFFFF)...)     // len
		b = append(b, be32Bytes(0xFFFFFFFF)...) // typmod
		b = append(b, be16Bytes(0)...)          // format text
	}
	return buildPGMsg('T', b)
}

func buildDataRow(vals ...string) []byte {
	var b []byte
	b = append(b, be16Bytes(uint16(len(vals)))...)
	for _, v := range vals {
		b = append(b, be32Bytes(uint32(len(v)))...)
		b = append(b, v...)
	}
	return buildPGMsg('D', b)
}

func readPGMsg(r io.Reader) (byte, []byte, error) {
	var hdr [5]byte
	if _, err := io.ReadFull(r, hdr[:]); err != nil {
		return 0, nil, err
	}
	mlen := int(binary.BigEndian.Uint32(hdr[1:5]))
	if mlen < 4 || mlen > 64*1024*1024 {
		return 0, nil, fmt.Errorf("invalid pg msg len: %d", mlen)
	}
	body := make([]byte, mlen-4)
	if len(body) > 0 {
		if _, err := io.ReadFull(r, body); err != nil {
			return 0, nil, err
		}
	}
	return hdr[0], body, nil
}

func readCStr(b []byte) string {
	for i, ch := range b {
		if ch == 0 {
			return string(b[:i])
		}
	}
	return string(b)
}

func readCStrOff(b []byte, off int) (string, int) {
	for i := off; i < len(b); i++ {
		if b[i] == 0 {
			return string(b[off:i]), i + 1
		}
	}
	if off >= len(b) {
		return "", len(b)
	}
	return string(b[off:]), len(b)
}

func splitSemi(s string) []string {
	var out []string
	start := 0
	inStr := false
	for i := 0; i < len(s); i++ {
		switch s[i] {
		case '\'':
			inStr = !inStr
		case ';':
			if !inStr {
				out = append(out, s[start:i])
				start = i + 1
			}
		}
	}
	if start < len(s) {
		out = append(out, s[start:])
	}
	return out
}

func hmacSHA256Bytes(key []byte, data string) []byte {
	m := hmac.New(sha256.New, key)
	m.Write([]byte(data))
	return m.Sum(nil)
}

func sha256Sum(b []byte) []byte {
	s := sha256.Sum256(b)
	return s[:]
}

package gateway

import (
	"crypto/hmac"
	"crypto/pbkdf2"
	"crypto/rand"
	"crypto/sha256"
	"crypto/subtle"
	"crypto/tls"
	"encoding/base64"
	"encoding/binary"
	"fmt"
	"io"
	"net"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"

	"github.com/Mahadi-rsio/air/internal/tenant"
)

func ConstantTimeEquals(a, b string) bool {
	return subtle.ConstantTimeCompare([]byte(a), []byte(b)) == 1
}

// ValidateTenantID enforces strict non-traversable tenant identifier rules via tenant.ValidateID.
func ValidateTenantID(id string) bool {
	return tenant.ValidateID(id) == nil
}

// ParseSNITenant extracts the leading subdomain label from sniHost, ignoring IPv4/IPv6 literals and single-label hosts.
func ParseSNITenant(sniHost string) string {
	trimmed := strings.TrimSpace(sniHost)
	if trimmed == "" {
		return ""
	}
	if net.ParseIP(trimmed) != nil {
		return ""
	}
	dot := strings.IndexByte(trimmed, '.')
	if dot <= 0 {
		return ""
	}
	return trimmed[:dot]
}

// ExtractTenant resolves the tenant from explicit database startup parameter (if non-"postgres"),
// the tenant-scoped username ([tenant_db]:password URLs), or the SNI subdomain.
func ExtractTenant(sniHost string, params map[string]string) string {
	if db, ok := params["database"]; ok {
		db = strings.TrimSpace(db)
		if db != "" && db != "postgres" {
			return db
		}
	}
	if user, ok := params["user"]; ok {
		user = strings.TrimSpace(user)
		if user != "" && !strings.EqualFold(user, "postgres") && user != "app_user" {
			return user
		}
	}
	return ParseSNITenant(sniHost)
}

func hmacSHA256(key []byte, data string) []byte {
	m := hmac.New(sha256.New, key)
	m.Write([]byte(data))
	return m.Sum(nil)
}

func sha256Bytes(data []byte) []byte {
	sum := sha256.Sum256(data)
	return sum[:]
}

// SCRAMSHA256ClientAuth performs client-side SCRAM-SHA-256 SASL exchange against a PostgreSQL backend stream.
func SCRAMSHA256ClientAuth(rw io.ReadWriter, user, password string) error {
	var randBytes [18]byte
	if _, err := rand.Read(randBytes[:]); err != nil {
		return fmt.Errorf("rand.Read failed: %w", err)
	}
	clientNonce := base64.StdEncoding.EncodeToString(randBytes[:])
	clientFirstBare := "n=" + user + ",r=" + clientNonce
	clientFirst := "n,," + clientFirstBare

	var initBody []byte
	initBody = appendCStr(initBody, "SCRAM-SHA-256")
	initBody = appendBE32(initBody, uint32(len(clientFirst)))
	initBody = append(initBody, clientFirst...)
	if _, err := rw.Write(BuildPGMessage('p', initBody)); err != nil {
		return fmt.Errorf("failed to write SASLInitialResponse: %w", err)
	}

	msgType, body, err := ReadPGPacket(rw)
	if err != nil || msgType != 'R' || len(body) < 4 {
		return fmt.Errorf("failed to read SASLContinue")
	}
	if binary.BigEndian.Uint32(body[:4]) != 11 {
		return fmt.Errorf("expected AuthenticationSASLContinue (11)")
	}
	serverFirst := string(body[4:])

	var serverNonce, saltB64 string
	var iterations int
	for _, tok := range strings.Split(serverFirst, ",") {
		switch {
		case strings.HasPrefix(tok, "r="):
			serverNonce = tok[2:]
		case strings.HasPrefix(tok, "s="):
			saltB64 = tok[2:]
		case strings.HasPrefix(tok, "i="):
			iterations, _ = strconv.Atoi(tok[2:])
		}
	}
	if !strings.HasPrefix(serverNonce, clientNonce) || saltB64 == "" || iterations <= 0 {
		return fmt.Errorf("invalid SCRAM server-first-message")
	}

	salt, err := base64.StdEncoding.DecodeString(saltB64)
	if err != nil {
		return fmt.Errorf("invalid SCRAM salt: %w", err)
	}
	saltedPW, err := pbkdf2.Key(sha256.New, password, salt, iterations, 32)
	if err != nil {
		return fmt.Errorf("PBKDF2 failed: %w", err)
	}

	clientKey := hmacSHA256(saltedPW, "Client Key")
	storedKey := sha256Bytes(clientKey)
	clientFinalWithoutProof := "c=biws,r=" + serverNonce
	authMsg := clientFirstBare + "," + serverFirst + "," + clientFinalWithoutProof
	clientSig := hmacSHA256(storedKey, authMsg)

	proof := make([]byte, 32)
	for i := range proof {
		proof[i] = clientKey[i] ^ clientSig[i]
	}
	clientFinal := clientFinalWithoutProof + ",p=" + base64.StdEncoding.EncodeToString(proof)

	if _, err := rw.Write(BuildPGMessage('p', []byte(clientFinal))); err != nil {
		return fmt.Errorf("failed to write SASLResponse: %w", err)
	}

	msgType, body, err = ReadPGPacket(rw)
	if err != nil || msgType != 'R' || len(body) < 4 {
		return fmt.Errorf("failed to read SASLFinal")
	}
	if binary.BigEndian.Uint32(body[:4]) != 12 {
		return fmt.Errorf("SCRAM authentication rejected by backend")
	}
	return nil
}

// SCRAMSHA256ServerAuth performs server-side SCRAM-SHA-256 SASL exchange against a PostgreSQL client stream.
func SCRAMSHA256ServerAuth(rw io.ReadWriter, expectedPassword string) error {
	if _, err := rw.Write(BuildAuthSASL("SCRAM-SHA-256")); err != nil {
		return fmt.Errorf("failed to write AuthenticationSASL: %w", err)
	}

	mtype, mbody, err := ReadPGPacket(rw)
	if err != nil || mtype != 'p' {
		return fmt.Errorf("expected SASLInitialResponse")
	}
	off := 0
	mech := ReadCStr(mbody, &off)
	if mech != "SCRAM-SHA-256" || off+4 > len(mbody) {
		return fmt.Errorf("unsupported SASL mechanism %q", mech)
	}
	initLen := int(int32(binary.BigEndian.Uint32(mbody[off : off+4])))
	off += 4
	if initLen <= 0 || off+initLen > len(mbody) {
		return fmt.Errorf("malformed SASLInitialResponse")
	}
	clientFirst := string(mbody[off : off+initLen])
	// Strip GS2 header (e.g. "n,," or "y,,")
	var clientFirstBare string
	if strings.HasPrefix(clientFirst, "n,,") || strings.HasPrefix(clientFirst, "y,,") {
		clientFirstBare = clientFirst[3:]
	} else {
		return fmt.Errorf("unsupported SCRAM GS2 header")
	}
	var clientNonce string
	for _, tok := range strings.Split(clientFirstBare, ",") {
		if strings.HasPrefix(tok, "r=") {
			clientNonce = tok[2:]
			break
		}
	}
	if clientNonce == "" {
		return fmt.Errorf("missing client nonce")
	}

	var randNonce [18]byte
	if _, err := rand.Read(randNonce[:]); err != nil {
		return fmt.Errorf("rand.Read failed: %w", err)
	}
	var salt [16]byte
	if _, err := rand.Read(salt[:]); err != nil {
		return fmt.Errorf("rand.Read salt failed: %w", err)
	}
	const iterations = 4096
	serverNonce := clientNonce + base64.StdEncoding.EncodeToString(randNonce[:])
	saltB64 := base64.StdEncoding.EncodeToString(salt[:])
	serverFirst := fmt.Sprintf("r=%s,s=%s,i=%d", serverNonce, saltB64, iterations)

	if _, err := rw.Write(BuildAuthSASLContinue(serverFirst)); err != nil {
		return fmt.Errorf("failed to write AuthenticationSASLContinue: %w", err)
	}

	mtype, mbody, err = ReadPGPacket(rw)
	if err != nil || mtype != 'p' {
		return fmt.Errorf("expected SASLResponse")
	}
	clientFinal := string(mbody)
	pIdx := strings.LastIndex(clientFinal, ",p=")
	if pIdx < 0 {
		return fmt.Errorf("missing SCRAM client proof")
	}
	clientFinalWithoutProof := clientFinal[:pIdx]
	proofB64 := clientFinal[pIdx+3:]
	clientProof, err := base64.StdEncoding.DecodeString(proofB64)
	if err != nil || len(clientProof) != 32 {
		return fmt.Errorf("invalid SCRAM client proof encoding")
	}

	var gotNonce string
	for _, tok := range strings.Split(clientFinalWithoutProof, ",") {
		if strings.HasPrefix(tok, "r=") {
			gotNonce = tok[2:]
			break
		}
	}
	if gotNonce != serverNonce {
		return fmt.Errorf("SCRAM nonce mismatch")
	}

	saltedPW, err := pbkdf2.Key(sha256.New, expectedPassword, salt[:], iterations, 32)
	if err != nil {
		return fmt.Errorf("PBKDF2 failed: %w", err)
	}
	clientKey := hmacSHA256(saltedPW, "Client Key")
	storedKey := sha256Bytes(clientKey)
	authMsg := clientFirstBare + "," + serverFirst + "," + clientFinalWithoutProof
	clientSig := hmacSHA256(storedKey, authMsg)

	recoveredClientKey := make([]byte, 32)
	for i := range recoveredClientKey {
		recoveredClientKey[i] = clientProof[i] ^ clientSig[i]
	}
	if subtle.ConstantTimeCompare(sha256Bytes(recoveredClientKey), storedKey) != 1 {
		return fmt.Errorf("SCRAM password verification failed")
	}

	serverKey := hmacSHA256(saltedPW, "Server Key")
	serverSig := hmacSHA256(serverKey, authMsg)
	serverFinal := "v=" + base64.StdEncoding.EncodeToString(serverSig)
	if _, err := rw.Write(BuildAuthSASLFinal(serverFinal)); err != nil {
		return fmt.Errorf("failed to write AuthenticationSASLFinal: %w", err)
	}
	return nil
}

// CancelTarget identifies the backend PostgreSQL process for CancelRequest forwarding.
type CancelTarget struct {
	TLS           *tls.Config
	Host          string
	SockDir       string
	Port          int
	BackendPID    uint32
	BackendSecret uint32
	IsPGBackend   bool
}

// CancelRegistry maps gateway-issued (pid, secret) pairs from BackendKeyData
// to the currently active backend PostgreSQL (pid, secret, endpoint) and
// optional in-process query cancel function (for queued admission cancellation).
type CancelRegistry struct {
	mu       sync.Mutex
	targets  map[uint64]CancelTarget
	sessions map[uint64]func()
	nodeID   uint16
	slotSeq  atomic.Uint32
}

func NewCancelRegistry() *CancelRegistry {
	return &CancelRegistry{
		targets:  make(map[uint64]CancelTarget),
		sessions: make(map[uint64]func()),
		nodeID:   1,
	}
}

// SetNodeID configures the 12-bit gateway node ID (1..4095) encoded into gwPID[31:20].
func (r *CancelRegistry) SetNodeID(nodeID uint16) {
	if r == nil {
		return
	}
	id := nodeID & 0xFFF
	if id == 0 {
		id = 1
	}
	r.mu.Lock()
	r.nodeID = id
	r.mu.Unlock()
}

// NodeID returns the configured 12-bit gateway node ID.
func (r *CancelRegistry) NodeID() uint16 {
	if r == nil {
		return 1
	}
	r.mu.Lock()
	id := r.nodeID
	r.mu.Unlock()
	if id == 0 {
		return 1
	}
	return id
}

// AllocGWPID allocates a gateway-wide gwPID encoding nodeID[31:20] and localConnSlot[19:0].
func (r *CancelRegistry) AllocGWPID() uint32 {
	node := uint32(r.NodeID()) & 0xFFF
	slot := r.slotSeq.Add(1) & 0xFFFFF
	if slot == 0 {
		slot = r.slotSeq.Add(1) & 0xFFFFF
		if slot == 0 {
			slot = 1
		}
	}
	return (node << 20) | slot
}

func cancelKey(pid, secret uint32) uint64 {
	return (uint64(pid) << 32) | uint64(secret)
}

func (r *CancelRegistry) Register(gwPID, gwSecret uint32, target CancelTarget) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.targets[cancelKey(gwPID, gwSecret)] = target
}

func (r *CancelRegistry) Unregister(gwPID, gwSecret uint32) {
	r.mu.Lock()
	defer r.mu.Unlock()
	delete(r.targets, cancelKey(gwPID, gwSecret))
}

func (r *CancelRegistry) RegisterSession(gwPID, gwSecret uint32, cancelFn func()) {
	if r == nil || cancelFn == nil {
		return
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	r.sessions[cancelKey(gwPID, gwSecret)] = cancelFn
}

func (r *CancelRegistry) UnregisterSession(gwPID, gwSecret uint32) {
	if r == nil {
		return
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	delete(r.sessions, cancelKey(gwPID, gwSecret))
}

// CancelSession invokes the registered in-process cancel callback (e.g. to abort
// queued WriteGovernor/pooler admission) and returns true if a session was found.
func (r *CancelRegistry) CancelSession(gwPID, gwSecret uint32) bool {
	if r == nil {
		return false
	}
	r.mu.Lock()
	fn := r.sessions[cancelKey(gwPID, gwSecret)]
	r.mu.Unlock()
	if fn != nil {
		fn()
		return true
	}
	return false
}

func (r *CancelRegistry) Lookup(gwPID, gwSecret uint32) (CancelTarget, bool) {
	r.mu.Lock()
	defer r.mu.Unlock()
	t, ok := r.targets[cancelKey(gwPID, gwSecret)]
	return t, ok
}

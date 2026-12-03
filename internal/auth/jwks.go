package auth

import (
	"context"
	"crypto"
	"crypto/ecdh"
	"crypto/ecdsa"
	"crypto/ed25519"
	"crypto/elliptic"
	"crypto/rsa"
	"crypto/sha256"
	"crypto/sha512"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"hash"
	"io"
	"math/big"
	"net/http"
	"net/url"
	"strings"
	"sync"
	"time"

	"github.com/Mahadi-rsio/air/internal/tenant"
	"golang.org/x/sync/singleflight"
)

const (
	defaultJWKSCacheTTL       = 5 * time.Minute
	defaultJWKSRefreshTimeout = 5 * time.Second
	defaultJWTClockSkew       = 30 * time.Second
	defaultMinRefreshInterval = 10 * time.Second
	maxJWKSBodyBytes          = 1 << 20 // 1 MiB
)

var (
	ErrInvalidToken      = errors.New("invalid jwt")
	ErrTokenExpired      = errors.New("jwt expired")
	ErrTokenNotYetValid  = errors.New("jwt not yet valid")
	ErrInvalidIssuer     = errors.New("invalid jwt issuer")
	ErrInvalidAudience   = errors.New("invalid jwt audience")
	ErrInvalidAccountID  = errors.New("invalid jwt account_id")
	ErrKeyNotFound       = errors.New("jwks key not found")
	ErrUnsupportedAlg    = errors.New("unsupported jwt algorithm")
	ErrInvalidSignature  = errors.New("invalid jwt signature")
	ErrJWKSFetchFailed   = errors.New("jwks fetch failed")
)

// JWKSConfig configures remote JWKS-based JWT verification.
type JWKSConfig struct {
	JWKSURL        string
	Issuer         string
	Audience       string
	AccountIDClaim string
	CacheTTL       time.Duration
	RefreshTimeout time.Duration
	ClockSkew      time.Duration
	HTTPClient     *http.Client
	Now            func() time.Time
}

// VerifiedClaims holds validated identity claims extracted from a JWT.
type VerifiedClaims struct {
	Subject   string
	AccountID string
	Issuer    string
	Audience  []string
	ExpiresAt time.Time
	Raw       map[string]any
}

type jwkEntry struct {
	kid string
	alg string
	use string
	kty string
	pub crypto.PublicKey
}

type jwksSnapshot struct {
	byKID     map[string]jwkEntry
	all       []jwkEntry
	fetchedAt time.Time
}

// JWKSVerifier verifies JWTs against a remote JWKS endpoint with in-memory caching
// and singleflight-coalesced key rotation refreshes.
type JWKSVerifier struct {
	cfg        JWKSConfig
	httpClient *http.Client
	nowFn      func() time.Time
	sf         singleflight.Group

	mu    sync.RWMutex
	cache *jwksSnapshot
}

// NewJWKSVerifier constructs a JWKSVerifier from cfg.
func NewJWKSVerifier(cfg JWKSConfig) (*JWKSVerifier, error) {
	rawURL := strings.TrimSpace(cfg.JWKSURL)
	if rawURL == "" {
		return nil, errors.New("jwks url is required")
	}
	parsed, err := url.Parse(rawURL)
	if err != nil || (parsed.Scheme != "http" && parsed.Scheme != "https") || parsed.Host == "" {
		return nil, fmt.Errorf("invalid jwks url %q", cfg.JWKSURL)
	}
	cfg.JWKSURL = rawURL
	cfg.Issuer = strings.TrimSpace(cfg.Issuer)
	cfg.Audience = strings.TrimSpace(cfg.Audience)
	cfg.AccountIDClaim = strings.TrimSpace(cfg.AccountIDClaim)
	if cfg.CacheTTL <= 0 {
		cfg.CacheTTL = defaultJWKSCacheTTL
	}
	if cfg.RefreshTimeout <= 0 {
		cfg.RefreshTimeout = defaultJWKSRefreshTimeout
	}
	if cfg.ClockSkew < 0 {
		cfg.ClockSkew = 0
	} else if cfg.ClockSkew == 0 {
		cfg.ClockSkew = defaultJWTClockSkew
	}
	client := cfg.HTTPClient
	if client == nil {
		client = &http.Client{Timeout: cfg.RefreshTimeout}
	}
	nowFn := cfg.Now
	if nowFn == nil {
		nowFn = time.Now
	}
	return &JWKSVerifier{
		cfg:        cfg,
		httpClient: client,
		nowFn:      nowFn,
	}, nil
}

// LooksLikeJWT returns true if token has three non-empty dot-separated segments.
func LooksLikeJWT(token string) bool {
	token = strings.TrimSpace(token)
	first := strings.IndexByte(token, '.')
	if first <= 0 {
		return false
	}
	rest := token[first+1:]
	second := strings.IndexByte(rest, '.')
	if second <= 0 || second == len(rest)-1 {
		return false
	}
	return strings.IndexByte(rest[second+1:], '.') < 0
}

type jwtHeader struct {
	Alg string `json:"alg"`
	Kid string `json:"kid"`
	Typ string `json:"typ"`
}

// Verify parses, validates, and verifies a compact JWS JWT against the remote JWKS.
func (v *JWKSVerifier) Verify(ctx context.Context, rawToken string) (*VerifiedClaims, error) {
	rawToken = strings.TrimSpace(rawToken)
	parts := strings.Split(rawToken, ".")
	if len(parts) != 3 || parts[0] == "" || parts[1] == "" || parts[2] == "" {
		return nil, ErrInvalidToken
	}

	headerBytes, err := base64.RawURLEncoding.DecodeString(parts[0])
	if err != nil {
		return nil, fmt.Errorf("%w: invalid header encoding", ErrInvalidToken)
	}
	var hdr jwtHeader
	if err := json.Unmarshal(headerBytes, &hdr); err != nil {
		return nil, fmt.Errorf("%w: invalid header json", ErrInvalidToken)
	}
	if !isSupportedAlg(hdr.Alg) {
		return nil, fmt.Errorf("%w: %q", ErrUnsupportedAlg, hdr.Alg)
	}

	payloadBytes, err := base64.RawURLEncoding.DecodeString(parts[1])
	if err != nil {
		return nil, fmt.Errorf("%w: invalid payload encoding", ErrInvalidToken)
	}
	dec := json.NewDecoder(strings.NewReader(string(payloadBytes)))
	dec.UseNumber()
	var rawClaims map[string]any
	if err := dec.Decode(&rawClaims); err != nil || rawClaims == nil {
		return nil, fmt.Errorf("%w: invalid payload json", ErrInvalidToken)
	}

	sigBytes, err := base64.RawURLEncoding.DecodeString(parts[2])
	if err != nil {
		return nil, fmt.Errorf("%w: invalid signature encoding", ErrInvalidToken)
	}

	key, err := v.resolveKey(ctx, hdr.Kid, hdr.Alg)
	if err != nil {
		return nil, err
	}

	signingInput := []byte(parts[0] + "." + parts[1])
	if err := verifySignature(hdr.Alg, key.pub, signingInput, sigBytes); err != nil {
		return nil, err
	}

	return v.validateClaims(rawClaims)
}

func (v *JWKSVerifier) resolveKey(ctx context.Context, kid, alg string) (jwkEntry, error) {
	now := v.nowFn()
	v.mu.RLock()
	snap := v.cache
	v.mu.RUnlock()

	if snap != nil && now.Sub(snap.fetchedAt) < v.cfg.CacheTTL {
		if entry, ok := findMatchingKey(snap, kid, alg); ok {
			return entry, nil
		}
		// Unknown kid: rate-limit forced refresh to avoid DoS on random kids.
		if kid == "" || now.Sub(snap.fetchedAt) < defaultMinRefreshInterval {
			return jwkEntry{}, ErrKeyNotFound
		}
	}

	snap, err := v.refresh(ctx)
	if err != nil {
		return jwkEntry{}, err
	}
	if entry, ok := findMatchingKey(snap, kid, alg); ok {
		return entry, nil
	}
	return jwkEntry{}, ErrKeyNotFound
}

func findMatchingKey(snap *jwksSnapshot, kid, alg string) (jwkEntry, bool) {
	if snap == nil {
		return jwkEntry{}, false
	}
	if kid != "" {
		entry, ok := snap.byKID[kid]
		if !ok || !entryCompatibleWithAlg(entry, alg) {
			return jwkEntry{}, false
		}
		return entry, true
	}
	var matched jwkEntry
	count := 0
	for _, entry := range snap.all {
		if entryCompatibleWithAlg(entry, alg) {
			matched = entry
			count++
		}
	}
	if count == 1 {
		return matched, true
	}
	return jwkEntry{}, false
}

func entryCompatibleWithAlg(entry jwkEntry, alg string) bool {
	if entry.use != "" && entry.use != "sig" {
		return false
	}
	if entry.alg != "" && entry.alg != alg {
		return false
	}
	switch {
	case strings.HasPrefix(alg, "RS"), strings.HasPrefix(alg, "PS"):
		_, ok := entry.pub.(*rsa.PublicKey)
		return ok
	case strings.HasPrefix(alg, "ES"):
		_, ok := entry.pub.(*ecdsa.PublicKey)
		return ok
	case alg == "EdDSA":
		_, ok := entry.pub.(ed25519.PublicKey)
		return ok
	default:
		return false
	}
}

func (v *JWKSVerifier) refresh(ctx context.Context) (*jwksSnapshot, error) {
	res, err, _ := v.sf.Do("jwks-refresh", func() (any, error) {
		reqCtx, cancel := context.WithTimeout(ctx, v.cfg.RefreshTimeout)
		defer cancel()

		req, err := http.NewRequestWithContext(reqCtx, http.MethodGet, v.cfg.JWKSURL, nil)
		if err != nil {
			return nil, fmt.Errorf("%w: %v", ErrJWKSFetchFailed, err)
		}
		req.Header.Set("Accept", "application/json")

		resp, err := v.httpClient.Do(req)
		if err != nil {
			return nil, fmt.Errorf("%w: %v", ErrJWKSFetchFailed, err)
		}
		defer func() {
			_, _ = io.Copy(io.Discard, resp.Body)
			_ = resp.Body.Close()
		}()
		if resp.StatusCode != http.StatusOK {
			return nil, fmt.Errorf("%w: status %d", ErrJWKSFetchFailed, resp.StatusCode)
		}

		body, err := io.ReadAll(io.LimitReader(resp.Body, maxJWKSBodyBytes))
		if err != nil {
			return nil, fmt.Errorf("%w: %v", ErrJWKSFetchFailed, err)
		}
		snap, err := parseJWKS(body, v.nowFn())
		if err != nil {
			return nil, fmt.Errorf("%w: %v", ErrJWKSFetchFailed, err)
		}

		v.mu.Lock()
		v.cache = snap
		v.mu.Unlock()
		return snap, nil
	})
	if err != nil {
		return nil, err
	}
	return res.(*jwksSnapshot), nil
}

type rawJWKS struct {
	Keys []rawJWK `json:"keys"`
}

type rawJWK struct {
	Kty string `json:"kty"`
	Kid string `json:"kid"`
	Use string `json:"use"`
	Alg string `json:"alg"`
	// RSA
	N string `json:"n"`
	E string `json:"e"`
	// EC / OKP
	Crv string `json:"crv"`
	X   string `json:"x"`
	Y   string `json:"y"`
}

func parseJWKS(data []byte, fetchedAt time.Time) (*jwksSnapshot, error) {
	var doc rawJWKS
	if err := json.Unmarshal(data, &doc); err != nil {
		return nil, err
	}
	snap := &jwksSnapshot{
		byKID:     make(map[string]jwkEntry, len(doc.Keys)),
		all:       make([]jwkEntry, 0, len(doc.Keys)),
		fetchedAt: fetchedAt,
	}
	for _, k := range doc.Keys {
		if k.Use != "" && k.Use != "sig" {
			continue
		}
		pub, err := parseJWKPublicKey(k)
		if err != nil {
			continue
		}
		entry := jwkEntry{
			kid: k.Kid,
			alg: k.Alg,
			use: k.Use,
			kty: k.Kty,
			pub: pub,
		}
		if k.Kid != "" {
			snap.byKID[k.Kid] = entry
		}
		snap.all = append(snap.all, entry)
	}
	if len(snap.all) == 0 {
		return nil, errors.New("jwks contains no usable signing keys")
	}
	return snap, nil
}

func parseJWKPublicKey(k rawJWK) (crypto.PublicKey, error) {
	switch k.Kty {
	case "RSA":
		nBytes, err := base64.RawURLEncoding.DecodeString(k.N)
		if err != nil || len(nBytes) == 0 {
			return nil, errors.New("invalid rsa n")
		}
		eBytes, err := base64.RawURLEncoding.DecodeString(k.E)
		if err != nil || len(eBytes) == 0 {
			return nil, errors.New("invalid rsa e")
		}
		n := new(big.Int).SetBytes(nBytes)
		eInt := new(big.Int).SetBytes(eBytes)
		if !eInt.IsInt64() {
			return nil, errors.New("rsa exponent overflow")
		}
		e := int(eInt.Int64())
		if e < 3 || n.BitLen() < 2048 {
			return nil, errors.New("weak or invalid rsa key")
		}
		return &rsa.PublicKey{N: n, E: e}, nil

	case "EC":
		var curve elliptic.Curve
		var ecdhCurve ecdh.Curve
		var coordSize int
		switch k.Crv {
		case "P-256":
			curve = elliptic.P256()
			ecdhCurve = ecdh.P256()
			coordSize = 32
		case "P-384":
			curve = elliptic.P384()
			ecdhCurve = ecdh.P384()
			coordSize = 48
		case "P-521":
			curve = elliptic.P521()
			ecdhCurve = ecdh.P521()
			coordSize = 66
		default:
			return nil, fmt.Errorf("unsupported ec curve %q", k.Crv)
		}
		xBytes, err := base64.RawURLEncoding.DecodeString(k.X)
		if err != nil || len(xBytes) == 0 || len(xBytes) > coordSize {
			return nil, errors.New("invalid ec x")
		}
		yBytes, err := base64.RawURLEncoding.DecodeString(k.Y)
		if err != nil || len(yBytes) == 0 || len(yBytes) > coordSize {
			return nil, errors.New("invalid ec y")
		}
		uncompressed := make([]byte, 1+2*coordSize)
		uncompressed[0] = 0x04
		copy(uncompressed[1+coordSize-len(xBytes):1+coordSize], xBytes)
		copy(uncompressed[1+2*coordSize-len(yBytes):], yBytes)
		if _, err := ecdhCurve.NewPublicKey(uncompressed); err != nil {
			return nil, fmt.Errorf("ec point not on curve: %w", err)
		}
		return &ecdsa.PublicKey{
			Curve: curve,
			X:     new(big.Int).SetBytes(xBytes),
			Y:     new(big.Int).SetBytes(yBytes),
		}, nil

	case "OKP":
		if k.Crv != "Ed25519" {
			return nil, fmt.Errorf("unsupported okp curve %q", k.Crv)
		}
		xBytes, err := base64.RawURLEncoding.DecodeString(k.X)
		if err != nil || len(xBytes) != ed25519.PublicKeySize {
			return nil, errors.New("invalid ed25519 key")
		}
		return ed25519.PublicKey(xBytes), nil

	default:
		return nil, fmt.Errorf("unsupported jwk kty %q", k.Kty)
	}
}

func isSupportedAlg(alg string) bool {
	switch alg {
	case "RS256", "RS384", "RS512",
		"PS256", "PS384", "PS512",
		"ES256", "ES384", "ES512",
		"EdDSA":
		return true
	default:
		return false
	}
}

func verifySignature(alg string, pub crypto.PublicKey, signingInput, sig []byte) error {
	switch alg {
	case "RS256", "RS384", "RS512":
		rsaPub, ok := pub.(*rsa.PublicKey)
		if !ok {
			return ErrInvalidSignature
		}
		h, digest := hashForAlg(alg, signingInput)
		if err := rsa.VerifyPKCS1v15(rsaPub, h, digest, sig); err != nil {
			return ErrInvalidSignature
		}
		return nil

	case "PS256", "PS384", "PS512":
		rsaPub, ok := pub.(*rsa.PublicKey)
		if !ok {
			return ErrInvalidSignature
		}
		h, digest := hashForAlg(alg, signingInput)
		if err := rsa.VerifyPSS(rsaPub, h, digest, sig, &rsa.PSSOptions{SaltLength: rsa.PSSSaltLengthEqualsHash}); err != nil {
			return ErrInvalidSignature
		}
		return nil

	case "ES256", "ES384", "ES512":
		ecPub, ok := pub.(*ecdsa.PublicKey)
		if !ok {
			return ErrInvalidSignature
		}
		var expectedCurve elliptic.Curve
		var coordSize int
		switch alg {
		case "ES256":
			expectedCurve = elliptic.P256()
			coordSize = 32
		case "ES384":
			expectedCurve = elliptic.P384()
			coordSize = 48
		case "ES512":
			expectedCurve = elliptic.P521()
			coordSize = 66
		}
		if ecPub.Curve != expectedCurve || len(sig) != 2*coordSize {
			return ErrInvalidSignature
		}
		r := new(big.Int).SetBytes(sig[:coordSize])
		s := new(big.Int).SetBytes(sig[coordSize:])
		_, digest := hashForAlg(alg, signingInput)
		if !ecdsa.Verify(ecPub, digest, r, s) {
			return ErrInvalidSignature
		}
		return nil

	case "EdDSA":
		edPub, ok := pub.(ed25519.PublicKey)
		if !ok || !ed25519.Verify(edPub, signingInput, sig) {
			return ErrInvalidSignature
		}
		return nil

	default:
		return ErrUnsupportedAlg
	}
}

func hashForAlg(alg string, data []byte) (crypto.Hash, []byte) {
	var ch crypto.Hash
	var h hash.Hash
	switch alg {
	case "RS256", "PS256", "ES256":
		ch = crypto.SHA256
		h = sha256.New()
	case "RS384", "PS384", "ES384":
		ch = crypto.SHA384
		h = sha512.New384()
	case "RS512", "PS512", "ES512":
		ch = crypto.SHA512
		h = sha512.New()
	}
	h.Write(data)
	return ch, h.Sum(nil)
}

func (v *JWKSVerifier) validateClaims(raw map[string]any) (*VerifiedClaims, error) {
	now := v.nowFn()

	expUnix, ok, err := extractNumericDate(raw, "exp")
	if err != nil || !ok {
		return nil, fmt.Errorf("%w: missing or invalid exp", ErrInvalidToken)
	}
	expTime := time.Unix(expUnix, 0)
	if !now.Add(-v.cfg.ClockSkew).Before(expTime) {
		return nil, ErrTokenExpired
	}

	if nbfUnix, hasNbf, err := extractNumericDate(raw, "nbf"); err != nil {
		return nil, fmt.Errorf("%w: invalid nbf", ErrInvalidToken)
	} else if hasNbf && now.Add(v.cfg.ClockSkew).Before(time.Unix(nbfUnix, 0)) {
		return nil, ErrTokenNotYetValid
	}

	iss, _ := raw["iss"].(string)
	if v.cfg.Issuer != "" && iss != v.cfg.Issuer {
		return nil, ErrInvalidIssuer
	}

	aud := extractAudience(raw["aud"])
	if v.cfg.Audience != "" {
		matched := false
		for _, a := range aud {
			if a == v.cfg.Audience {
				matched = true
				break
			}
		}
		if !matched {
			return nil, ErrInvalidAudience
		}
	}

	sub, _ := raw["sub"].(string)
	accountID := v.extractAccountID(raw, sub)
	if err := tenant.ValidateAccountID(accountID); err != nil {
		return nil, fmt.Errorf("%w: %v", ErrInvalidAccountID, err)
	}

	return &VerifiedClaims{
		Subject:   sub,
		AccountID: accountID,
		Issuer:    iss,
		Audience:  aud,
		ExpiresAt: expTime,
		Raw:       raw,
	}, nil
}

func (v *JWKSVerifier) extractAccountID(raw map[string]any, sub string) string {
	if v.cfg.AccountIDClaim != "" {
		s, _ := raw[v.cfg.AccountIDClaim].(string)
		return strings.TrimSpace(s)
	}
	if s, ok := raw["account_id"].(string); ok && strings.TrimSpace(s) != "" {
		return strings.TrimSpace(s)
	}
	return strings.TrimSpace(sub)
}

func extractNumericDate(raw map[string]any, key string) (int64, bool, error) {
	val, exists := raw[key]
	if !exists {
		return 0, false, nil
	}
	switch n := val.(type) {
	case json.Number:
		if i, err := n.Int64(); err == nil {
			return i, true, nil
		}
		f, err := n.Float64()
		if err != nil {
			return 0, false, err
		}
		return int64(f), true, nil
	case float64:
		return int64(n), true, nil
	default:
		return 0, false, errors.New("non-numeric claim")
	}
}

func extractAudience(val any) []string {
	switch a := val.(type) {
	case string:
		if a == "" {
			return nil
		}
		return []string{a}
	case []any:
		out := make([]string, 0, len(a))
		for _, item := range a {
			if s, ok := item.(string); ok && s != "" {
				out = append(out, s)
			}
		}
		return out
	default:
		return nil
	}
}

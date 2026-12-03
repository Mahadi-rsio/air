package auth

import (
	"context"
	"crypto"
	"crypto/ecdsa"
	"crypto/ed25519"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/rsa"
	"crypto/sha256"
	"encoding/base64"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"
	"time"
)

func signJWT(t *testing.T, alg, kid string, priv any, claims map[string]any) string {
	t.Helper()
	hdr := map[string]string{"alg": alg, "typ": "JWT"}
	if kid != "" {
		hdr["kid"] = kid
	}
	hdrJSON, err := json.Marshal(hdr)
	if err != nil {
		t.Fatal(err)
	}
	payloadJSON, err := json.Marshal(claims)
	if err != nil {
		t.Fatal(err)
	}
	signingInput := base64.RawURLEncoding.EncodeToString(hdrJSON) + "." + base64.RawURLEncoding.EncodeToString(payloadJSON)

	var sig []byte
	switch alg {
	case "RS256":
		sum := sha256.Sum256([]byte(signingInput))
		sig, err = rsa.SignPKCS1v15(rand.Reader, priv.(*rsa.PrivateKey), crypto.SHA256, sum[:])
	case "PS256":
		sum := sha256.Sum256([]byte(signingInput))
		sig, err = rsa.SignPSS(rand.Reader, priv.(*rsa.PrivateKey), crypto.SHA256, sum[:], &rsa.PSSOptions{SaltLength: rsa.PSSSaltLengthEqualsHash})
	case "ES256":
		sum := sha256.Sum256([]byte(signingInput))
		r, s, signErr := ecdsa.Sign(rand.Reader, priv.(*ecdsa.PrivateKey), sum[:])
		if signErr != nil {
			t.Fatal(signErr)
		}
		sig = make([]byte, 64)
		r.FillBytes(sig[:32])
		s.FillBytes(sig[32:])
	case "EdDSA":
		sig = ed25519.Sign(priv.(ed25519.PrivateKey), []byte(signingInput))
	case "none":
		sig = []byte("fake")
	default:
		t.Fatalf("unsupported test alg %s", alg)
	}
	if err != nil {
		t.Fatal(err)
	}
	return signingInput + "." + base64.RawURLEncoding.EncodeToString(sig)
}

func rsaToJWK(kid, alg string, pub *rsa.PublicKey) rawJWK {
	eBytes := make([]byte, 4)
	e := pub.E
	i := 4
	for e > 0 {
		i--
		eBytes[i] = byte(e)
		e >>= 8
	}
	return rawJWK{
		Kty: "RSA",
		Kid: kid,
		Use: "sig",
		Alg: alg,
		N:   base64.RawURLEncoding.EncodeToString(pub.N.Bytes()),
		E:   base64.RawURLEncoding.EncodeToString(eBytes[i:]),
	}
}

func ecToJWK(kid, alg string, pub *ecdsa.PublicKey) rawJWK {
	xBytes := make([]byte, 32)
	yBytes := make([]byte, 32)
	pub.X.FillBytes(xBytes)
	pub.Y.FillBytes(yBytes)
	return rawJWK{
		Kty: "EC",
		Kid: kid,
		Use: "sig",
		Alg: alg,
		Crv: "P-256",
		X:   base64.RawURLEncoding.EncodeToString(xBytes),
		Y:   base64.RawURLEncoding.EncodeToString(yBytes),
	}
}

func edToJWK(kid string, pub ed25519.PublicKey) rawJWK {
	return rawJWK{
		Kty: "OKP",
		Kid: kid,
		Use: "sig",
		Alg: "EdDSA",
		Crv: "Ed25519",
		X:   base64.RawURLEncoding.EncodeToString(pub),
	}
}

func TestLooksLikeJWT(t *testing.T) {
	if !LooksLikeJWT("aaa.bbb.ccc") {
		t.Fatal("expected aaa.bbb.ccc to look like JWT")
	}
	for _, s := range []string{"", "air_live_1234567890", "a.b", "a.b.", ".b.c", "a..c", "a.b.c.d"} {
		if LooksLikeJWT(s) {
			t.Fatalf("expected %q not to look like JWT", s)
		}
	}
}

func TestJWKSVerifier_AlgorithmsAndCaching(t *testing.T) {
	rsaKey, err := rsa.GenerateKey(rand.Reader, 2048)
	if err != nil {
		t.Fatal(err)
	}
	ecKey, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	edPub, edPriv, err := ed25519.GenerateKey(rand.Reader)
	if err != nil {
		t.Fatal(err)
	}

	var hits atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		hits.Add(1)
		_ = json.NewEncoder(w).Encode(rawJWKS{
			Keys: []rawJWK{
				rsaToJWK("rsa-1", "RS256", &rsaKey.PublicKey),
				rsaToJWK("pss-1", "PS256", &rsaKey.PublicKey),
				ecToJWK("ec-1", "ES256", &ecKey.PublicKey),
				edToJWK("ed-1", edPub),
			},
		})
	}))
	defer srv.Close()

	now := time.Unix(1700000000, 0)
	v, err := NewJWKSVerifier(JWKSConfig{
		JWKSURL:  srv.URL,
		Issuer:   "https://auth.example.com",
		Audience: "air-control",
		Now:      func() time.Time { return now },
	})
	if err != nil {
		t.Fatal(err)
	}

	baseClaims := map[string]any{
		"iss":        "https://auth.example.com",
		"aud":        []string{"other", "air-control"},
		"sub":        "user_123",
		"account_id": "acct_alpha",
		"exp":        now.Add(5 * time.Minute).Unix(),
		"nbf":        now.Add(-1 * time.Minute).Unix(),
	}

	for _, tc := range []struct {
		alg  string
		kid  string
		priv any
	}{
		{"RS256", "rsa-1", rsaKey},
		{"PS256", "pss-1", rsaKey},
		{"ES256", "ec-1", ecKey},
		{"EdDSA", "ed-1", edPriv},
	} {
		tok := signJWT(t, tc.alg, tc.kid, tc.priv, baseClaims)
		claims, err := v.Verify(context.Background(), tok)
		if err != nil {
			t.Fatalf("Verify(%s): %v", tc.alg, err)
		}
		if claims.AccountID != "acct_alpha" {
			t.Fatalf("AccountID = %q, want acct_alpha", claims.AccountID)
		}
	}

	if hits.Load() != 1 {
		t.Fatalf("expected 1 JWKS HTTP fetch due to caching, got %d", hits.Load())
	}
}

func TestJWKSVerifier_KeyRotationAndClaimsValidation(t *testing.T) {
	key1, _ := rsa.GenerateKey(rand.Reader, 2048)
	key2, _ := rsa.GenerateKey(rand.Reader, 2048)

	var rotate atomic.Bool
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		keys := []rawJWK{rsaToJWK("k1", "RS256", &key1.PublicKey)}
		if rotate.Load() {
			keys = append(keys, rsaToJWK("k2", "RS256", &key2.PublicKey))
		}
		_ = json.NewEncoder(w).Encode(rawJWKS{Keys: keys})
	}))
	defer srv.Close()

	now := time.Unix(1700000000, 0)
	v, err := NewJWKSVerifier(JWKSConfig{
		JWKSURL:   srv.URL,
		Issuer:    "https://issuer.test",
		Audience:  "air",
		ClockSkew: 10 * time.Second,
		Now:       func() time.Time { return now },
	})
	if err != nil {
		t.Fatal(err)
	}

	// Prime cache with k1.
	tok1 := signJWT(t, "RS256", "k1", key1, map[string]any{
		"iss": "https://issuer.test",
		"aud": "air",
		"sub": "acct_one",
		"exp": now.Add(time.Minute).Unix(),
	})
	claims, err := v.Verify(context.Background(), tok1)
	if err != nil {
		t.Fatalf("Verify k1: %v", err)
	}
	if claims.AccountID != "acct_one" {
		t.Fatalf("AccountID = %q, want acct_one", claims.AccountID)
	}

	// Rotate to k2 and advance clock past minRefreshInterval.
	rotate.Store(true)
	now = now.Add(15 * time.Second)
	tok2 := signJWT(t, "RS256", "k2", key2, map[string]any{
		"iss": "https://issuer.test",
		"aud": "air",
		"sub": "acct_two",
		"exp": now.Add(time.Minute).Unix(),
	})
	claims2, err := v.Verify(context.Background(), tok2)
	if err != nil {
		t.Fatalf("Verify k2 after rotation: %v", err)
	}
	if claims2.AccountID != "acct_two" {
		t.Fatalf("AccountID = %q, want acct_two", claims2.AccountID)
	}

	// Expired token.
	expTok := signJWT(t, "RS256", "k2", key2, map[string]any{
		"iss": "https://issuer.test",
		"aud": "air",
		"sub": "acct_two",
		"exp": now.Add(-30 * time.Second).Unix(),
	})
	if _, err := v.Verify(context.Background(), expTok); !errors.Is(err, ErrTokenExpired) {
		t.Fatalf("expected ErrTokenExpired, got %v", err)
	}

	// Wrong issuer.
	badIssTok := signJWT(t, "RS256", "k2", key2, map[string]any{
		"iss": "https://evil.test",
		"aud": "air",
		"sub": "acct_two",
		"exp": now.Add(time.Minute).Unix(),
	})
	if _, err := v.Verify(context.Background(), badIssTok); !errors.Is(err, ErrInvalidIssuer) {
		t.Fatalf("expected ErrInvalidIssuer, got %v", err)
	}

	// Wrong audience.
	badAudTok := signJWT(t, "RS256", "k2", key2, map[string]any{
		"iss": "https://issuer.test",
		"aud": "wrong-aud",
		"sub": "acct_two",
		"exp": now.Add(time.Minute).Unix(),
	})
	if _, err := v.Verify(context.Background(), badAudTok); !errors.Is(err, ErrInvalidAudience) {
		t.Fatalf("expected ErrInvalidAudience, got %v", err)
	}

	// alg: none rejected.
	noneTok := signJWT(t, "none", "k2", nil, map[string]any{
		"iss": "https://issuer.test",
		"aud": "air",
		"sub": "acct_two",
		"exp": now.Add(time.Minute).Unix(),
	})
	if _, err := v.Verify(context.Background(), noneTok); !errors.Is(err, ErrUnsupportedAlg) {
		t.Fatalf("expected ErrUnsupportedAlg, got %v", err)
	}

	// Invalid account_id rejected.
	badAcctTok := signJWT(t, "RS256", "k2", key2, map[string]any{
		"iss": "https://issuer.test",
		"aud": "air",
		"sub": "../escape",
		"exp": now.Add(time.Minute).Unix(),
	})
	if _, err := v.Verify(context.Background(), badAcctTok); !errors.Is(err, ErrInvalidAccountID) {
		t.Fatalf("expected ErrInvalidAccountID, got %v", err)
	}

	// Tampered signature rejected.
	tampered := tok2[:len(tok2)-4] + "AAAA"
	if _, err := v.Verify(context.Background(), tampered); !errors.Is(err, ErrInvalidSignature) {
		t.Fatalf("expected ErrInvalidSignature, got %v", err)
	}
}

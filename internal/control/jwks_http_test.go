package control

import (
	"crypto"
	"crypto/rand"
	"crypto/rsa"
	"crypto/sha256"
	"encoding/base64"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/Mahadi-rsio/air/internal/auth"
	"github.com/gin-gonic/gin"
)

func TestControlPlane_AuthMiddleware_RemoteJWKS(t *testing.T) {
	priv, err := rsa.GenerateKey(rand.Reader, 2048)
	if err != nil {
		t.Fatal(err)
	}

	jwksSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		eBytes := make([]byte, 4)
		e := priv.PublicKey.E
		i := 4
		for e > 0 {
			i--
			eBytes[i] = byte(e)
			e >>= 8
		}
		_ = json.NewEncoder(w).Encode(map[string]any{
			"keys": []map[string]any{
				{
					"kty": "RSA",
					"kid": "test-kid",
					"use": "sig",
					"alg": "RS256",
					"n":   base64.RawURLEncoding.EncodeToString(priv.PublicKey.N.Bytes()),
					"e":   base64.RawURLEncoding.EncodeToString(eBytes[i:]),
				},
			},
		})
	}))
	defer jwksSrv.Close()

	verifier, err := auth.NewJWKSVerifier(auth.JWKSConfig{
		JWKSURL:  jwksSrv.URL,
		Issuer:   "https://auth.air.test",
		Audience: "air-api",
	})
	if err != nil {
		t.Fatal(err)
	}

	cp := &ControlPlane{jwtVerifier: verifier}
	gin.SetMode(gin.TestMode)
	r := gin.New()
	r.GET("/v1/test", cp.authMiddleware(), func(c *gin.Context) {
		c.JSON(http.StatusOK, gin.H{"account_id": c.GetString(accountIDContextKey)})
	})

	sign := func(claims map[string]any) string {
		hdrJSON, _ := json.Marshal(map[string]string{"alg": "RS256", "typ": "JWT", "kid": "test-kid"})
		plJSON, _ := json.Marshal(claims)
		input := base64.RawURLEncoding.EncodeToString(hdrJSON) + "." + base64.RawURLEncoding.EncodeToString(plJSON)
		sum := sha256.Sum256([]byte(input))
		sig, signErr := rsa.SignPKCS1v15(rand.Reader, priv, crypto.SHA256, sum[:])
		if signErr != nil {
			t.Fatal(signErr)
		}
		return input + "." + base64.RawURLEncoding.EncodeToString(sig)
	}

	validTok := sign(map[string]any{
		"iss":        "https://auth.air.test",
		"aud":        "air-api",
		"account_id": "acct_jwt_1",
		"exp":        time.Now().Add(5 * time.Minute).Unix(),
	})

	// 1. Valid JWT succeeds and populates account_id.
	req := httptest.NewRequest(http.MethodGet, "/v1/test", nil)
	req.Header.Set("Authorization", "Bearer "+validTok)
	rec := httptest.NewRecorder()
	r.ServeHTTP(rec, req)
	if rec.Code != http.StatusOK {
		t.Fatalf("valid JWT status = %d, want 200 (%s)", rec.Code, rec.Body.String())
	}
	var body map[string]string
	if err := json.Unmarshal(rec.Body.Bytes(), &body); err != nil || body["account_id"] != "acct_jwt_1" {
		t.Fatalf("unexpected body: %s", rec.Body.String())
	}

	// 2. Mismatched X-Account-ID header is rejected with 403.
	req2 := httptest.NewRequest(http.MethodGet, "/v1/test", nil)
	req2.Header.Set("Authorization", "Bearer "+validTok)
	req2.Header.Set("X-Account-ID", "acct_other")
	rec2 := httptest.NewRecorder()
	r.ServeHTTP(rec2, req2)
	if rec2.Code != http.StatusForbidden {
		t.Fatalf("mismatched X-Account-ID status = %d, want 403", rec2.Code)
	}

	// 3. Expired JWT is rejected with 401 (without falling back to API key auth).
	expTok := sign(map[string]any{
		"iss":        "https://auth.air.test",
		"aud":        "air-api",
		"account_id": "acct_jwt_1",
		"exp":        time.Now().Add(-5 * time.Minute).Unix(),
	})
	req3 := httptest.NewRequest(http.MethodGet, "/v1/test", nil)
	req3.Header.Set("Authorization", "Bearer "+expTok)
	rec3 := httptest.NewRecorder()
	r.ServeHTTP(rec3, req3)
	if rec3.Code != http.StatusUnauthorized {
		t.Fatalf("expired JWT status = %d, want 401", rec3.Code)
	}

	// 4. Missing Authorization header is rejected with 401.
	req4 := httptest.NewRequest(http.MethodGet, "/v1/test", nil)
	rec4 := httptest.NewRecorder()
	r.ServeHTTP(rec4, req4)
	if rec4.Code != http.StatusUnauthorized {
		t.Fatalf("missing auth status = %d, want 401", rec4.Code)
	}
}

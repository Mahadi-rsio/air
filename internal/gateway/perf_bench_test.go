package gateway

import (
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/pem"
	"math/big"
	"os"
	"path/filepath"
	"testing"
	"time"
)

func BenchmarkP0_MeteringLogQuery(b *testing.B) {
	dir := b.TempDir()
	ml, err := NewMeteringLoggerWithOptions(MeteringLoggerOptions{
		LogDir:         dir,
		MaxFileBytes:   100 * 1024 * 1024,
		MaxSpoolBytes:  256 * 1024 * 1024,
		FlushInterval:  time.Hour,
		BillingEnabled: false,
		SyncOnWrite:    false,
	})
	if err != nil {
		b.Fatalf("NewMeteringLoggerWithOptions: %v", err)
	}
	entry := MeteringEntry{
		Date:           time.Now().UTC(),
		DBID:           "tenant_bench_1",
		BandwidthBytes: 2048,
		QueryTimeUs:    450,
		QueryType:      "SELECT",
	}

	b.ResetTimer()
	b.RunParallel(func(pb *testing.PB) {
		for pb.Next() {
			if err := ml.LogQueryErr(entry); err != nil {
				b.Fatalf("LogQueryErr: %v", err)
			}
		}
	})
}

func BenchmarkP1_IsSessionPinningSQL_Select(b *testing.B) {
	sql := "SELECT u.id, u.email, o.total FROM users u JOIN orders o ON o.user_id = u.id WHERE u.id = $1 ORDER BY o.created_at DESC LIMIT 20"
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		if IsSessionPinningSQL(sql) {
			b.Fatal("unexpected session pinning")
		}
	}
}

func BenchmarkP1_ClassifyWriteRequest_Utility(b *testing.B) {
	queries := []string{
		"SHOW server_version",
		"SHOW transaction_isolation",
		"SELECT 1",
		"SELECT id, name FROM users WHERE id = 42",
	}
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		_ = ClassifyWriteRequest(queries[i%len(queries)], false)
	}
}

func writeSelfSignedCertPEM(tb testing.TB, dir string) (string, string) {
	tb.Helper()
	priv, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		tb.Fatalf("GenerateKey: %v", err)
	}
	tmpl := &x509.Certificate{
		SerialNumber: big.NewInt(1),
		Subject:      pkix.Name{CommonName: "bench-localhost"},
		NotBefore:    time.Now().Add(-time.Hour),
		NotAfter:     time.Now().Add(time.Hour),
		KeyUsage:     x509.KeyUsageDigitalSignature | x509.KeyUsageCertSign,
		IsCA:         true,
	}
	der, err := x509.CreateCertificate(rand.Reader, tmpl, tmpl, &priv.PublicKey, priv)
	if err != nil {
		tb.Fatalf("CreateCertificate: %v", err)
	}
	certPath := filepath.Join(dir, "cert.pem")
	keyPath := filepath.Join(dir, "key.pem")
	if err := os.WriteFile(certPath, pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: der}), 0o600); err != nil {
		tb.Fatalf("write cert: %v", err)
	}
	keyDER, err := x509.MarshalECPrivateKey(priv)
	if err != nil {
		tb.Fatalf("MarshalECPrivateKey: %v", err)
	}
	if err := os.WriteFile(keyPath, pem.EncodeToMemory(&pem.Block{Type: "EC PRIVATE KEY", Bytes: keyDER}), 0o600); err != nil {
		tb.Fatalf("write key: %v", err)
	}
	return certPath, keyPath
}

func BenchmarkP1_BackendTLSConfig(b *testing.B) {
	dir := b.TempDir()
	certPath, keyPath := writeSelfSignedCertPEM(b, dir)
	cfg := Config{
		BackendTLSCA:   certPath,
		BackendTLSCert: certPath,
		BackendTLSKey:  keyPath,
	}
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		tlsCfg, err := cfg.BackendTLSConfig()
		if err != nil || tlsCfg == nil {
			b.Fatalf("BackendTLSConfig: %v", err)
		}
	}
}

package cell

import (
	"crypto/tls"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func writeConfs(t *testing.T) (string, string) {
	t.Helper()
	volDir := t.TempDir()
	ag, err := NewAgent(volDir, "/usr/lib/postgresql/17/bin", nil)
	if err != nil {
		t.Fatalf("NewAgent: %v", err)
	}
	defer ag.Close()
	id := "t_ssl_cfg"
	pgData := filepath.Join(volDir, "tenants", "active", id, "pgdata")
	if err := os.MkdirAll(pgData, 0o700); err != nil {
		t.Fatal(err)
	}
	if err := ag.WriteTenantConfigs(id); err != nil {
		t.Fatalf("WriteTenantConfigs: %v", err)
	}
	raw, err := os.ReadFile(filepath.Join(pgData, "postgresql.conf"))
	if err != nil {
		t.Fatal(err)
	}
	return pgData, string(raw)
}

func TestWriteTenantConfigsSSLOnGeneratedCert(t *testing.T) {
	t.Setenv("AIR_PG_SSL_CERT_FILE", "")
	t.Setenv("AIR_PG_SSL_KEY_FILE", "")
	pgData, conf := writeConfs(t)
	if strings.Contains(conf, "ssl = off") || !strings.Contains(conf, "ssl = on\n") {
		t.Fatalf("ssl not enabled:\n%s", conf)
	}
	crt, key := filepath.Join(pgData, "server.crt"), filepath.Join(pgData, "server.key")
	if !strings.Contains(conf, "ssl_cert_file = '"+crt+"'") || !strings.Contains(conf, "ssl_key_file = '"+key+"'") {
		t.Fatalf("cert/key paths missing:\n%s", conf)
	}
	st, err := os.Stat(key)
	if err != nil || st.Mode().Perm() != 0o600 {
		t.Fatalf("key stat %v %v", st, err)
	}
	if _, err := tls.LoadX509KeyPair(crt, key); err != nil {
		t.Fatalf("generated pair invalid: %v", err)
	}
}

func TestWriteTenantConfigsSSLOperatorCert(t *testing.T) {
	dir := t.TempDir()
	// reuse a generated pair as the "operator" pair
	c, k, err := ensureServerTLS(dir)
	if err != nil {
		t.Fatal(err)
	}
	t.Setenv("AIR_PG_SSL_CERT_FILE", c)
	t.Setenv("AIR_PG_SSL_KEY_FILE", k)
	_, conf := writeConfs(t)
	if !strings.Contains(conf, "ssl_cert_file = '"+c+"'") || !strings.Contains(conf, "ssl_key_file = '"+k+"'") {
		t.Fatalf("operator paths not used:\n%s", conf)
	}
}

func TestEnsureServerTLSPartialConfigFails(t *testing.T) {
	t.Setenv("AIR_PG_SSL_CERT_FILE", "/x.crt")
	t.Setenv("AIR_PG_SSL_KEY_FILE", "")
	if _, _, err := ensureServerTLS(t.TempDir()); err == nil {
		t.Fatal("expected error")
	}
}

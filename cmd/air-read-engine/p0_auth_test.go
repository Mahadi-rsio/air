package main

import (
	"bytes"
	"context"
	"encoding/binary"
	"fmt"
	"io"
	"net"
	"testing"
	"time"

	"github.com/Mahadi-rsio/air/internal/pb"
	"github.com/Mahadi-rsio/air/internal/readadapter"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
)

func buildPGStartupPacket(params map[string]string) []byte {
	var body bytes.Buffer
	_ = binary.Write(&body, binary.BigEndian, uint32(196608))
	for k, v := range params {
		body.WriteString(k)
		body.WriteByte(0)
		body.WriteString(v)
		body.WriteByte(0)
	}
	body.WriteByte(0)
	var pkt bytes.Buffer
	_ = binary.Write(&pkt, binary.BigEndian, uint32(4+body.Len()))
	pkt.Write(body.Bytes())
	return pkt.Bytes()
}

func buildPGPasswordPacket(pw string) []byte {
	var body bytes.Buffer
	body.WriteString(pw)
	body.WriteByte(0)
	var pkt bytes.Buffer
	pkt.WriteByte('p')
	_ = binary.Write(&pkt, binary.BigEndian, uint32(4+body.Len()))
	pkt.Write(body.Bytes())
	return pkt.Bytes()
}

func readPGPacket(t *testing.T, r io.Reader) (byte, []byte) {
	t.Helper()
	var hdr [5]byte
	if _, err := io.ReadFull(r, hdr[:]); err != nil {
		t.Fatalf("readPGPacket header: %v", err)
	}
	mlen := binary.BigEndian.Uint32(hdr[1:5])
	if mlen < 4 {
		t.Fatalf("invalid pg packet length %d", mlen)
	}
	body := make([]byte, mlen-4)
	if len(body) > 0 {
		if _, err := io.ReadFull(r, body); err != nil {
			t.Fatalf("readPGPacket body: %v", err)
		}
	}
	return hdr[0], body
}

func TestP0_C2_PGWireAuthAndNoAutoCreateTenant(t *testing.T) {
	srv, err := readadapter.NewSQLiteReadServer(readadapter.SQLiteServerConfig{
		ListenHost:    "127.0.0.1",
		PGPort:        0,
		DataDir:       t.TempDir(),
		InternalToken: "super-secret-token",
		EnforceAuth:   true,
	})
	if err != nil {
		t.Fatalf("NewSQLiteReadServer: %v", err)
	}
	if err := srv.Start(); err != nil {
		t.Fatalf("srv.Start: %v", err)
	}
	defer srv.Stop()

	if err := srv.EnsureTenantDB("t_provisioned"); err != nil {
		t.Fatalf("EnsureTenantDB: %v", err)
	}

	addr := fmt.Sprintf("127.0.0.1:%d", srv.Port())

	// 1. Wrong password via PG CleartextPassword challenge is rejected with 28P01.
	t.Run("reject_wrong_password", func(t *testing.T) {
		conn, err := net.DialTimeout("tcp", addr, 2*time.Second)
		if err != nil {
			t.Fatalf("dial: %v", err)
		}
		defer conn.Close()
		_ = conn.SetDeadline(time.Now().Add(2 * time.Second))

		if _, err := conn.Write(buildPGStartupPacket(map[string]string{
			"user":     "app",
			"database": "t_provisioned",
		})); err != nil {
			t.Fatalf("write startup: %v", err)
		}
		mtype, body := readPGPacket(t, conn)
		if mtype != 'R' || len(body) != 4 || binary.BigEndian.Uint32(body) != 3 {
			t.Fatalf("expected AuthenticationCleartextPassword ('R', 3), got %q %x", mtype, body)
		}
		if _, err := conn.Write(buildPGPasswordPacket("wrong-token")); err != nil {
			t.Fatalf("write password: %v", err)
		}
		mtype, body = readPGPacket(t, conn)
		if mtype != 'E' || !bytes.Contains(body, []byte("28P01")) {
			t.Fatalf("expected FATAL 28P01 ErrorResponse, got %q %q", mtype, string(body))
		}
	})

	// 2. Correct password succeeds, and unprovisioned tenant is rejected with 3D000 without auto-creation.
	t.Run("reject_unprovisioned_tenant", func(t *testing.T) {
		conn, err := net.DialTimeout("tcp", addr, 2*time.Second)
		if err != nil {
			t.Fatalf("dial: %v", err)
		}
		defer conn.Close()
		_ = conn.SetDeadline(time.Now().Add(2 * time.Second))

		if _, err := conn.Write(buildPGStartupPacket(map[string]string{
			"user":           "app",
			"database":       "t_unprovisioned",
			"internal_token": "super-secret-token",
		})); err != nil {
			t.Fatalf("write startup: %v", err)
		}
		mtype, body := readPGPacket(t, conn)
		if mtype != 'E' || !bytes.Contains(body, []byte("3D000")) {
			t.Fatalf("expected FATAL 3D000 for unprovisioned tenant, got %q %q", mtype, string(body))
		}
		for _, id := range srv.Tenants() {
			if id == "t_unprovisioned" {
				t.Fatalf("unprovisioned tenant was auto-created on PG-wire connect")
			}
		}
	})

	// 3. EnforceAuth=true with empty InternalToken fails closed (28000).
	t.Run("fail_closed_empty_token_when_enforced", func(t *testing.T) {
		srvNoTok, err := readadapter.NewSQLiteReadServer(readadapter.SQLiteServerConfig{
			ListenHost:  "127.0.0.1",
			PGPort:      0,
			DataDir:     t.TempDir(),
			EnforceAuth: true,
		})
		if err != nil {
			t.Fatalf("NewSQLiteReadServer: %v", err)
		}
		if err := srvNoTok.Start(); err != nil {
			t.Fatalf("srvNoTok.Start: %v", err)
		}
		defer srvNoTok.Stop()

		conn, err := net.DialTimeout("tcp", fmt.Sprintf("127.0.0.1:%d", srvNoTok.Port()), 2*time.Second)
		if err != nil {
			t.Fatalf("dial: %v", err)
		}
		defer conn.Close()
		_ = conn.SetDeadline(time.Now().Add(2 * time.Second))

		if _, err := conn.Write(buildPGStartupPacket(map[string]string{
			"user":     "app",
			"database": "postgres",
		})); err != nil {
			t.Fatalf("write startup: %v", err)
		}
		mtype, body := readPGPacket(t, conn)
		if mtype != 'E' || !bytes.Contains(body, []byte("28000")) {
			t.Fatalf("expected FATAL 28000 when EnforceAuth=true and InternalToken empty, got %q %q", mtype, string(body))
		}
	})
}

func TestP0_C2_GRPCFailClosedAndValidateTenantID(t *testing.T) {
	cfg := loadConfig([]string{
		"-data-dir", t.TempDir(),
		"-pg-port", "0",
	})
	re, err := NewSharedReadEngine(cfg)
	if err != nil {
		t.Fatalf("NewSharedReadEngine: %v", err)
	}
	if err := re.Start(); err != nil {
		t.Fatalf("Start: %v", err)
	}
	defer re.Stop()

	ctx := context.Background()

	// Empty internalToken fails closed unless allowInsecureNoAuth is true.
	svcClosed := &readEngineGRPCServer{re: re}
	if err := svcClosed.authorize(ctx); status.Code(err) != codes.Unauthenticated {
		t.Fatalf("expected Unauthenticated when internalToken empty, got %v", err)
	}

	svcOptIn := &readEngineGRPCServer{re: re, allowInsecureNoAuth: true}
	if err := svcOptIn.authorize(ctx); err != nil {
		t.Fatalf("expected nil with allowInsecureNoAuth=true, got %v", err)
	}

	svcToken := &readEngineGRPCServer{re: re, internalToken: "tok-123"}
	if err := svcToken.authorize(ctx); status.Code(err) != codes.Unauthenticated {
		t.Fatalf("expected Unauthenticated with missing metadata, got %v", err)
	}
	badCtx := metadata.NewIncomingContext(ctx, metadata.Pairs("x-air-internal-token", "wrong"))
	if err := svcToken.authorize(badCtx); status.Code(err) != codes.Unauthenticated {
		t.Fatalf("expected Unauthenticated with wrong token, got %v", err)
	}
	goodCtx := metadata.NewIncomingContext(ctx, metadata.Pairs("x-air-internal-token", "tok-123"))
	if err := svcToken.authorize(goodCtx); err != nil {
		t.Fatalf("expected nil with valid token, got %v", err)
	}

	// EnsureTenant, DeleteTenant, SyncTenant validate tenant IDs.
	for _, badID := range []string{"", "../escape", "bad;id"} {
		if _, err := svcToken.EnsureTenant(goodCtx, &pb.ReadEngineTenantRequest{TenantId: badID}); status.Code(err) != codes.InvalidArgument {
			t.Fatalf("EnsureTenant(%q): expected InvalidArgument, got %v", badID, err)
		}
		if _, err := svcToken.DeleteTenant(goodCtx, &pb.ReadEngineTenantRequest{TenantId: badID}); status.Code(err) != codes.InvalidArgument {
			t.Fatalf("DeleteTenant(%q): expected InvalidArgument, got %v", badID, err)
		}
		if _, err := svcToken.SyncTenant(goodCtx, &pb.SyncTenantRequest{TenantId: badID, Sql: "SELECT 1"}); status.Code(err) != codes.InvalidArgument {
			t.Fatalf("SyncTenant(%q): expected InvalidArgument, got %v", badID, err)
		}
	}
}

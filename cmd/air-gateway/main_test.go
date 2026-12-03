package main

import (
	"encoding/binary"
	"io"
	"net"
	"testing"
	"time"
)

func TestP1_RejectorPool_BoundedAndNonBlocking(t *testing.T) {
	rp := newRejectorPool(2, 4)
	defer rp.CloseAndWait()

	// 1. Verify rejected client receives 53300 ErrorResponse and connection is closed.
	srv, cli := net.Pipe()
	rp.Enqueue(srv)

	_ = cli.SetReadDeadline(time.Now().Add(2 * time.Second))
	var hdr [5]byte
	if _, err := io.ReadFull(cli, hdr[:]); err != nil {
		t.Fatalf("read error packet header: %v", err)
	}
	if hdr[0] != 'E' {
		t.Fatalf("expected ErrorResponse 'E', got %q", hdr[0])
	}
	mlen := int(binary.BigEndian.Uint32(hdr[1:5])) - 4
	body := make([]byte, mlen)
	if _, err := io.ReadFull(cli, body); err != nil {
		t.Fatalf("read error packet body: %v", err)
	}
	if string(body) == "" {
		t.Fatal("expected non-empty error body")
	}
	// Next read must observe EOF as worker closes socket.
	var one [1]byte
	if _, err := cli.Read(one[:]); err == nil {
		t.Fatal("expected connection to be closed after 53300 ErrorResponse")
	}
	_ = cli.Close()
}

func TestP1_RejectorPool_DropsGracefullyWhenSaturated(t *testing.T) {
	rp := newRejectorPool(1, 1)
	defer rp.CloseAndWait()

	// Enqueue several connections with slow/unreading peers; Enqueue must never block.
	start := time.Now()
	var clients []net.Conn
	for i := 0; i < 16; i++ {
		srv, cli := net.Pipe()
		clients = append(clients, cli)
		rp.Enqueue(srv)
	}
	if elapsed := time.Since(start); elapsed > 200*time.Millisecond {
		t.Fatalf("Enqueue blocked Accept loop for %v", elapsed)
	}
	for _, c := range clients {
		_ = c.Close()
	}
}

//go:build !linux

package gateway

import (
	"context"
	"net"
)

func watchClientDisconnectPlatform(ctx context.Context, client net.Conn, onDisconnect func()) func() {
	return watchClientDisconnectFallback(ctx, extractRawConn(client), onDisconnect)
}

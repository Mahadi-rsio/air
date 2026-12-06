package gateway

import (
	"context"
	"fmt"
	"time"

	"github.com/Mahadi-rsio/air/internal/meshtransport"
	"github.com/Mahadi-rsio/air/internal/pb"
	"google.golang.org/grpc"
	"google.golang.org/grpc/keepalive"
	"google.golang.org/grpc/metadata"
)

// ReadEngineGRPCClient connects air-gateway to air-read-engine over gRPC (ReadEngineService).
type ReadEngineGRPCClient struct {
	addr          string
	internalToken string
	conn          *grpc.ClientConn
	client        pb.ReadEngineServiceClient
}

// NewReadEngineGRPCClient dials air-read-engine over gRPC.
func NewReadEngineGRPCClient(addr string, internalToken ...string) (*ReadEngineGRPCClient, error) {
	if addr == "" {
		return nil, fmt.Errorf("read-engine gRPC address is required")
	}
	dialOption, err := meshtransport.DialOption(addr)
	if err != nil {
		return nil, err
	}
	conn, err := grpc.NewClient(addr, dialOption, grpc.WithKeepaliveParams(keepalive.ClientParameters{
		Time:                10 * time.Second,
		Timeout:             3 * time.Second,
		PermitWithoutStream: true,
	}))
	if err != nil {
		return nil, fmt.Errorf("dial read-engine gRPC %s: %w", addr, err)
	}
	var tok string
	if len(internalToken) > 0 {
		tok = internalToken[0]
	}
	return &ReadEngineGRPCClient{
		addr:          addr,
		internalToken: tok,
		conn:          conn,
		client:        pb.NewReadEngineServiceClient(conn),
	}, nil
}

func (c *ReadEngineGRPCClient) withAuth(ctx context.Context) context.Context {
	if c.internalToken == "" {
		return ctx
	}
	return metadata.AppendToOutgoingContext(ctx, "x-air-internal-token", c.internalToken)
}

// Health queries the ReadEngineService health and PG-wire endpoint.
func (c *ReadEngineGRPCClient) Health(ctx context.Context) (*pb.ReadEngineHealthResponse, error) {
	rctx, cancel := context.WithTimeout(c.withAuth(ctx), 3*time.Second)
	defer cancel()
	return c.client.Health(rctx, &pb.ReadEngineEmpty{})
}

// EnsureTenant ensures the tenant database is registered on air-read-engine.
func (c *ReadEngineGRPCClient) EnsureTenant(ctx context.Context, tenantID string) (*pb.ReadEngineTenantRouteResponse, error) {
	rctx, cancel := context.WithTimeout(c.withAuth(ctx), 5*time.Second)
	defer cancel()
	return c.client.EnsureTenant(rctx, &pb.ReadEngineTenantRequest{TenantId: tenantID})
}

// GetTenantRoute fetches the tenant route from air-read-engine.
func (c *ReadEngineGRPCClient) GetTenantRoute(ctx context.Context, tenantID string) (*pb.ReadEngineTenantRouteResponse, error) {
	rctx, cancel := context.WithTimeout(c.withAuth(ctx), 5*time.Second)
	defer cancel()
	return c.client.GetTenantRoute(rctx, &pb.ReadEngineTenantRequest{TenantId: tenantID})
}

// DeleteTenant removes the tenant namespace from air-read-engine.
func (c *ReadEngineGRPCClient) DeleteTenant(ctx context.Context, tenantID string) (*pb.ReadEngineStatusResponse, error) {
	rctx, cancel := context.WithTimeout(c.withAuth(ctx), 5*time.Second)
	defer cancel()
	return c.client.DeleteTenant(rctx, &pb.ReadEngineTenantRequest{TenantId: tenantID})
}

// ListTenants lists all tenant IDs registered on air-read-engine.
func (c *ReadEngineGRPCClient) ListTenants(ctx context.Context) (*pb.ReadEngineListTenantsResponse, error) {
	rctx, cancel := context.WithTimeout(c.withAuth(ctx), 5*time.Second)
	defer cancel()
	return c.client.ListTenants(rctx, &pb.ReadEngineEmpty{})
}

// SyncTenant triggers SQL or primary_conninfo sync for a tenant on air-read-engine.
func (c *ReadEngineGRPCClient) SyncTenant(ctx context.Context, tenantID, sql, lsn, primaryConninfo string) (*pb.ReadEngineStatusResponse, error) {
	rctx, cancel := context.WithTimeout(c.withAuth(ctx), 30*time.Second)
	defer cancel()
	return c.client.SyncTenant(rctx, &pb.SyncTenantRequest{
		TenantId:        tenantID,
		Sql:             sql,
		Lsn:             lsn,
		PrimaryConninfo: primaryConninfo,
	})
}

// StartLSNWatcher subscribes to WatchTenantLSNs on air-read-engine and invokes onUpdate
// whenever a tenant's replay/synced LSN advances, reconnecting with backoff on stream errors.
func (c *ReadEngineGRPCClient) StartLSNWatcher(ctx context.Context, onUpdate func(tenantID string, lsn uint64)) {
	if c == nil || c.client == nil || onUpdate == nil {
		return
	}
	if ctx == nil {
		ctx = context.Background()
	}
	go func() {
		backoff := 100 * time.Millisecond
		for {
			if ctx.Err() != nil {
				return
			}
			stream, err := c.client.WatchTenantLSNs(c.withAuth(ctx), &pb.ReadEngineEmpty{})
			if err != nil {
				select {
				case <-ctx.Done():
					return
				case <-time.After(backoff):
				}
				if backoff < 2*time.Second {
					backoff *= 2
				}
				continue
			}
			backoff = 100 * time.Millisecond
			for {
				upd, rerr := stream.Recv()
				if rerr != nil {
					break
				}
				if upd != nil && upd.GetTenantId() != "" && upd.GetLsn() > 0 {
					onUpdate(upd.GetTenantId(), upd.GetLsn())
				}
			}
		}
	}()
}

// Close closes the gRPC client connection.
func (c *ReadEngineGRPCClient) Close() error {
	if c.conn == nil {
		return nil
	}
	return c.conn.Close()
}

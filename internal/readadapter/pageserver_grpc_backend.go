package readadapter

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"sync/atomic"
	"time"

	"github.com/Mahadi-rsio/air/internal/meshtransport"
	"github.com/Mahadi-rsio/air/internal/pageserver"
	"github.com/Mahadi-rsio/air/internal/pb"
	"github.com/Mahadi-rsio/air/internal/prom"
	"golang.org/x/sync/singleflight"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/keepalive"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
)

const maxPageserverGRPCMsgBytes = 64 * 1024 * 1024

// PageserverGRPCConfig configures the gRPC client to a standalone AIR Pageserver.
type PageserverGRPCConfig struct {
	Addr           string
	InternalToken  string
	RequestTimeout time.Duration
}

const defaultPageserverGRPCPoolSize = 4

// PageserverGRPCBackend implements StorageBackend and SnapshotProvider by
// communicating with a standalone AIR Pageserver over gRPC.
type PageserverGRPCBackend struct {
	cfg     PageserverGRPCConfig
	conn    *grpc.ClientConn
	conns   []*grpc.ClientConn
	client  pb.PageserverServiceClient
	clients []pb.PageserverServiceClient
	rrNext  atomic.Uint64

	requestsTotal atomic.Uint64
	failuresTotal atomic.Uint64
	timeoutsTotal atomic.Uint64
	inFlight      atomic.Int64
	latencyHist   *prom.Histogram

	genMu        sync.RWMutex
	genCache     map[string]cachedTenantInfo
	tenantInfoSF singleflight.Group
}

func (b *PageserverGRPCBackend) pickClient() pb.PageserverServiceClient {
	if len(b.clients) <= 1 {
		return b.client
	}
	idx := b.rrNext.Add(1) % uint64(len(b.clients))
	return b.clients[idx]
}

// NewPageserverGRPCBackend dials a standalone AIR Pageserver over gRPC.
func NewPageserverGRPCBackend(cfg PageserverGRPCConfig) (*PageserverGRPCBackend, error) {
	if cfg.Addr == "" {
		return nil, fmt.Errorf("readadapter: pageserver gRPC address is required")
	}
	if cfg.RequestTimeout <= 0 {
		cfg.RequestTimeout = 10 * time.Second
	}
	dialOption, err := meshtransport.DialOption(cfg.Addr)
	if err != nil {
		return nil, err
	}
	poolSize := defaultPageserverGRPCPoolSize
	conns := make([]*grpc.ClientConn, 0, poolSize)
	clients := make([]pb.PageserverServiceClient, 0, poolSize)
	for i := 0; i < poolSize; i++ {
		conn, err := grpc.NewClient(
			cfg.Addr,
			dialOption,
			grpc.WithKeepaliveParams(keepalive.ClientParameters{
				Time:                30 * time.Second,
				Timeout:             5 * time.Second,
				PermitWithoutStream: true,
			}),
			grpc.WithDefaultCallOptions(
				grpc.MaxCallRecvMsgSize(maxPageserverGRPCMsgBytes),
				grpc.MaxCallSendMsgSize(maxPageserverGRPCMsgBytes),
			),
		)
		if err != nil {
			for _, c := range conns {
				_ = c.Close()
			}
			return nil, fmt.Errorf("readadapter: dial pageserver gRPC %s: %w", cfg.Addr, err)
		}
		conns = append(conns, conn)
		clients = append(clients, pb.NewPageserverServiceClient(conn))
	}
	return &PageserverGRPCBackend{
		cfg:         cfg,
		conn:        conns[0],
		conns:       conns,
		client:      clients[0],
		clients:     clients,
		latencyHist: prom.NewHistogram(nil),
		genCache:    make(map[string]cachedTenantInfo),
	}, nil
}

// Close closes the underlying gRPC client connections.
func (b *PageserverGRPCBackend) Close() error {
	var firstErr error
	for _, c := range b.conns {
		if c != nil {
			if err := c.Close(); err != nil && firstErr == nil {
				firstErr = err
			}
		}
	}
	return firstErr
}

// Stats returns live request, in-flight, and failure counters.
func (b *PageserverGRPCBackend) Stats() PageserverSocketStats {
	return PageserverSocketStats{
		ActiveConns:   1,
		InFlight:      b.inFlight.Load(),
		RequestsTotal: b.requestsTotal.Load(),
		FailuresTotal: b.failuresTotal.Load(),
		TimeoutsTotal: b.timeoutsTotal.Load(),
	}
}

// LatencyHistogram returns the RPC latency histogram.
func (b *PageserverGRPCBackend) LatencyHistogram() *prom.Histogram {
	if b == nil {
		return nil
	}
	return b.latencyHist
}

func (b *PageserverGRPCBackend) withContext(ctx context.Context) (context.Context, context.CancelFunc) {
	var cancel context.CancelFunc = func() {}
	if _, hasDeadline := ctx.Deadline(); !hasDeadline && b.cfg.RequestTimeout > 0 {
		ctx, cancel = context.WithTimeout(ctx, b.cfg.RequestTimeout)
	}
	if b.cfg.InternalToken != "" {
		ctx = metadata.AppendToOutgoingContext(ctx, "x-air-internal-token", b.cfg.InternalToken)
	}
	return ctx, cancel
}

func (b *PageserverGRPCBackend) mapErr(err error) error {
	if err == nil {
		return nil
	}
	b.failuresTotal.Add(1)
	if errors.Is(err, context.DeadlineExceeded) || status.Code(err) == codes.DeadlineExceeded {
		b.timeoutsTotal.Add(1)
	}
	switch status.Code(err) {
	case codes.NotFound:
		return ErrNotFound
	case codes.FailedPrecondition:
		return fmt.Errorf("%w: %v", pageserver.ErrFenced, err)
	default:
		return err
	}
}

type tenantInfoResult struct {
	gen     string
	lastLSN uint64
}

// GetTenantInfo queries the active generation and latest ingested WAL LSN for tenantID.
// Concurrent in-flight calls for the same tenant are coalesced via singleflight without
// caching past RPC completion, preserving strict LSN freshness.
func (b *PageserverGRPCBackend) GetTenantInfo(ctx context.Context, tenantID string) (string, uint64, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return "", 0, err
	}
	ch := b.tenantInfoSF.DoChan(tenantID, func() (any, error) {
		start := time.Now()
		b.requestsTotal.Add(1)
		b.inFlight.Add(1)
		defer func() {
			b.inFlight.Add(-1)
			b.latencyHist.Observe(time.Since(start))
		}()

		timeout := b.cfg.RequestTimeout
		if timeout <= 0 {
			timeout = 10 * time.Second
		}
		baseCtx, baseCancel := context.WithTimeout(context.Background(), timeout)
		defer baseCancel()
		rctx, rcancel := b.withContext(baseCtx)
		defer rcancel()
		resp, err := b.pickClient().GetTenantInfo(rctx, &pb.PageserverTenantRequest{TenantId: tenantID})
		if err != nil {
			mapped := b.mapErr(err)
			debugf("ps-grpc", "GetTenantInfo tenant=%s err=%v dur=%s", tenantID, mapped, time.Since(start))
			return nil, mapped
		}
		if !resp.GetExists() {
			debugf("ps-grpc", "GetTenantInfo tenant=%s exists=false dur=%s", tenantID, time.Since(start))
			return nil, ErrNotFound
		}
		b.genMu.Lock()
		b.genCache[tenantID] = cachedTenantInfo{
			generation: resp.GetGeneration(),
			lastLSN:    resp.GetLastLsn(),
			fetchedAt:  time.Now(),
		}
		b.genMu.Unlock()
		debugf("ps-grpc", "GetTenantInfo tenant=%s gen=%s last_lsn=%s dur=%s",
			tenantID, resp.GetGeneration(), formatLSNHex(resp.GetLastLsn()), time.Since(start))
		return tenantInfoResult{gen: resp.GetGeneration(), lastLSN: resp.GetLastLsn()}, nil
	})
	select {
	case <-ctx.Done():
		return "", 0, ctx.Err()
	case res := <-ch:
		if res.Err != nil {
			return "", 0, res.Err
		}
		out := res.Val.(tenantInfoResult)
		return out.gen, out.lastLSN, nil
	}
}

// GetModifiedBlocksSince implements pageserver.ModifiedBlocksProvider over gRPC.
func (b *PageserverGRPCBackend) GetModifiedBlocksSince(ctx context.Context, tenantID string, sinceLSN uint64) (pageserver.ModifiedBlocksResult, error) {
	start := time.Now()
	b.requestsTotal.Add(1)
	b.inFlight.Add(1)
	defer func() {
		b.inFlight.Add(-1)
		b.latencyHist.Observe(time.Since(start))
	}()

	rctx, cancel := b.withContext(ctx)
	defer cancel()
	resp, err := b.pickClient().GetModifiedBlocksSince(rctx, &pb.GetModifiedBlocksRequest{
		TenantId: tenantID,
		SinceLsn: sinceLSN,
	})
	if err != nil {
		mapped := b.mapErr(err)
		debugf("ps-grpc", "GetModifiedBlocksSince tenant=%s since=%s err=%v dur=%s",
			tenantID, formatLSNHex(sinceLSN), mapped, time.Since(start))
		return pageserver.ModifiedBlocksResult{}, mapped
	}
	events := make([]pageserver.ModifiedBlockEvent, 0, len(resp.GetEvents()))
	for _, ev := range resp.GetEvents() {
		events = append(events, pageserver.ModifiedBlockEvent{
			SpcOID:    ev.GetSpcOid(),
			DbOID:     ev.GetDbOid(),
			RelNumber: ev.GetRelNumber(),
			ForkNum:   uint8(ev.GetForkNum()),
			BlockNum:  ev.GetBlockNum(),
			LSN:       ev.GetLsn(),
			IsRelWide: ev.GetIsRelWide(),
		})
	}
	debugf("ps-grpc", "GetModifiedBlocksSince tenant=%s since=%s -> current=%s catalog=%s reset=%v events=%d dur=%s",
		tenantID, formatLSNHex(sinceLSN), formatLSNHex(resp.GetCurrentLsn()), formatLSNHex(resp.GetCatalogLsn()),
		resp.GetResetRequired(), len(events), time.Since(start))
	return pageserver.ModifiedBlocksResult{
		CurrentLSN:    resp.GetCurrentLsn(),
		CatalogLSN:    resp.GetCatalogLsn(),
		ResetRequired: resp.GetResetRequired(),
		Events:        events,
	}, nil
}

// GetTenantGeneration implements StorageBackend.
func (b *PageserverGRPCBackend) GetTenantGeneration(tenantID string) string {
	b.genMu.RLock()
	if c, ok := b.genCache[tenantID]; ok && time.Since(c.fetchedAt) < 2*time.Second {
		b.genMu.RUnlock()
		return c.generation
	}
	b.genMu.RUnlock()

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	gen, _, err := b.GetTenantInfo(ctx, tenantID)
	if err != nil {
		return ""
	}
	return gen
}

// CurrentSnapshot implements SnapshotProvider.
func (b *PageserverGRPCBackend) CurrentSnapshot(ctx context.Context, tenantID, generation string) (SnapshotInfo, error) {
	gen, lastLSN, err := b.GetTenantInfo(ctx, tenantID)
	if err != nil {
		if errors.Is(err, ErrNotFound) {
			return SnapshotInfo{}, fmt.Errorf("%w: tenant %s not found in pageserver", ErrNotFound, tenantID)
		}
		return SnapshotInfo{}, err
	}
	if generation != "" && gen != "" && gen != generation {
		return SnapshotInfo{}, fmt.Errorf("%w: pageserver generation %q != %q", ErrStaleGeneration, gen, generation)
	}
	if lastLSN == 0 {
		lastLSN = ^uint64(0)
	}
	return SnapshotInfo{
		LSN: lastLSN,
	}, nil
}

// GetPageAtLSN implements StorageBackend.
func (b *PageserverGRPCBackend) GetPageAtLSN(ctx context.Context, tenantID string, key pageserver.Key, lsn uint64) ([]byte, error) {
	start := time.Now()
	b.requestsTotal.Add(1)
	b.inFlight.Add(1)
	defer func() {
		b.inFlight.Add(-1)
		b.latencyHist.Observe(time.Since(start))
	}()

	rctx, cancel := b.withContext(ctx)
	defer cancel()

	if key.Kind == pageserver.KeyKindSLRU {
		resp, err := b.pickClient().GetSLRUPage(rctx, &pb.GetSLRUPageRequest{
			TenantId: tenantID,
			Kind:     key.SpcOID,
			BlockNum: key.BlockNum,
			Lsn:      lsn,
		})
		if err != nil {
			mapped := b.mapErr(err)
			debugf("ps-grpc", "GetSLRUPage tenant=%s kind=%d blk=%d lsn=%s err=%v dur=%s",
				tenantID, key.SpcOID, key.BlockNum, formatLSNHex(lsn), mapped, time.Since(start))
			return nil, mapped
		}
		if !resp.GetFound() {
			debugf("ps-grpc", "GetSLRUPage tenant=%s kind=%d blk=%d lsn=%s found=false dur=%s",
				tenantID, key.SpcOID, key.BlockNum, formatLSNHex(lsn), time.Since(start))
			return nil, ErrNotFound
		}
		debugf("ps-grpc", "GetSLRUPage tenant=%s kind=%d blk=%d lsn=%s found=true bytes=%d dur=%s",
			tenantID, key.SpcOID, key.BlockNum, formatLSNHex(lsn), len(resp.GetPage()), time.Since(start))
		return resp.GetPage(), nil
	}

	resp, err := b.pickClient().GetPageAtLSN(rctx, &pb.GetPageAtLSNRequest{
		TenantId: tenantID,
		Key: &pb.StorageKey{
			Kind:      uint32(key.Kind),
			ForkNum:   uint32(key.ForkNum),
			Reserved:  uint32(key.Reserved),
			SpcOid:    key.SpcOID,
			DbOid:     key.DbOID,
			RelNumber: key.RelNumber,
			BlockNum:  key.BlockNum,
			Extra:     key.Extra,
		},
		Lsn: lsn,
	})
	if err != nil {
		mapped := b.mapErr(err)
		debugf("ps-grpc", "GetPageAtLSN tenant=%s rel=%d/%d/%d.%d blk=%d lsn=%s err=%v dur=%s",
			tenantID, key.SpcOID, key.DbOID, key.RelNumber, key.ForkNum, key.BlockNum, formatLSNHex(lsn), mapped, time.Since(start))
		return nil, mapped
	}
	if !resp.GetFound() {
		debugf("ps-grpc", "GetPageAtLSN tenant=%s rel=%d/%d/%d.%d blk=%d lsn=%s found=false dur=%s",
			tenantID, key.SpcOID, key.DbOID, key.RelNumber, key.ForkNum, key.BlockNum, formatLSNHex(lsn), time.Since(start))
		return nil, ErrNotFound
	}
	debugf("ps-grpc", "GetPageAtLSN tenant=%s rel=%d/%d/%d.%d blk=%d lsn=%s found=true bytes=%d dur=%s",
		tenantID, key.SpcOID, key.DbOID, key.RelNumber, key.ForkNum, key.BlockNum, formatLSNHex(lsn), len(resp.GetPage()), time.Since(start))
	return resp.GetPage(), nil
}

// GetPageBatch implements StorageBackend.
func (b *PageserverGRPCBackend) GetPageBatch(ctx context.Context, tenantID string, spcOID, dbOID, relNumber uint32, forkNum uint8, startBlock, nblocks uint32, lsn uint64) ([]byte, uint32, error) {
	start := time.Now()
	b.requestsTotal.Add(1)
	b.inFlight.Add(1)
	defer func() {
		b.inFlight.Add(-1)
		b.latencyHist.Observe(time.Since(start))
	}()

	rctx, cancel := b.withContext(ctx)
	defer cancel()
	resp, err := b.pickClient().GetPageBatch(rctx, &pb.GetPageBatchRequest{
		TenantId:   tenantID,
		SpcOid:     spcOID,
		DbOid:      dbOID,
		RelNumber:  relNumber,
		ForkNum:    uint32(forkNum),
		StartBlock: startBlock,
		Nblocks:    nblocks,
		Lsn:        lsn,
	})
	if err != nil {
		mapped := b.mapErr(err)
		debugf("ps-grpc", "GetPageBatch tenant=%s rel=%d/%d/%d.%d start=%d req=%d lsn=%s err=%v dur=%s",
			tenantID, spcOID, dbOID, relNumber, forkNum, startBlock, nblocks, formatLSNHex(lsn), mapped, time.Since(start))
		return nil, 0, mapped
	}
	debugf("ps-grpc", "GetPageBatch tenant=%s rel=%d/%d/%d.%d start=%d req=%d got=%d lsn=%s dur=%s",
		tenantID, spcOID, dbOID, relNumber, forkNum, startBlock, nblocks, resp.GetNblocksReturned(), formatLSNHex(lsn), time.Since(start))
	return resp.GetPages(), resp.GetNblocksReturned(), nil
}

// GetRelSize implements StorageBackend.
func (b *PageserverGRPCBackend) GetRelSize(ctx context.Context, tenantID string, spcOID, dbOID, relNumber uint32, forkNum uint8, lsn uint64) (uint32, error) {
	start := time.Now()
	b.requestsTotal.Add(1)
	b.inFlight.Add(1)
	defer func() {
		b.inFlight.Add(-1)
		b.latencyHist.Observe(time.Since(start))
	}()

	rctx, cancel := b.withContext(ctx)
	defer cancel()
	resp, err := b.pickClient().GetRelSize(rctx, &pb.GetRelRequest{
		TenantId:  tenantID,
		SpcOid:    spcOID,
		DbOid:     dbOID,
		RelNumber: relNumber,
		ForkNum:   uint32(forkNum),
		Lsn:       lsn,
	})
	if err != nil {
		mapped := b.mapErr(err)
		debugf("ps-grpc", "GetRelSize tenant=%s rel=%d/%d/%d.%d lsn=%s err=%v dur=%s",
			tenantID, spcOID, dbOID, relNumber, forkNum, formatLSNHex(lsn), mapped, time.Since(start))
		return 0, mapped
	}
	debugf("ps-grpc", "GetRelSize tenant=%s rel=%d/%d/%d.%d lsn=%s nblocks=%d dur=%s",
		tenantID, spcOID, dbOID, relNumber, forkNum, formatLSNHex(lsn), resp.GetNblocks(), time.Since(start))
	return resp.GetNblocks(), nil
}

// GetRelExists implements StorageBackend.
func (b *PageserverGRPCBackend) GetRelExists(ctx context.Context, tenantID string, spcOID, dbOID, relNumber uint32, forkNum uint8, lsn uint64) (bool, error) {
	start := time.Now()
	b.requestsTotal.Add(1)
	b.inFlight.Add(1)
	defer func() {
		b.inFlight.Add(-1)
		b.latencyHist.Observe(time.Since(start))
	}()

	rctx, cancel := b.withContext(ctx)
	defer cancel()
	resp, err := b.pickClient().GetRelExists(rctx, &pb.GetRelRequest{
		TenantId:  tenantID,
		SpcOid:    spcOID,
		DbOid:     dbOID,
		RelNumber: relNumber,
		ForkNum:   uint32(forkNum),
		Lsn:       lsn,
	})
	if err != nil {
		mapped := b.mapErr(err)
		debugf("ps-grpc", "GetRelExists tenant=%s rel=%d/%d/%d.%d lsn=%s err=%v dur=%s",
			tenantID, spcOID, dbOID, relNumber, forkNum, formatLSNHex(lsn), mapped, time.Since(start))
		return false, mapped
	}
	debugf("ps-grpc", "GetRelExists tenant=%s rel=%d/%d/%d.%d lsn=%s exists=%v dur=%s",
		tenantID, spcOID, dbOID, relNumber, forkNum, formatLSNHex(lsn), resp.GetExists(), time.Since(start))
	return resp.GetExists(), nil
}

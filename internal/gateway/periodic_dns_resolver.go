package gateway

import (
	"context"
	"net"
	"sort"
	"strings"
	"sync"
	"time"

	"google.golang.org/grpc/resolver"
)

const (
	airDNSScheme          = "airdns"
	airDNSPollInterval    = 5 * time.Second
	airDNSLookupTimeout   = 3 * time.Second
)

var registerAirDNSOnce sync.Once

func ensureAirDNSResolverRegistered() {
	registerAirDNSOnce.Do(func() {
		resolver.Register(&airDNSBuilder{})
	})
}

type airDNSBuilder struct{}

func (b *airDNSBuilder) Scheme() string { return airDNSScheme }

func (b *airDNSBuilder) Build(target resolver.Target, cc resolver.ClientConn, _ resolver.BuildOptions) (resolver.Resolver, error) {
	endpoint := strings.TrimPrefix(target.Endpoint(), "/")
	host, port, err := net.SplitHostPort(endpoint)
	if err != nil {
		host = endpoint
		port = ""
	}
	ctx, cancel := context.WithCancel(context.Background())
	r := &airDNSResolver{
		host:      host,
		port:      port,
		cc:        cc,
		ctx:       ctx,
		cancel:    cancel,
		resolveCh: make(chan struct{}, 1),
	}
	r.wg.Add(1)
	go r.watch()
	r.ResolveNow(resolver.ResolveNowOptions{})
	return r, nil
}

type airDNSResolver struct {
	host      string
	port      string
	cc        resolver.ClientConn
	ctx       context.Context
	cancel    context.CancelFunc
	resolveCh chan struct{}
	wg        sync.WaitGroup
}

func (r *airDNSResolver) ResolveNow(_ resolver.ResolveNowOptions) {
	select {
	case r.resolveCh <- struct{}{}:
	default:
	}
}

func (r *airDNSResolver) Close() {
	r.cancel()
	r.wg.Wait()
}

func (r *airDNSResolver) watch() {
	defer r.wg.Done()
	ticker := time.NewTicker(airDNSPollInterval)
	defer ticker.Stop()

	var lastKey string
	resolveOnce := func() {
		lctx, cancel := context.WithTimeout(r.ctx, airDNSLookupTimeout)
		ips, err := net.DefaultResolver.LookupHost(lctx, r.host)
		cancel()
		if err != nil || len(ips) == 0 {
			return
		}
		sort.Strings(ips)
		key := strings.Join(ips, ",")
		if key == lastKey {
			return
		}
		lastKey = key
		addrs := make([]resolver.Address, 0, len(ips))
		for _, ip := range ips {
			addr := ip
			if r.port != "" {
				addr = net.JoinHostPort(ip, r.port)
			}
			addrs = append(addrs, resolver.Address{
				Addr:       addr,
				ServerName: r.host,
			})
		}
		_ = r.cc.UpdateState(resolver.State{Addresses: addrs})
	}

	resolveOnce()
	for {
		select {
		case <-r.ctx.Done():
			return
		case <-ticker.C:
			resolveOnce()
		case <-r.resolveCh:
			resolveOnce()
		}
	}
}

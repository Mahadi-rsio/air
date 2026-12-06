package main

import (
	"context"
	"log"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/Mahadi-rsio/air/internal/autoscaler"
)

func main() {
	cfg := autoscaler.LoadConfig()
	if err := cfg.Validate(); err != nil {
		log.Fatalf("[air-autoscaler] invalid configuration: %v", err)
	}

	store, err := autoscaler.NewStore(cfg.StateDir)
	if err != nil {
		log.Fatalf("[air-autoscaler] failed to open state store in %s: %v", cfg.StateDir, err)
	}

	rootCAs, err := autoscaler.LoadCertPoolFromPEM(cfg.GatewayTLSCAPath)
	if err != nil {
		log.Fatalf("[air-autoscaler] failed to load gateway TLS CA %s: %v", cfg.GatewayTLSCAPath, err)
	}

	flyClient := autoscaler.NewHTTPFlyClient(cfg.FlyAPIBase, cfg.AppName, cfg.FlyAPIToken, cfg.FlyAPITimeout)
	prober := autoscaler.NewNetGatewayProber(
		cfg.InternalToken,
		cfg.GatewayPrivateHTTPPort,
		cfg.GatewayPGPort,
		cfg.GatewayTLSServerName,
		rootCAs,
	)
	prober.SetInsecureSkipVerify(cfg.GatewayTLSInsecureSkipVerify)

	ctrl := autoscaler.NewController(cfg, store, flyClient, prober)
	socketHub := autoscaler.NewSocketMetricsHub(cfg.HighMemUtilPct)
	ctrl.SetSocketHub(socketHub)
	socketSrv := autoscaler.NewSocketServer(cfg.SocketAddr, cfg.InternalToken, socketHub)
	if err := socketSrv.Start(); err != nil {
		log.Fatalf("[air-autoscaler] failed to bind telemetry socket on %s: %v", cfg.SocketAddr, err)
	}

	reconcileCtx, cancelReconcile := context.WithTimeout(context.Background(), 20*time.Second)
	if err := ctrl.ReconcileOnStartup(reconcileCtx, time.Now().UnixMilli()); err != nil {
		log.Printf("[air-autoscaler] startup inventory reconciliation warning: %v", err)
	} else {
		log.Printf("[air-autoscaler] startup inventory reconciliation complete")
	}
	cancelReconcile()

	httpSrv := autoscaler.NewHTTPServer(cfg.HTTPAddr, cfg.InternalToken, ctrl)
	if err := httpSrv.Start(); err != nil {
		log.Fatalf("[air-autoscaler] failed to bind HTTP server on %s: %v", cfg.HTTPAddr, err)
	}

	log.Printf("[air-autoscaler] started (app=%s region=%s mode=%s auto_add=%v auto_remove=%v baseline=%q max_replicas=%d http=%s socket=%s state_dir=%s reconcile=%s)",
		cfg.AppName, cfg.Region, cfg.Mode, cfg.AutoAddEnabled, cfg.AutoRemoveEnabled,
		cfg.BaselineMachineID, cfg.MaxReplicas, httpSrv.Addr(), socketSrv.Addr(), cfg.StateDir, cfg.TickInterval,
	)

	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()

	if secCfg, ok := autoscaler.LoadSecondaryConfig(); ok {
		if err := secCfg.Validate(); err != nil {
			log.Fatalf("[air-autoscaler-secondary] invalid configuration: %v", err)
		}
		secStore, err := autoscaler.NewStore(secCfg.StateDir)
		if err != nil {
			log.Fatalf("[air-autoscaler-secondary] failed to initialize state store: %v", err)
		}
		secRootCAs := rootCAs
		if secCfg.GatewayTLSCAPath != "" && secCfg.GatewayTLSCAPath != cfg.GatewayTLSCAPath {
			loaded, err := autoscaler.LoadCertPoolFromPEM(secCfg.GatewayTLSCAPath)
			if err != nil {
				log.Fatalf("[air-autoscaler-secondary] failed to load gateway TLS CA %s: %v", secCfg.GatewayTLSCAPath, err)
			}
			secRootCAs = loaded
		}
		secFly := autoscaler.NewHTTPFlyClient(secCfg.FlyAPIBase, secCfg.AppName, secCfg.FlyAPIToken, secCfg.FlyAPITimeout)
		secProber := autoscaler.NewNetGatewayProber(
			secCfg.InternalToken,
			secCfg.GatewayPrivateHTTPPort,
			secCfg.GatewayPGPort,
			secCfg.GatewayTLSServerName,
			secRootCAs,
		)
		secProber.SetInsecureSkipVerify(secCfg.GatewayTLSInsecureSkipVerify)
		secCtrl := autoscaler.NewController(secCfg, secStore, secFly, secProber)
		secReconcileCtx, cancelSecReconcile := context.WithTimeout(context.Background(), 20*time.Second)
		if err := secCtrl.ReconcileOnStartup(secReconcileCtx, time.Now().UnixMilli()); err != nil {
			log.Printf("[air-autoscaler:%s] startup inventory reconciliation warning: %v", secCfg.AppName, err)
		} else {
			log.Printf("[air-autoscaler:%s] startup inventory reconciliation complete", secCfg.AppName)
		}
		cancelSecReconcile()
		log.Printf("[air-autoscaler:%s] started (region=%s mode=%s auto_add=%v baseline=%q max_replicas=%d state_dir=%s reconcile=%s)",
			secCfg.AppName, secCfg.Region, secCfg.Mode, secCfg.AutoAddEnabled,
			secCfg.BaselineMachineID, secCfg.MaxReplicas, secCfg.StateDir, secCfg.TickInterval,
		)
		go func() {
			secTicker := time.NewTicker(secCfg.TickInterval)
			defer secTicker.Stop()
			runSecTick := func() {
				tickCtx, cancel := context.WithTimeout(ctx, 2*time.Minute)
				defer cancel()
				res, tickErr := secCtrl.HandleTick(tickCtx, time.Now().UnixMilli())
				if tickErr != nil {
					log.Printf("[air-autoscaler:%s] tick action=%s err=%v", secCfg.AppName, res.Action, tickErr)
				} else if res.Action != "noop" {
					log.Printf("[air-autoscaler:%s] tick action=%s mode=%s active=%d util=%.1f%% spare=%d op=%s machine=%s reason=%s",
						secCfg.AppName, res.Action, res.Mode, res.ActiveMachines, res.UtilPct, res.SpareConns, res.OpID, res.MachineID, res.Reason)
				}
			}
			runSecTick()
			for {
				select {
				case <-ctx.Done():
					return
				case <-secTicker.C:
					runSecTick()
				}
			}
		}()
	}

	ticker := time.NewTicker(cfg.TickInterval)
	defer ticker.Stop()

	runTick := func() {
		tickCtx, cancel := context.WithTimeout(ctx, 2*time.Minute)
		defer cancel()
		res, tickErr := ctrl.HandleTick(tickCtx, time.Now().UnixMilli())
		if tickErr != nil {
			log.Printf("[air-autoscaler] tick action=%s err=%v", res.Action, tickErr)
		} else if res.Action != "noop" {
			log.Printf("[air-autoscaler] tick action=%s mode=%s active=%d util=%.1f%% spare=%d op=%s machine=%s reason=%s",
				res.Action, res.Mode, res.ActiveMachines, res.UtilPct, res.SpareConns, res.OpID, res.MachineID, res.Reason)
		}
	}

	runTick()
	for {
		select {
		case <-ctx.Done():
			log.Printf("[air-autoscaler] shutting down...")
			socketSrv.Stop()
			httpSrv.Stop()
			os.Exit(0)
		case <-socketHub.NotifyCh():
			runTick()
		case <-ticker.C:
			runTick()
		}
	}
}

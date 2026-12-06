package autoscaler

import (
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/binary"
	"encoding/json"
	"errors"
	"io"
	"math/big"
	"net"
	"net/http"
	"net/http/httptest"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"
)

type mockFly struct {
	mu                sync.Mutex
	machines          map[string]Machine
	volumes           map[string]Volume
	createMachineErr     error
	createMachineLeak    bool // simulates timeout after Fly actually created the machine
	transientVolNotFound int
	createCalls          int
	volumeCalls       int
	stopCalls         int
	deleteCalls       int
	routingCalls      int
	stayStarting      bool
	nextSeq           int
}

func newMockFly(machines []Machine, volumes []Volume) *mockFly {
	mf := &mockFly{
		machines: make(map[string]Machine),
		volumes:  make(map[string]Volume),
	}
	for _, m := range machines {
		mf.machines[m.ID] = m
	}
	for _, v := range volumes {
		mf.volumes[v.ID] = v
	}
	return mf
}

func (f *mockFly) ListMachines(_ context.Context) ([]Machine, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	out := make([]Machine, 0, len(f.machines))
	for _, m := range f.machines {
		out = append(out, m)
	}
	return out, nil
}

func (f *mockFly) GetMachine(_ context.Context, id string) (*Machine, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	m, ok := f.machines[id]
	if !ok {
		return nil, errors.New("not found")
	}
	return &m, nil
}

func (f *mockFly) CreateMachine(_ context.Context, req CreateMachineRequest) (*Machine, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.createCalls++
	if f.transientVolNotFound > 0 {
		f.transientVolNotFound--
		return nil, errors.New(`fly API POST /machines failed (400): {"error":"volume not found"}`)
	}
	if f.createMachineErr != nil && !f.createMachineLeak {
		return nil, f.createMachineErr
	}
	f.nextSeq++
	id := "m_burst_" + strconv.Itoa(f.nextSeq)
	m := Machine{
		ID:        id,
		Region:    req.Region,
		State:     "started",
		PrivateIP: "fdaa:0:1::" + strconv.Itoa(10+f.nextSeq),
		CreatedAt: "2026-11-28T00:00:00Z",
		Config:    req.Config,
		Cordoned:  req.SkipServiceRegistration,
	}
	if len(req.Config.Mounts) > 0 {
		volID := req.Config.Mounts[0].Volume
		if v, ok := f.volumes[volID]; ok {
			v.AttachedMachineID = id
			f.volumes[volID] = v
		}
	}
	f.machines[id] = m
	if f.createMachineLeak && f.createMachineErr != nil {
		return nil, f.createMachineErr
	}
	return &m, nil
}

func (f *mockFly) SetMachineCordoned(_ context.Context, id string, cordoned bool) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.routingCalls++
	m, ok := f.machines[id]
	if !ok {
		return errors.New("not found")
	}
	m.Cordoned = cordoned
	f.machines[id] = m
	return nil
}

func (f *mockFly) StopMachine(_ context.Context, id string) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.stopCalls++
	m, ok := f.machines[id]
	if !ok {
		return errors.New("not found")
	}
	if !f.stayStarting {
		m.State = "stopped"
	}
	f.machines[id] = m
	return nil
}

func (f *mockFly) DeleteMachine(_ context.Context, id string) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.deleteCalls++
	m, ok := f.machines[id]
	if !ok {
		return errors.New("not found")
	}
	if len(m.Config.Mounts) > 0 {
		volID := m.Config.Mounts[0].Volume
		if v, ok := f.volumes[volID]; ok {
			v.AttachedMachineID = ""
			f.volumes[volID] = v
		}
	}
	delete(f.machines, id)
	return nil
}

func (f *mockFly) ListVolumes(_ context.Context) ([]Volume, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	out := make([]Volume, 0, len(f.volumes))
	for _, v := range f.volumes {
		out = append(out, v)
	}
	return out, nil
}

func (f *mockFly) CreateVolume(_ context.Context, req CreateVolumeRequest) (*Volume, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.volumeCalls++
	f.nextSeq++
	id := "vol_burst_" + strconv.Itoa(f.nextSeq)
	v := Volume{
		ID:     id,
		Name:   req.Name,
		Region: req.Region,
		SizeGB: req.SizeGB,
	}
	f.volumes[id] = v
	return &v, nil
}

type mockProber struct {
	mu             sync.Mutex
	activeConns    int64
	maxConns       int
	memUsedBytes   uint64
	memTotalBytes  uint64
	memUtilPct     float64
	metricsErr     error
	readinessByID  map[string]*ReadinessReport
	meteringOK     bool
	tlsErr         error
	drainResultFn  func(m Machine, opID string) (*DrainResult, error)
	cordonCalls    int
	uncordonCalls  int
	drainCalls     int
	tlsVerifyCalls int
	metricsCalls   int
}

func newMockProber(active int64, maxConns int) *mockProber {
	return &mockProber{
		activeConns:   active,
		maxConns:      maxConns,
		readinessByID: make(map[string]*ReadinessReport),
		meteringOK:    true,
	}
}

func (p *mockProber) FetchMetrics(_ context.Context, _ Machine) (*GatewayMetrics, error) {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.metricsCalls++
	if p.metricsErr != nil {
		return nil, p.metricsErr
	}
	gm := &GatewayMetrics{}
	gm.Limits.MaxClientConns = p.maxConns
	gm.Global.ActiveConnections = p.activeConns
	gm.Memory.UsedBytes = p.memUsedBytes
	gm.Memory.TotalBytes = p.memTotalBytes
	gm.Memory.UtilPct = p.memUtilPct
	return gm, nil
}

func (p *mockProber) CheckReadiness(_ context.Context, m Machine) (*ReadinessReport, error) {
	p.mu.Lock()
	defer p.mu.Unlock()
	if rep, ok := p.readinessByID[m.ID]; ok {
		return rep, nil
	}
	return &ReadinessReport{
		Ready:  true,
		Status: "ready",
		Checks: map[string]ReadinessCheck{
			"tls":       {OK: true},
			"discovery": {OK: true},
			"backends":  {OK: true},
			"metering":  {OK: true},
		},
	}, nil
}

func (p *mockProber) CheckMeteringStatus(_ context.Context, m Machine) (*MeteringStatus, error) {
	p.mu.Lock()
	defer p.mu.Unlock()
	return &MeteringStatus{
		GatewayID:      m.ID,
		BillingEnabled: true,
		Writable:       p.meteringOK,
		SinkConfigured: true,
		SinkHealthy:    p.meteringOK,
		Blocked:        !p.meteringOK,
	}, nil
}

func (p *mockProber) VerifyPostgresTLS(_ context.Context, _ Machine) error {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.tlsVerifyCalls++
	return p.tlsErr
}

func (p *mockProber) Cordon(_ context.Context, _ Machine) error {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.cordonCalls++
	return nil
}

func (p *mockProber) Uncordon(_ context.Context, _ Machine) error {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.uncordonCalls++
	return nil
}

func (p *mockProber) Drain(_ context.Context, m Machine, opID string, _ time.Duration) (*DrainResult, error) {
	p.mu.Lock()
	p.drainCalls++
	fn := p.drainResultFn
	p.mu.Unlock()
	if fn != nil {
		return fn(m, opID)
	}
	return &DrainResult{
		OpID:              opID,
		GatewayID:         m.ID,
		Drained:           true,
		MeteringConfirmed: true,
	}, nil
}

func baselineFixture() (Machine, Volume) {
	return Machine{
			ID:        "m_baseline",
			Region:    "sin",
			State:     "started",
			PrivateIP: "fdaa:0:1::1",
			CreatedAt: "2026-11-01T00:00:00Z",
			Config: MachineConfig{
				Image:  "registry.fly.io/air-pg-gateway:latest",
				Guest:  GuestConfig{CPUKind: "shared", CPUs: 2, MemoryMB: 512},
				Env:    map[string]string{"AIR_REQUIRE_TLS": "true"},
				Mounts: []MountConfig{{Volume: "vol_base", Path: "/var/lib/air-gateway"}},
				Services: []ServiceConfig{{
					Protocol:     "tcp",
					InternalPort: 5432,
				}},
			},
		}, Volume{
			ID:                "vol_base",
			Name:              "air_gateway_metering",
			Region:            "sin",
			SizeGB:            1,
			AttachedMachineID: "m_baseline",
		}
}

func testConfig(t *testing.T) Config {
	t.Helper()
	c := DefaultConfig()
	c.StateDir = t.TempDir()
	c.BaselineMachineID = "m_baseline"
	c.ReadinessRetryInterval = 0
	c.ScaleOutCooldown = 60 * time.Second
	c.ScaleInCooldown = 60 * time.Second
	return c
}

func TestDecisionOnly_NeverMutatesFlyAndPausesOnMissingMetrics(t *testing.T) {
	baseM, baseV := baselineFixture()
	fly := newMockFly([]Machine{baseM}, []Volume{baseV})
	prober := newMockProber(900, 1024)
	cfg := testConfig(t) // defaults: ModeDecisionOnly, AutoRemoveEnabled=false
	cfg.SustainedHighTicks = 3

	store, err := NewStore(cfg.StateDir)
	if err != nil {
		t.Fatal(err)
	}
	ctrl := NewController(cfg, store, fly, prober)

	if cfg.Mode != ModeDecisionOnly || cfg.AutoRemoveEnabled {
		t.Fatalf("expected safe defaults decision_only and auto_remove=false, got mode=%s auto_remove=%v", cfg.Mode, cfg.AutoRemoveEnabled)
	}

	// Missing metrics must pause scaling decisions without incrementing sustained counters.
	prober.metricsErr = errors.New("6pn timeout")
	res, err := ctrl.HandleTick(context.Background(), 1000)
	if err != nil {
		t.Fatal(err)
	}
	if res.Action != "paused_missing_metrics" {
		t.Fatalf("expected paused_missing_metrics, got %s", res.Action)
	}
	if store.Snapshot().SustainedHighTicks != 0 {
		t.Fatalf("expected sustained_high_ticks=0 when metrics missing")
	}

	// Restore metrics and trigger sustained high load -> decision_only must not mutate Fly.
	prober.metricsErr = nil
	for i := 0; i < 4; i++ {
		res, err = ctrl.HandleTick(context.Background(), int64(10000+i*60000))
		if err != nil {
			t.Fatal(err)
		}
	}
	if res.Action != "decision_scale_out" || res.Mode != ModeDecisionOnly {
		t.Fatalf("expected decision_scale_out in decision_only mode, got %+v", res)
	}
	if fly.createCalls != 0 || fly.volumeCalls != 0 || fly.routingCalls != 0 || fly.deleteCalls != 0 {
		t.Fatalf("expected zero Fly mutations in decision_only mode")
	}
}

func TestScaleOut_VerifyReadinessMeteringAndTLSBeforeAdmission(t *testing.T) {
	baseM, baseV := baselineFixture()
	fly := newMockFly([]Machine{baseM}, []Volume{baseV})
	prober := newMockProber(900, 1024)
	cfg := testConfig(t)
	cfg.Mode = ModeEnforce
	cfg.SustainedHighTicks = 2

	store, err := NewStore(cfg.StateDir)
	if err != nil {
		t.Fatal(err)
	}
	ctrl := NewController(cfg, store, fly, prober)

	if _, err := ctrl.HandleTick(context.Background(), 1000); err != nil {
		t.Fatal(err)
	}
	res, err := ctrl.HandleTick(context.Background(), 61000)
	if err != nil {
		t.Fatal(err)
	}
	if res.Action != "scale_out_admitted" {
		t.Fatalf("expected scale_out_admitted, got %+v", res)
	}
	if prober.tlsVerifyCalls != 1 || prober.uncordonCalls != 1 {
		t.Fatalf("expected 1 TLS verify and 1 uncordon, got tls=%d uncordon=%d", prober.tlsVerifyCalls, prober.uncordonCalls)
	}

	machines, _ := fly.ListMachines(context.Background())
	if len(machines) != 2 {
		t.Fatalf("expected 2 machines, got %d", len(machines))
	}
	var burst Machine
	for _, m := range machines {
		if m.ID != "m_baseline" {
			burst = m
		}
	}
	if burst.Cordoned {
		t.Fatalf("expected admitted burst to have skip_service_registration=false")
	}
	if burst.Config.Env["AIR_GATEWAY_CORDONED"] != "false" {
		t.Fatalf("expected AIR_GATEWAY_CORDONED=false after admission")
	}
	if len(burst.Config.Mounts) != 1 || burst.Config.Mounts[0].Path != "/var/lib/air-gateway" {
		t.Fatalf("expected metering volume mount on burst, got %+v", burst.Config.Mounts)
	}
}

func TestRestartRecovery_ResumesPendingScaleOutWithoutDuplicateCreate(t *testing.T) {
	baseM, baseV := baselineFixture()
	fly := newMockFly([]Machine{baseM}, []Volume{baseV})
	prober := newMockProber(900, 1024)
	cfg := testConfig(t)
	cfg.Mode = ModeEnforce
	cfg.SustainedHighTicks = 1

	// Simulate an existing burst machine & volume already created before controller crashed.
	opID := "out_5000_abc123"
	vol, _ := fly.CreateVolume(context.Background(), CreateVolumeRequest{
		Name:   "air_gw_burst_" + opID,
		Region: "sin",
		SizeGB: 1,
	})
	burstM, _ := fly.CreateMachine(context.Background(), CreateMachineRequest{
		Region: "sin",
		Config: MachineConfig{
			Image:    baseM.Config.Image,
			Guest:    GuestConfig{CPUKind: "shared", CPUs: 4, MemoryMB: 1024},
			Mounts:   []MountConfig{{Volume: vol.ID, Path: "/var/lib/air-gateway"}},
			Metadata: map[string]string{"air_role": "burst", "air_op_id": opID},
		},
	})
	fly.createCalls = 0
	fly.volumeCalls = 0

	store1, err := NewStore(cfg.StateDir)
	if err != nil {
		t.Fatal(err)
	}
	if err := store1.Update(func(s *PersistentState) {
		s.Operations[opID] = &Operation{
			OpID:        opID,
			Kind:        OpKindScaleOut,
			State:       OpStateIntent,
			CreatedAtMs: 5000,
			UpdatedAtMs: 5000,
		}
	}); err != nil {
		t.Fatal(err)
	}

	// Simulate controller restart with a new Store & Controller reading the same volume.
	store2, err := NewStore(cfg.StateDir)
	if err != nil {
		t.Fatal(err)
	}
	ctrl2 := NewController(cfg, store2, fly, prober)
	if err := ctrl2.ReconcileOnStartup(context.Background(), 10000); err != nil {
		t.Fatal(err)
	}

	snap := store2.Snapshot()
	if snap.Operations[opID].State != OpStateMachineCreated || snap.Operations[opID].MachineID != burstM.ID {
		t.Fatalf("expected startup reconcile to recover machine_created for %s, got %+v", burstM.ID, snap.Operations[opID])
	}

	res, err := ctrl2.HandleTick(context.Background(), 20000)
	if err != nil {
		t.Fatal(err)
	}
	if res.Action != "scale_out_admitted" || res.MachineID != burstM.ID {
		t.Fatalf("expected resumed scale_out_admitted for %s, got %+v", burstM.ID, res)
	}
	if fly.createCalls != 0 || fly.volumeCalls != 0 {
		t.Fatalf("expected zero duplicate creates after restart recovery, got create=%d vol=%d", fly.createCalls, fly.volumeCalls)
	}
}

func TestAmbiguousCreateTimeout_ChecksInventoryBeforeRetry(t *testing.T) {
	// Case A: Fly actually created the machine before timing out -> controller adopts it, no duplicate create.
	t.Run("timeout_after_fly_created_adopts_existing", func(t *testing.T) {
		baseM, baseV := baselineFixture()
		fly := newMockFly([]Machine{baseM}, []Volume{baseV})
		fly.createMachineErr = context.DeadlineExceeded
		fly.createMachineLeak = true
		prober := newMockProber(900, 1024)
		cfg := testConfig(t)
		cfg.Mode = ModeEnforce
		cfg.SustainedHighTicks = 1

		store, err := NewStore(cfg.StateDir)
		if err != nil {
			t.Fatal(err)
		}
		ctrl := NewController(cfg, store, fly, prober)
		res, err := ctrl.HandleTick(context.Background(), 10000)
		if err != nil {
			t.Fatalf("expected ambiguous timeout to adopt existing machine and succeed, got err=%v", err)
		}
		if res.Action != "scale_out_admitted" {
			t.Fatalf("expected scale_out_admitted, got %+v", res)
		}
		if fly.createCalls != 1 {
			t.Fatalf("expected exactly 1 CreateMachine call, got %d", fly.createCalls)
		}
	})

	// Case B: Fly did NOT create the machine -> marks unresolved and blocks duplicate creates on subsequent ticks.
	t.Run("timeout_without_machine_marks_unresolved_and_blocks_duplicates", func(t *testing.T) {
		baseM, baseV := baselineFixture()
		fly := newMockFly([]Machine{baseM}, []Volume{baseV})
		fly.createMachineErr = context.DeadlineExceeded
		fly.createMachineLeak = false
		prober := newMockProber(900, 1024)
		cfg := testConfig(t)
		cfg.Mode = ModeEnforce
		cfg.SustainedHighTicks = 1

		store, err := NewStore(cfg.StateDir)
		if err != nil {
			t.Fatal(err)
		}
		ctrl := NewController(cfg, store, fly, prober)
		res, _ := ctrl.HandleTick(context.Background(), 10000)
		if res.Action != "scale_out_unresolved" {
			t.Fatalf("expected scale_out_unresolved, got %+v", res)
		}

		// Subsequent tick must stay blocked without creating another volume or machine.
		fly.createMachineErr = nil
		res2, err := ctrl.HandleTick(context.Background(), 70000)
		if err != nil {
			t.Fatal(err)
		}
		if res2.Action != "blocked_unresolved_op" {
			t.Fatalf("expected blocked_unresolved_op, got %+v", res2)
		}
		if fly.volumeCalls != 1 || fly.createCalls != 1 {
			t.Fatalf("expected no duplicate volume/machine creates, got vol=%d create=%d", fly.volumeCalls, fly.createCalls)
		}
	})
}

func TestBaselineProtection_AndReplicaLimitsAndCooldowns(t *testing.T) {
	baseM, baseV := baselineFixture()
	fly := newMockFly([]Machine{baseM}, []Volume{baseV})
	prober := newMockProber(10, 1024) // very low load
	cfg := testConfig(t)
	cfg.Mode = ModeEnforce
	cfg.AutoRemoveEnabled = true
	cfg.SustainedLowTicks = 1

	store, err := NewStore(cfg.StateDir)
	if err != nil {
		t.Fatal(err)
	}
	ctrl := NewController(cfg, store, fly, prober)

	// Even with low load and auto_remove=true, baseline alone must never be removed.
	res, err := ctrl.HandleTick(context.Background(), 10000)
	if err != nil {
		t.Fatal(err)
	}
	if res.Action != "noop" {
		t.Fatalf("expected noop when only baseline exists, got %+v", res)
	}
	if fly.stopCalls != 0 || fly.deleteCalls != 0 {
		t.Fatalf("baseline machine must never be stopped or deleted")
	}

	// With MaxReplicas=1, high load must not scale out.
	prober.activeConns = 950
	cfg.MaxReplicas = 1
	cfg.SustainedHighTicks = 1
	ctrl2 := NewController(cfg, store, fly, prober)
	res2, err := ctrl2.HandleTick(context.Background(), 70000)
	if err != nil {
		t.Fatal(err)
	}
	if res2.Action != "noop" || fly.createCalls != 0 {
		t.Fatalf("expected MaxReplicas=1 to block scale-out, got %+v", res2)
	}
}

func TestMeteringSafeScaleIn_DeferOnUnconfirmedAndRetainVolumeOnSuccess(t *testing.T) {
	baseM, baseV := baselineFixture()
	burstM := Machine{
		ID:        "m_burst_1",
		Region:    "sin",
		State:     "started",
		PrivateIP: "fdaa:0:1::11",
		CreatedAt: "2026-11-02T00:00:00Z",
		Config: MachineConfig{
			Guest:    GuestConfig{CPUKind: "shared", CPUs: 4, MemoryMB: 1024},
			Mounts:   []MountConfig{{Volume: "vol_burst_1", Path: "/var/lib/air-gateway"}},
			Metadata: map[string]string{"air_role": "burst"},
		},
	}
	burstV := Volume{
		ID:                "vol_burst_1",
		Name:              "air_gw_burst_1",
		Region:            "sin",
		SizeGB:            1,
		AttachedMachineID: "m_burst_1",
	}

	// 1. Unconfirmed metering or wrong op_id defers scale-in and restores admission.
	t.Run("unconfirmed_metering_defers_and_restores_admission", func(t *testing.T) {
		fly := newMockFly([]Machine{baseM, burstM}, []Volume{baseV, burstV})
		prober := newMockProber(20, 1024)
		prober.drainResultFn = func(_ Machine, _ string) (*DrainResult, error) {
			return &DrainResult{
				OpID:              "stale_wrong_op",
				Drained:           true,
				MeteringConfirmed: false,
				PendingBatches:    2,
			}, nil
		}
		cfg := testConfig(t)
		cfg.Mode = ModeEnforce
		cfg.AutoRemoveEnabled = true
		cfg.SustainedLowTicks = 1

		store, _ := NewStore(cfg.StateDir)
		ctrl := NewController(cfg, store, fly, prober)
		res, err := ctrl.HandleTick(context.Background(), 100000)
		if err != nil {
			t.Fatal(err)
		}
		if res.Action != "scale_in_deferred" {
			t.Fatalf("expected scale_in_deferred, got %+v", res)
		}
		if fly.stopCalls != 0 || fly.deleteCalls != 0 {
			t.Fatalf("must not stop or delete machine when metering ack is unconfirmed")
		}
		m, _ := fly.GetMachine(context.Background(), "m_burst_1")
		if m.Cordoned {
			t.Fatalf("expected skip_service_registration=false restored after deferred drain")
		}
	})

	// 2. Unhealthy baseline defers scale-in.
	t.Run("unhealthy_baseline_defers_scale_in", func(t *testing.T) {
		fly := newMockFly([]Machine{baseM, burstM}, []Volume{baseV, burstV})
		prober := newMockProber(20, 1024)
		prober.readinessByID["m_baseline"] = &ReadinessReport{Ready: false, Status: "not_ready"}
		cfg := testConfig(t)
		cfg.Mode = ModeEnforce
		cfg.AutoRemoveEnabled = true
		cfg.SustainedLowTicks = 1

		store, _ := NewStore(cfg.StateDir)
		ctrl := NewController(cfg, store, fly, prober)
		res, err := ctrl.HandleTick(context.Background(), 100000)
		if err != nil {
			t.Fatal(err)
		}
		if res.Action != "defer_scale_in_baseline_unhealthy" {
			t.Fatalf("expected defer_scale_in_baseline_unhealthy, got %+v", res)
		}
		if prober.cordonCalls != 0 || fly.deleteCalls != 0 {
			t.Fatalf("must not cordon or delete burst when baseline is unhealthy")
		}
	})

	// 3. Confirmed op-bound drain stops, confirms stopped, deletes ONLY burst Machine, retains volume.
	t.Run("confirmed_drain_deletes_burst_only_and_retains_volume", func(t *testing.T) {
		fly := newMockFly([]Machine{baseM, burstM}, []Volume{baseV, burstV})
		prober := newMockProber(20, 1024)
		cfg := testConfig(t)
		cfg.Mode = ModeEnforce
		cfg.AutoRemoveEnabled = true
		cfg.SustainedLowTicks = 2

		store, _ := NewStore(cfg.StateDir)
		ctrl := NewController(cfg, store, fly, prober)
		if _, err := ctrl.HandleTick(context.Background(), 100000); err != nil {
			t.Fatal(err)
		}
		res, err := ctrl.HandleTick(context.Background(), 160000)
		if err != nil {
			t.Fatal(err)
		}
		if res.Action != "scale_in_deleted_machine_retained_volume" || res.RetainedVolumeID != "vol_burst_1" {
			t.Fatalf("expected scale_in_deleted_machine_retained_volume, got %+v", res)
		}
		machines, _ := fly.ListMachines(context.Background())
		if len(machines) != 1 || machines[0].ID != "m_baseline" {
			t.Fatalf("expected only baseline machine remaining, got %+v", machines)
		}
		vols, _ := fly.ListVolumes(context.Background())
		if len(vols) != 2 {
			t.Fatalf("expected retained burst volume, got %d volumes", len(vols))
		}
		for _, v := range vols {
			if v.ID == "vol_burst_1" && v.AttachedMachineID != "" {
				t.Fatalf("expected retained burst volume to be detached, got %+v", v)
			}
		}
	})
}

func TestNetGatewayProber_VerifyPostgresTLS_CertificateAndHostnameValidation(t *testing.T) {
	// Generate a private CA and a leaf certificate for air-pg-gateway.fly.dev.
	caKey, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	caTmpl := &x509.Certificate{
		SerialNumber:          big.NewInt(1),
		Subject:               pkix.Name{CommonName: "AIR Test CA"},
		NotBefore:             time.Now().Add(-time.Hour),
		NotAfter:              time.Now().Add(time.Hour),
		KeyUsage:              x509.KeyUsageCertSign | x509.KeyUsageCRLSign,
		BasicConstraintsValid: true,
		IsCA:                  true,
	}
	caDER, err := x509.CreateCertificate(rand.Reader, caTmpl, caTmpl, &caKey.PublicKey, caKey)
	if err != nil {
		t.Fatal(err)
	}
	caCert, _ := x509.ParseCertificate(caDER)
	caPool := x509.NewCertPool()
	caPool.AddCert(caCert)

	leafKey, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	leafTmpl := &x509.Certificate{
		SerialNumber: big.NewInt(2),
		Subject:      pkix.Name{CommonName: "air-pg-gateway.fly.dev"},
		NotBefore:    time.Now().Add(-time.Hour),
		NotAfter:     time.Now().Add(time.Hour),
		KeyUsage:     x509.KeyUsageDigitalSignature | x509.KeyUsageKeyEncipherment,
		ExtKeyUsage:  []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth},
		DNSNames:     []string{"air-pg-gateway.fly.dev"},
	}
	leafDER, err := x509.CreateCertificate(rand.Reader, leafTmpl, caTmpl, &leafKey.PublicKey, caKey)
	if err != nil {
		t.Fatal(err)
	}
	tlsCert := tls.Certificate{
		Certificate: [][]byte{leafDER},
		PrivateKey:  leafKey,
	}

	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer ln.Close()
	port := ln.Addr().(*net.TCPAddr).Port

	go func() {
		for {
			c, err := ln.Accept()
			if err != nil {
				return
			}
			go func(conn net.Conn) {
				defer conn.Close()
				var hdr [8]byte
				if _, err := io.ReadFull(conn, hdr[:]); err != nil {
					return
				}
				if binary.BigEndian.Uint32(hdr[4:8]) != pgSSLRequestCode {
					return
				}
				_, _ = conn.Write([]byte{'S'})
				tc := tls.Server(conn, &tls.Config{
					MinVersion:   tls.VersionTLS12,
					Certificates: []tls.Certificate{tlsCert},
				})
				_ = tc.Handshake()
			}(c)
		}
	}()

	m := Machine{ID: "m_tls", PrivateIP: "127.0.0.1"}

	// Valid CA + matching hostname succeeds.
	validProber := NewNetGatewayProber("", 8082, port, "air-pg-gateway.fly.dev", caPool)
	if err := validProber.VerifyPostgresTLS(context.Background(), m); err != nil {
		t.Fatalf("expected valid PG TLS probe to succeed, got %v", err)
	}

	// Wrong hostname fails validation.
	wrongHostProber := NewNetGatewayProber("", 8082, port, "wrong-host.fly.dev", caPool)
	if err := wrongHostProber.VerifyPostgresTLS(context.Background(), m); err == nil {
		t.Fatalf("expected hostname mismatch to fail PG TLS probe")
	}

	// Untrusted CA fails validation.
	emptyPool := x509.NewCertPool()
	untrustedProber := NewNetGatewayProber("", 8082, port, "air-pg-gateway.fly.dev", emptyPool)
	if err := untrustedProber.VerifyPostgresTLS(context.Background(), m); err == nil {
		t.Fatalf("expected untrusted CA to fail PG TLS probe")
	}
}

func TestHTTPServer_AuthAndStatus(t *testing.T) {
	baseM, baseV := baselineFixture()
	fly := newMockFly([]Machine{baseM}, []Volume{baseV})
	prober := newMockProber(100, 1024)
	cfg := testConfig(t)
	cfg.InternalToken = "secret-token"
	store, _ := NewStore(cfg.StateDir)
	ctrl := NewController(cfg, store, fly, prober)
	srv := NewHTTPServer("127.0.0.1:0", cfg.InternalToken, ctrl)

	reqHealth := httptest.NewRequest(http.MethodGet, "/healthz", nil)
	recHealth := httptest.NewRecorder()
	srv.serveHTTP(recHealth, reqHealth)
	if recHealth.Code != http.StatusOK || !strings.Contains(recHealth.Body.String(), `"decision_only"`) {
		t.Fatalf("expected 200 decision_only on /healthz, got %d %s", recHealth.Code, recHealth.Body.String())
	}

	reqUnauth := httptest.NewRequest(http.MethodGet, "/status", nil)
	recUnauth := httptest.NewRecorder()
	srv.serveHTTP(recUnauth, reqUnauth)
	if recUnauth.Code != http.StatusUnauthorized {
		t.Fatalf("expected 401 on unauthenticated /status, got %d", recUnauth.Code)
	}

	reqAuth := httptest.NewRequest(http.MethodGet, "/status", nil)
	reqAuth.Header.Set("X-Air-Internal-Token", "secret-token")
	recAuth := httptest.NewRecorder()
	srv.serveHTTP(recAuth, reqAuth)
	if recAuth.Code != http.StatusOK {
		t.Fatalf("expected 200 on authenticated /status, got %d", recAuth.Code)
	}
	var snap StatusSnapshot
	if err := json.Unmarshal(recAuth.Body.Bytes(), &snap); err != nil {
		t.Fatal(err)
	}
	if snap.Mode != ModeDecisionOnly {
		t.Fatalf("expected decision_only in status, got %s", snap.Mode)
	}
}

func TestFlyMachineRoutingUsesCreateFlagAndDedicatedEndpoints(t *testing.T) {
	var calls []string
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		calls = append(calls, r.Method+" "+r.URL.Path)
		if r.URL.Path == "/apps/staging/machines" {
			var payload struct {
				SkipRegistration bool           `json:"skip_service_registration"`
				Config           map[string]any `json:"config"`
			}
			if err := json.NewDecoder(r.Body).Decode(&payload); err != nil || !payload.SkipRegistration {
				t.Errorf("expected a top-level skip_service_registration flag, got %+v, %v", payload, err)
			}
			if _, exists := payload.Config["skip_service_registration"]; exists {
				t.Error("unexpected nested skip_service_registration")
			}
			_, _ = io.WriteString(w, `{"id":"burst"}`)
		}
	}))
	defer srv.Close()

	client := NewHTTPFlyClient(srv.URL, "staging", "test-token", time.Second)
	ctx := context.Background()
	if _, err := client.CreateMachine(ctx, CreateMachineRequest{SkipServiceRegistration: true}); err != nil {
		t.Fatal(err)
	}
	for _, cordoned := range []bool{true, false} {
		if err := client.SetMachineCordoned(ctx, "burst", cordoned); err != nil {
			t.Fatal(err)
		}
	}
	want := "POST /apps/staging/machines,POST /apps/staging/machines/burst/cordon,POST /apps/staging/machines/burst/uncordon"
	if got := strings.Join(calls, ","); got != want {
		t.Fatalf("unexpected Machine API calls: %s", got)
	}
}

func TestScaleInRestartDoesNotDeleteMachineStoppedBeforeFlush(t *testing.T) {
	baseline, volume := baselineFixture()
	burst := Machine{
		ID: "burst", State: "stopped", Cordoned: true,
		Config: MachineConfig{Metadata: map[string]string{"air_role": "burst"}},
	}
	fly := newMockFly([]Machine{baseline, burst}, []Volume{volume})
	cfg := testConfig(t)
	cfg.Mode, cfg.AutoRemoveEnabled = ModeEnforce, true
	store, err := NewStore(cfg.StateDir)
	if err != nil {
		t.Fatal(err)
	}
	if err := store.Update(func(state *PersistentState) {
		state.Operations["drain"] = &Operation{
			OpID: "drain", Kind: OpKindScaleIn, MachineID: burst.ID, State: OpStateDraining,
		}
	}); err != nil {
		t.Fatal(err)
	}
	p := newMockProber(0, 256)
	p.metricsErr = errors.New("metrics unavailable")
	ctrl := NewController(cfg, store, fly, p)
	if _, err := ctrl.HandleTick(context.Background(), 1000); err != nil {
		t.Fatal(err)
	}
	if got := store.Snapshot().Operations["drain"].State; got != OpStateDeferred {
		t.Fatalf("expected deferred retirement, got %s", got)
	}
	if fly.deleteCalls != 0 || fly.stopCalls != 0 {
		t.Fatal("recovery must retain a Machine stopped before metering was confirmed")
	}
}

func TestScaleInNeverSelectsUnmanagedMachine(t *testing.T) {
	baseline, volume := baselineFixture()
	unmanaged := Machine{ID: "manual", State: "started"}
	fly := newMockFly([]Machine{baseline, unmanaged}, []Volume{volume})
	cfg := testConfig(t)
	cfg.Mode, cfg.AutoRemoveEnabled, cfg.SustainedLowTicks = ModeEnforce, true, 1
	store, err := NewStore(cfg.StateDir)
	if err != nil {
		t.Fatal(err)
	}
	res, err := NewController(cfg, store, fly, newMockProber(0, 256)).HandleTick(context.Background(), 1000)
	if err != nil || res.Action != "noop" || fly.routingCalls != 0 || fly.deleteCalls != 0 {
		t.Fatalf("unmanaged Machine must be untouched, got %+v, %v", res, err)
	}
}

func TestScaleOutThenInReusesTheDetachedVolume(t *testing.T) {
	baseline, volume := baselineFixture()
	fly := newMockFly([]Machine{baseline}, []Volume{volume})
	cfg := testConfig(t)
	cfg.Mode, cfg.AutoRemoveEnabled = ModeEnforce, true
	cfg.SustainedHighTicks, cfg.SustainedLowTicks = 1, 1
	store, err := NewStore(cfg.StateDir)
	if err != nil {
		t.Fatal(err)
	}
	prober := newMockProber(900, 1024)
	ctrl := NewController(cfg, store, fly, prober)
	tick := func(ms int64, want string) TickResult {
		t.Helper()
		result, err := ctrl.HandleTick(context.Background(), ms)
		if err != nil || result.Action != want {
			t.Fatalf("expected %s, got %+v, %v", want, result, err)
		}
		return result
	}
	first := tick(1000, "scale_out_admitted")
	prober.activeConns = 0
	tick(2000, "noop")
	tick(61000, "scale_in_deleted_machine_retained_volume")
	prober.activeConns = 900
	second := tick(121000, "scale_out_admitted")
	if first.MachineID == second.MachineID || first.RetainedVolumeID != second.RetainedVolumeID || fly.volumeCalls != 1 {
		t.Fatalf("expected new burst Machine on the existing volume, got first=%+v second=%+v", first, second)
	}
}

func TestServerMemoryScaleOutAt70Pct(t *testing.T) {
	baseline, volume := baselineFixture()
	baseline.Config.Mounts = []MountConfig{{Volume: volume.ID, Path: "/var/lib/air"}}
	fly := newMockFly([]Machine{baseline}, []Volume{volume})
	prober := newMockProber(0, 0)
	prober.memTotalBytes = 1024 * 1024 * 1024
	prober.memUsedBytes = 665 * 1024 * 1024
	prober.memTotalBytes = 1024 * 1024 * 1024
	prober.memUsedBytes = 750 * 1024 * 1024
	prober.memUtilPct = 73.2

	cfg := testConfig(t)
	cfg.AppName = "air-pg-server"
	cfg.TargetType = "server"
	cfg.Mode = ModeEnforce
	cfg.HighMemUtilPct = 70
	cfg.SustainedHighTicks = 1
	cfg.BurstCPUKind = "shared"
	cfg.BurstCPUs = 2
	cfg.BurstMemoryMB = 1024
	cfg.BurstVolumeSizeGB = 1
	cfg.BurstMountPath = "/var/lib/air"

	store, err := NewStore(cfg.StateDir)
	if err != nil {
		t.Fatal(err)
	}
	ctrl := NewController(cfg, store, fly, prober)
	res, err := ctrl.HandleTick(context.Background(), 1000)
	if err != nil {
		t.Fatal(err)
	}
	if res.Action != "scale_out_admitted" {
		t.Fatalf("expected scale_out_admitted, got %+v", res)
	}
	if res.PeakMemUtilPct < 70 {
		t.Fatalf("expected peak_mem_util_pct >= 70, got %.2f", res.PeakMemUtilPct)
	}
	burst, err := fly.GetMachine(context.Background(), res.MachineID)
	if err != nil {
		t.Fatal(err)
	}
	if burst.Config.Guest.CPUKind != "shared" || burst.Config.Guest.CPUs != 2 || burst.Config.Guest.MemoryMB != 1024 {
		t.Fatalf("unexpected guest config: %+v", burst.Config.Guest)
	}
	if len(burst.Config.Mounts) != 1 || burst.Config.Mounts[0].Path != "/var/lib/air" {
		t.Fatalf("unexpected mount config: %+v", burst.Config.Mounts)
	}
}

func TestSocketPushTriggersImmediateScaleOut(t *testing.T) {
	baseline, volume := baselineFixture()
	baseline.Config.Mounts = []MountConfig{{Volume: volume.ID, Path: "/var/lib/air"}}
	fly := newMockFly([]Machine{baseline}, []Volume{volume})
	prober := newMockProber(0, 0)
	prober.memTotalBytes = 1024 * 1024 * 1024
	prober.memUsedBytes = 665 * 1024 * 1024
	prober.metricsErr = context.DeadlineExceeded // HTTP polling must NOT be used when socket sample is fresh.

	cfg := testConfig(t)
	cfg.AppName = "air-pg-server"
	cfg.TargetType = "server"
	cfg.Mode = ModeEnforce
	cfg.HighMemUtilPct = 70
	cfg.SustainedHighTicks = 1
	cfg.BurstCPUKind = "shared"
	cfg.BurstCPUs = 2
	cfg.BurstMemoryMB = 1024
	cfg.BurstVolumeSizeGB = 1
	cfg.BurstMountPath = "/var/lib/air"

	hub := NewSocketMetricsHub(70)
	srv := NewSocketServer("127.0.0.1:0", cfg.InternalToken, hub)
	if err := srv.Start(); err != nil {
		t.Fatal(err)
	}
	defer srv.Stop()

	store, err := NewStore(cfg.StateDir)
	if err != nil {
		t.Fatal(err)
	}
	ctrl := NewController(cfg, store, fly, prober)
	ctrl.SetSocketHub(hub)

	conn, err := net.Dial("tcp", srv.Addr())
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()

	_, err = conn.Write([]byte(`{"token":"` + cfg.InternalToken + `","machine_id":"m_baseline","active_tenants":9,"memory":{"used_bytes":780000000,"total_bytes":1073741824,"util_pct":72.6}}` + "\n"))
	if err != nil {
		t.Fatal(err)
	}

	select {
	case <-hub.NotifyCh():
	case <-time.After(2 * time.Second):
		t.Fatal("expected immediate socket notification on >=70% memory frame")
	}

	res, err := ctrl.HandleTick(context.Background(), 2000)
	if err != nil {
		t.Fatal(err)
	}
	if res.Action != "scale_out_admitted" {
		t.Fatalf("expected scale_out_admitted from socket metrics, got %+v", res)
	}
	if prober.metricsCalls != 0 {
		t.Fatalf("expected 0 HTTP FetchMetrics polls when socket metrics are fresh, got %d", prober.metricsCalls)
	}
}

func TestTieredBurstSizingUpTo10Machines(t *testing.T) {
	baseline := Machine{
		ID:     "m_baseline",
		Region: "sin",
		State:  "started",
		Config: MachineConfig{
			Image: "registry.fly.io/air-pg-server:latest",
			Guest: GuestConfig{CPUKind: "shared", CPUs: 2, MemoryMB: 1024},
		},
	}
	volume := Volume{ID: "vol_base", Name: "air_data", Region: "sin", SizeGB: 2, AttachedMachineID: "m_baseline"}
	fly := newMockFly([]Machine{baseline}, []Volume{volume})
	prober := newMockProber(0, 0)
	prober.memTotalBytes = 1024 * 1024 * 1024
	prober.memUsedBytes = 665 * 1024 * 1024

	cfg := testConfig(t)
	cfg.AppName = "air-pg-server"
	cfg.TargetType = "server"
	cfg.Mode = ModeEnforce
	cfg.MaxReplicas = 10
	cfg.HighMemUtilPct = 65
	cfg.SustainedHighTicks = 1
	cfg.ScaleOutCooldown = 0
	cfg.BurstTiers = parseBurstTiers("shared:1:1024,shared:2:2048,shared:2:4096,shared:4:6144,shared:4:8192", "shared")
	cfg.BurstVolumeSizeGB = 1
	cfg.BurstMountPath = "/var/lib/air"

	store, err := NewStore(cfg.StateDir)
	if err != nil {
		t.Fatal(err)
	}
	ctrl := NewController(cfg, store, fly, prober)

	// Under 65% must not scale out.
	prober.memUtilPct = 64.9
	res, err := ctrl.HandleTick(context.Background(), 1000)
	if err != nil {
		t.Fatal(err)
	}
	if res.Action != "noop" {
		t.Fatalf("expected noop at 64.9%% mem, got %+v", res)
	}

	// At >= 65%, scale out 9 times (reaching 10 total machines) following the tiered schedule.
	expected := []BurstTier{
		{CPUKind: "shared", CPUs: 1, MemoryMB: 1024},
		{CPUKind: "shared", CPUs: 2, MemoryMB: 2048},
		{CPUKind: "shared", CPUs: 2, MemoryMB: 4096},
		{CPUKind: "shared", CPUs: 4, MemoryMB: 6144},
		{CPUKind: "shared", CPUs: 4, MemoryMB: 8192},
		{CPUKind: "shared", CPUs: 4, MemoryMB: 8192},
		{CPUKind: "shared", CPUs: 4, MemoryMB: 8192},
		{CPUKind: "shared", CPUs: 4, MemoryMB: 8192},
		{CPUKind: "shared", CPUs: 4, MemoryMB: 8192},
	}

	prober.memUtilPct = 66.0
	for i, want := range expected {
		res, err := ctrl.HandleTick(context.Background(), int64(2000+i*1000))
		if err != nil {
			t.Fatalf("burst %d: %v", i+1, err)
		}
		if res.Action != "scale_out_admitted" {
			t.Fatalf("burst %d: expected scale_out_admitted, got %+v", i+1, res)
		}
		created, ok := fly.machines[res.MachineID]
		if !ok {
			t.Fatalf("burst %d: machine %s missing from mock fly", i+1, res.MachineID)
		}
		if created.Config.Guest.CPUKind != want.CPUKind ||
			created.Config.Guest.CPUs != want.CPUs ||
			created.Config.Guest.MemoryMB != want.MemoryMB {
			t.Fatalf("burst %d: got guest %+v, want %+v", i+1, created.Config.Guest, want)
		}
	}

	// 10th machine reached: another tick at >=65% must not scale out.
	res, err = ctrl.HandleTick(context.Background(), 20000)
	if err != nil {
		t.Fatal(err)
	}
	if res.Action != "noop" || res.ActiveMachines != 10 {
		t.Fatalf("expected noop at max 10 machines, got %+v", res)
	}
}

func TestCreateBurstRetriesOnVolumeNotFound(t *testing.T) {
	baseline := Machine{
		ID:     "m_baseline",
		Region: "sin",
		State:  "started",
		Config: MachineConfig{
			Image: "registry.fly.io/air-pg-server:latest",
			Guest: GuestConfig{CPUKind: "shared", CPUs: 2, MemoryMB: 1024},
		},
	}
	volume := Volume{ID: "vol_base", Name: "air_data", Region: "sin", SizeGB: 2, AttachedMachineID: "m_baseline"}
	fly := newMockFly([]Machine{baseline}, []Volume{volume})
	fly.transientVolNotFound = 2
	prober := newMockProber(0, 0)
	prober.memTotalBytes = 1024 * 1024 * 1024
	prober.memUsedBytes = 750 * 1024 * 1024
	prober.memUtilPct = 73.2

	cfg := testConfig(t)
	cfg.AppName = "air-pg-server"
	cfg.TargetType = "server"
	cfg.Mode = ModeEnforce
	cfg.HighMemUtilPct = 65
	cfg.SustainedHighTicks = 1
	cfg.BurstTiers = parseBurstTiers("shared:1:1024", "shared")

	store, err := NewStore(cfg.StateDir)
	if err != nil {
		t.Fatal(err)
	}
	ctrl := NewController(cfg, store, fly, prober)
	ctrl.sleepFn = func(context.Context, time.Duration) error { return nil }

	res, err := ctrl.HandleTick(context.Background(), 1000)
	if err != nil {
		t.Fatal(err)
	}
	if res.Action != "scale_out_admitted" {
		t.Fatalf("expected scale_out_admitted after volume-not-found retries, got %+v", res)
	}
	if fly.createCalls != 3 {
		t.Fatalf("expected 3 CreateMachine calls (2 retries + success), got %d", fly.createCalls)
	}
}

func TestExecuteScaleOutIgnoresDestroyedVolumes(t *testing.T) {
	baseline := Machine{
		ID:     "m_baseline",
		Region: "sin",
		State:  "started",
		Config: MachineConfig{
			Image: "registry.fly.io/air-pg-server:latest",
			Guest: GuestConfig{CPUKind: "shared", CPUs: 2, MemoryMB: 1024},
		},
	}
	baseVol := Volume{ID: "vol_base", Name: "air_data", State: "created", Region: "sin", SizeGB: 2, AttachedMachineID: "m_baseline"}
	destroyedVol := Volume{ID: "vol_old_destroyed", Name: "air_gw_burst_old", State: "pending_destroy", Region: "sin", SizeGB: 1, AttachedMachineID: ""}
	fly := newMockFly([]Machine{baseline}, []Volume{baseVol, destroyedVol})
	prober := newMockProber(0, 0)
	prober.memTotalBytes = 1024 * 1024 * 1024
	prober.memUsedBytes = 750 * 1024 * 1024
	prober.memUtilPct = 73.2

	cfg := testConfig(t)
	cfg.AppName = "air-pg-server"
	cfg.TargetType = "server"
	cfg.Mode = ModeEnforce
	cfg.HighMemUtilPct = 65
	cfg.SustainedHighTicks = 1
	cfg.BurstTiers = parseBurstTiers("shared:1:1024", "shared")

	store, err := NewStore(cfg.StateDir)
	if err != nil {
		t.Fatal(err)
	}
	ctrl := NewController(cfg, store, fly, prober)

	res, err := ctrl.HandleTick(context.Background(), 1000)
	if err != nil {
		t.Fatal(err)
	}
	if res.Action != "scale_out_admitted" {
		t.Fatalf("expected scale_out_admitted, got %+v", res)
	}
	if res.RetainedVolumeID == destroyedVol.ID {
		t.Fatalf("must not reuse destroyed/pending_destroy volume %s", destroyedVol.ID)
	}
	if fly.volumeCalls != 1 {
		t.Fatalf("expected 1 new CreateVolume call, got %d", fly.volumeCalls)
	}
}

func TestGatewayBurstScalesGoMemLimitAndReportsReadinessReason(t *testing.T) {
	baseline := Machine{
		ID:     "m_baseline",
		Region: "sin",
		State:  "started",
		Config: MachineConfig{
			Image: "registry.fly.io/air-pg-gateway:latest",
			Env: map[string]string{
				"GOMEMLIMIT": "180MiB",
			},
			Guest: GuestConfig{CPUKind: "shared", CPUs: 1, MemoryMB: 256},
		},
	}
	volume := Volume{ID: "vol_base", Name: "air_gateway_metering", Region: "sin", State: "created", SizeGB: 1, AttachedMachineID: "m_baseline"}
	fly := newMockFly([]Machine{baseline}, []Volume{volume})
	prober := newMockProber(100, 1000)
	prober.memTotalBytes = 256 * 1024 * 1024
	prober.memUsedBytes = 180 * 1024 * 1024
	prober.memUtilPct = 70.3
	prober.tlsErr = errors.New("x509: certificate signed by unknown authority")

	cfg := testConfig(t)
	cfg.AppName = "air-pg-gateway"
	cfg.TargetType = "gateway"
	cfg.Mode = ModeEnforce
	cfg.HighMemUtilPct = 65
	cfg.SustainedHighTicks = 1
	cfg.ScaleOutCooldown = 0
	cfg.BurstTiers = parseBurstTiers("shared:2:1024,shared:2:2048", "shared")

	store, err := NewStore(cfg.StateDir)
	if err != nil {
		t.Fatal(err)
	}
	ctrl := NewController(cfg, store, fly, prober)

	// Tick 1: TLS verification fails -> reason must include tls_pg error and GOMEMLIMIT must be scaled to 768MiB.
	res, err := ctrl.HandleTick(context.Background(), 1000)
	if err != nil {
		t.Fatal(err)
	}
	if res.Action != "scale_out_failed_readiness" {
		t.Fatalf("expected scale_out_failed_readiness, got %+v", res)
	}
	if !strings.Contains(res.Reason, "tls_pg: x509: certificate signed by unknown authority") {
		t.Fatalf("expected detailed tls_pg reason, got %q", res.Reason)
	}
	burstMachine := fly.machines[res.MachineID]
	if got := burstMachine.Config.Env["GOMEMLIMIT"]; got != "768MiB" {
		t.Fatalf("expected 1GB burst GOMEMLIMIT=768MiB, got %q", got)
	}

	// Tick 2: continueScaleOut must preserve non-zero ActiveMachines instead of logging active=0.
	res2, err := ctrl.HandleTick(context.Background(), 2000)
	if err != nil {
		t.Fatal(err)
	}
	if res2.Action != "scale_out_failed_readiness" || res2.ActiveMachines < 1 {
		t.Fatalf("expected scale_out_failed_readiness with ActiveMachines>=1, got %+v", res2)
	}

	// Tick 3: once TLS succeeds, burst is admitted cleanly.
	prober.tlsErr = nil
	res3, err := ctrl.HandleTick(context.Background(), 3000)
	if err != nil {
		t.Fatal(err)
	}
	if res3.Action != "scale_out_admitted" || res3.ActiveMachines < 1 {
		t.Fatalf("expected scale_out_admitted with ActiveMachines>=1, got %+v", res3)
	}
}

func TestScaleOutWaitsUntilNewBurstAlsoReachesHighMem(t *testing.T) {
	baseline := Machine{
		ID:     "m_baseline",
		Region: "sin",
		State:  "started",
		Config: MachineConfig{
			Image: "registry.fly.io/air-pg-server:latest",
			Guest: GuestConfig{CPUKind: "shared", CPUs: 2, MemoryMB: 1024},
		},
	}
	vol := Volume{ID: "vol_base", Name: "air_server_data", Region: "sin", State: "created", SizeGB: 10, AttachedMachineID: "m_baseline"}
	fly := newMockFly([]Machine{baseline}, []Volume{vol})
	prober := newMockProber(0, 0)
	prober.memTotalBytes = 1024 * 1024 * 1024
	prober.memUsedBytes = 750 * 1024 * 1024
	prober.memUtilPct = 70.0

	cfg := testConfig(t)
	cfg.AppName = "air-pg-server"
	cfg.TargetType = "server"
	cfg.Mode = ModeEnforce
	cfg.MaxReplicas = 10
	cfg.HighMemUtilPct = 65
	cfg.SustainedHighTicks = 1
	cfg.ScaleOutCooldown = 0
	cfg.BurstTiers = parseBurstTiers("shared:1:1024,shared:2:2048", "shared")

	store, err := NewStore(cfg.StateDir)
	if err != nil {
		t.Fatal(err)
	}
	ctrl := NewController(cfg, store, fly, prober)
	hub := NewSocketMetricsHub(65)
	ctrl.SetSocketHub(hub)

	report := func(id string, used, total uint64, pct float64) {
		var f SocketMetricsFrame
		f.MachineID = id
		f.Memory.UsedBytes = used
		f.Memory.TotalBytes = total
		f.Memory.UtilPct = pct
		hub.Record(f, time.Now())
	}

	// Only baseline exists at 70% -> creates 1GB burst #1.
	report("m_baseline", 700<<20, 1000<<20, 70.0)
	res, err := ctrl.HandleTick(context.Background(), 1000)
	if err != nil {
		t.Fatal(err)
	}
	if res.Action != "scale_out_admitted" {
		t.Fatalf("expected first burst scale_out_admitted, got %+v", res)
	}
	burst1ID := res.MachineID

	// Baseline is still at 70%, but burst #1 is at 20% -> must NOT scale out again.
	report("m_baseline", 700<<20, 1000<<20, 70.0)
	report(burst1ID, 200<<20, 1000<<20, 20.0)
	res2, err := ctrl.HandleTick(context.Background(), 2000)
	if err != nil {
		t.Fatal(err)
	}
	if res2.Action != "noop" {
		t.Fatalf("expected noop while burst #1 is at 20%% RAM, got %+v", res2)
	}

	// Once burst #1 ALSO reaches 66% RAM -> creates 2GB burst #2.
	report(burst1ID, 660<<20, 1000<<20, 66.0)
	res3, err := ctrl.HandleTick(context.Background(), 3000)
	if err != nil {
		t.Fatal(err)
	}
	if res3.Action != "scale_out_admitted" {
		t.Fatalf("expected second burst once burst #1 reaches 66%%, got %+v", res3)
	}
	if got := fly.machines[res3.MachineID].Config.Guest.MemoryMB; got != 2048 {
		t.Fatalf("expected second burst to be 2048MB, got %d", got)
	}
}

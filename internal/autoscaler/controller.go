package autoscaler

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"fmt"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"
)

// TickResult describes the outcome of a single autoscaler control loop tick.
type TickResult struct {
	Action           string  `json:"action"`
	Mode             string  `json:"mode"`
	OpID             string  `json:"op_id,omitempty"`
	MachineID        string  `json:"machine_id,omitempty"`
	RetainedVolumeID string  `json:"retained_volume_id,omitempty"`
	ActiveMachines   int     `json:"active_machines"`
	BaselineID       string  `json:"baseline_id,omitempty"`
	ActiveConns      int64   `json:"active_conns"`
	MaxConns         int     `json:"max_conns"`
	UtilPct          float64 `json:"util_pct"`
	PeakUtilPct      float64 `json:"peak_util_pct"`
	PeakMemUtilPct   float64 `json:"peak_mem_util_pct,omitempty"`
	AvgMemUtilPct    float64 `json:"avg_mem_util_pct,omitempty"`
	SpareConns       int     `json:"spare_conns"`
	HighTicks        int     `json:"high_ticks"`
	LowTicks         int     `json:"low_ticks"`
	Reason           string  `json:"reason,omitempty"`
}

// StatusSnapshot is returned by GET /status.
type StatusSnapshot struct {
	Mode              string                    `json:"mode"`
	AutoAddEnabled    bool                      `json:"auto_add_enabled"`
	AutoRemoveEnabled bool                      `json:"auto_remove_enabled"`
	BaselineMachineID string                    `json:"baseline_machine_id"`
	MaxReplicas       int                       `json:"max_replicas"`
	State             PersistentState           `json:"state"`
	LastTick          *TickResult               `json:"last_tick,omitempty"`
	LastReconcileAtMs int64                     `json:"last_reconcile_at_ms,omitempty"`
	LastError         string                    `json:"last_error,omitempty"`
	MachinesKnown     map[string]*MachineVolume `json:"machines_known,omitempty"`
}

// Controller implements the native Fly.io gateway autoscaler control loop.
type Controller struct {
	cfg       Config
	store     *Store
	fly       FlyClient
	prober    GatewayProber
	socketHub *SocketMetricsHub

	sleepFn func(ctx context.Context, d time.Duration) error

	mu                sync.Mutex
	inTick            bool
	lastTick          *TickResult
	lastReconcileAtMs int64
	lastError         string
}

// NewController constructs a Controller.
func NewController(cfg Config, store *Store, fly FlyClient, prober GatewayProber) *Controller {
	return &Controller{
		cfg:    cfg,
		store:  store,
		fly:    fly,
		prober: prober,
		sleepFn: func(ctx context.Context, d time.Duration) error {
			if d <= 0 {
				return nil
			}
			t := time.NewTimer(d)
			defer t.Stop()
			select {
			case <-ctx.Done():
				return ctx.Err()
			case <-t.C:
				return nil
			}
		},
	}
}

func newOpID(prefix string) string {
	var b [6]byte
	_, _ = rand.Read(b[:])
	return prefix + "_" + hex.EncodeToString(b[:])
}

// SetSocketHub attaches a push-based SocketMetricsHub to prefer socket metrics over HTTP polling.
func (c *Controller) SetSocketHub(h *SocketMetricsHub) {
	c.mu.Lock()
	c.socketHub = h
	c.mu.Unlock()
}

// ReconcileOnStartup reconciles persisted pending operations against Fly inventory on controller startup.
func (c *Controller) ReconcileOnStartup(ctx context.Context, nowMs int64) error {
	machines, err := c.fly.ListMachines(ctx)
	if err != nil {
		c.setLastError(err.Error())
		return err
	}
	volumes, err := c.fly.ListVolumes(ctx)
	if err != nil {
		c.setLastError(err.Error())
		return err
	}
	if _, err := c.reconcileInventory(machines, volumes, nowMs); err != nil {
		c.setLastError(err.Error())
		return err
	}
	c.mu.Lock()
	c.lastReconcileAtMs = nowMs
	c.lastError = ""
	c.mu.Unlock()
	return nil
}

func (c *Controller) setLastError(msg string) {
	c.mu.Lock()
	c.lastError = msg
	c.mu.Unlock()
}

// Status returns the current controller status and persisted state.
func (c *Controller) Status() StatusSnapshot {
	st := c.store.Snapshot()
	c.mu.Lock()
	var lastTick *TickResult
	if c.lastTick != nil {
		cp := *c.lastTick
		lastTick = &cp
	}
	lastReconcile := c.lastReconcileAtMs
	lastErr := c.lastError
	c.mu.Unlock()

	return StatusSnapshot{
		Mode:              c.cfg.Mode,
		AutoAddEnabled:    c.cfg.AutoAddEnabled,
		AutoRemoveEnabled: c.cfg.AutoRemoveEnabled,
		BaselineMachineID: c.effectiveBaselineIDLocked(nil, st.BaselineMachineID),
		MaxReplicas:       c.cfg.MaxReplicas,
		State:             st,
		LastTick:          lastTick,
		LastReconcileAtMs: lastReconcile,
		LastError:         lastErr,
	}
}

func (c *Controller) effectiveBaselineIDLocked(machines []Machine, stored string) string {
	if c.cfg.BaselineMachineID != "" {
		return c.cfg.BaselineMachineID
	}
	if stored != "" {
		if machines == nil {
			return stored
		}
		for _, m := range machines {
			if m.ID == stored {
				return stored
			}
		}
	}
	if len(machines) == 0 {
		return ""
	}
	var candidates []Machine
	for _, m := range machines {
		if m.Config.Metadata["air_role"] != "burst" {
			candidates = append(candidates, m)
		}
	}
	if len(candidates) == 0 {
		candidates = append(candidates, machines...)
	}
	sort.Slice(candidates, func(i, j int) bool {
		if candidates[i].CreatedAt != candidates[j].CreatedAt {
			return candidates[i].CreatedAt < candidates[j].CreatedAt
		}
		return candidates[i].ID < candidates[j].ID
	})
	return candidates[0].ID
}

func (c *Controller) identifyBaseline(machines []Machine, nowMs int64) string {
	st := c.store.Snapshot()
	if c.cfg.BaselineMachineID != "" {
		if st.BaselineMachineID != c.cfg.BaselineMachineID {
			_ = c.store.Update(func(s *PersistentState) {
				s.BaselineMachineID = c.cfg.BaselineMachineID
			})
		}
		return c.cfg.BaselineMachineID
	}
	id := c.effectiveBaselineIDLocked(machines, st.BaselineMachineID)
	if id != "" && id != st.BaselineMachineID {
		_ = c.store.Update(func(s *PersistentState) {
			s.BaselineMachineID = id
		})
	}
	_ = nowMs
	return id
}

func findMachineForOp(machines []Machine, op *Operation) *Machine {
	for i := range machines {
		m := &machines[i]
		if (op.OpID != "" && m.Config.Metadata["air_op_id"] == op.OpID) || (op.MachineID != "" && m.ID == op.MachineID) {
			return m
		}
	}
	return nil
}

func findVolumeForOp(volumes []Volume, op *Operation) *Volume {
	expectedName := "air_gw_burst_" + op.OpID
	for i := range volumes {
		v := &volumes[i]
		if !isVolumeActive(*v) {
			continue
		}
		if (op.OpID != "" && v.Name == expectedName) || (op.VolumeID != "" && v.ID == op.VolumeID) {
			return v
		}
	}
	return nil
}

func (c *Controller) reconcileInventory(machines []Machine, volumes []Volume, nowMs int64) (string, error) {
	pendingOut := c.store.PendingScaleOutOps()
	pendingIn := c.store.PendingScaleInOps()
	baselineID := c.identifyBaseline(machines, nowMs)

	err := c.store.Update(func(s *PersistentState) {
		for _, p := range pendingOut {
			op := s.Operations[p.OpID]
			if op == nil {
				continue
			}
			mm := findMachineForOp(machines, op)
			mv := findVolumeForOp(volumes, op)
			if mm != nil && mv != nil {
				op.MachineID = mm.ID
				op.VolumeID = mv.ID
				op.UpdatedAtMs = nowMs
				if op.State == OpStateIntent || op.State == OpStateVolumeReady || op.State == OpStateUnresolved {
					op.State = OpStateMachineCreated
					op.LastError = ""
				}
			} else if mm != nil && mv == nil {
				op.MachineID = mm.ID
				if len(mm.Config.Mounts) > 0 {
					op.VolumeID = mm.Config.Mounts[0].Volume
				}
				op.UpdatedAtMs = nowMs
				if op.State == OpStateIntent || op.State == OpStateVolumeReady || op.State == OpStateUnresolved {
					op.State = OpStateMachineCreated
					op.LastError = ""
				}
			} else if mm == nil && mv != nil {
				op.VolumeID = mv.ID
				op.UpdatedAtMs = nowMs
				if op.CreateAttempted {
					op.State = OpStateUnresolved
					op.LastError = "reconcile found volume without machine after attempted create"
				} else {
					op.State = OpStateVolumeReady
				}
			} else if op.State == OpStateIntent {
				op.State = OpStateUnresolved
				op.UpdatedAtMs = nowMs
				op.LastError = "reconcile found intent without confirmed inventory"
			}
		}

		for _, p := range pendingIn {
			op := s.Operations[p.OpID]
			if op == nil {
				continue
			}
			var mm *Machine
			for i := range machines {
				if machines[i].ID == op.MachineID {
					mm = &machines[i]
					break
				}
			}
			switch op.State {
			case OpStateDraining:
				if mm == nil {
					op.State = OpStateDeferred
					op.LastError = "Machine absent before metering flush was confirmed"
					op.UpdatedAtMs = nowMs
				}
			case OpStateFlushed:
				if mm == nil {
					op.State = OpStateDeleted
					op.UpdatedAtMs = nowMs
				} else if mm.State == "stopped" {
					op.State = OpStateStopped
					op.UpdatedAtMs = nowMs
				}
			case OpStateStopped:
				if mm == nil {
					op.State = OpStateDeleted
					op.UpdatedAtMs = nowMs
				}
			}
		}

		for _, m := range machines {
			volID := ""
			if len(m.Config.Mounts) > 0 {
				volID = m.Config.Mounts[0].Volume
			}
			role := m.Config.Metadata["air_role"]
			if m.ID == baselineID {
				role = "baseline"
			} else if role == "" {
				role = "unmanaged"
			}
			vmSize := fmt.Sprintf("%s-%d", m.Config.Guest.CPUKind, m.Config.Guest.CPUs)
			existing := s.MachineVolumes[m.ID]
			createdAt := nowMs
			if existing != nil && existing.CreatedAtMs > 0 {
				createdAt = existing.CreatedAtMs
			}
			s.MachineVolumes[m.ID] = &MachineVolume{
				MachineID:   m.ID,
				VolumeID:    volID,
				Role:        role,
				Region:      m.Region,
				SizeGB:      c.cfg.BurstVolumeSizeGB,
				VMSize:      vmSize,
				State:       m.State,
				CreatedAtMs: createdAt,
				UpdatedAtMs: nowMs,
			}
		}
	})
	return baselineID, err
}

type aggregatedMetrics struct {
	PeakUtilPct    float64
	PeakMemUtilPct float64
	MinMemUtilPct  float64
	AvgMemUtilPct  float64
	ActiveConns    int64
	MaxConns       int
	OK             bool
	Err            string
}

func (c *Controller) collectGatewayMetrics(ctx context.Context, activeMachines []Machine) aggregatedMetrics {
	if len(activeMachines) == 0 {
		return aggregatedMetrics{OK: false, Err: "no active target machines"}
	}
	var totalActive int64
	var totalMax int
	var peakUtilPct float64
	var peakMemUtilPct float64
	var minMemUtilPct float64
	var sumMemUtilPct float64
	var memSamples int
	c.mu.Lock()
	hub := c.socketHub
	c.mu.Unlock()

	for _, m := range activeMachines {
		var gm *GatewayMetrics
		var err error
		if hub != nil {
			if pushed, ok := hub.GetFresh(m.ID, 30*time.Second); ok {
				gm = pushed
			}
		}
		if gm == nil {
			gm, err = c.prober.FetchMetrics(ctx, m)
			if err != nil {
				return aggregatedMetrics{OK: false, Err: fmt.Sprintf("metrics fetch failed for %s: %v", m.ID, err)}
			}
		}
		if gm == nil || gm.Global.ActiveConnections < 0 {
			return aggregatedMetrics{Err: "invalid metrics sample from " + m.ID}
		}
		if c.cfg.TargetType == "server" {
			if gm.Memory.TotalBytes == 0 {
				return aggregatedMetrics{OK: false, Err: fmt.Sprintf("missing memory metrics on server %s", m.ID)}
			}
		} else if gm.Limits.MaxClientConns <= 0 {
			return aggregatedMetrics{OK: false, Err: fmt.Sprintf("invalid max_client_conns=%d on %s", gm.Limits.MaxClientConns, m.ID)}
		}
		if gm.Limits.MaxClientConns > 0 {
			peakUtilPct = max(peakUtilPct, 100*float64(gm.Global.ActiveConnections)/float64(gm.Limits.MaxClientConns))
			totalActive += gm.Global.ActiveConnections
			totalMax += gm.Limits.MaxClientConns
		}
		if gm.Memory.TotalBytes > 0 {
			memPct := gm.Memory.UtilPct
			if memPct <= 0 {
				memPct = 100 * float64(gm.Memory.UsedBytes) / float64(gm.Memory.TotalBytes)
			}
			peakMemUtilPct = max(peakMemUtilPct, memPct)
			if memSamples == 0 || memPct < minMemUtilPct {
				minMemUtilPct = memPct
			}
			sumMemUtilPct += memPct
			memSamples++
		}
	}
	if c.cfg.TargetType != "server" && totalMax <= 0 {
		return aggregatedMetrics{OK: false, Err: "aggregate max_client_conns <= 0"}
	}
	avgMem := 0.0
	if memSamples > 0 {
		avgMem = sumMemUtilPct / float64(memSamples)
	}
	return aggregatedMetrics{
		PeakUtilPct:    peakUtilPct,
		PeakMemUtilPct: peakMemUtilPct,
		MinMemUtilPct:  minMemUtilPct,
		AvgMemUtilPct:  avgMem,
		ActiveConns:    totalActive,
		MaxConns:       totalMax,
		OK:             true,
	}
}

// HandleTick runs one control loop evaluation and (when in enforce mode) executes scaling actions.
func (c *Controller) HandleTick(ctx context.Context, nowMs int64) (TickResult, error) {
	c.mu.Lock()
	if c.inTick {
		c.mu.Unlock()
		return TickResult{Action: "skipped_concurrent_tick", Mode: c.cfg.Mode}, nil
	}
	c.inTick = true
	c.mu.Unlock()

	defer func() {
		c.mu.Lock()
		c.inTick = false
		c.mu.Unlock()
	}()

	machines, err := c.fly.ListMachines(ctx)
	if err != nil {
		c.setLastError(err.Error())
		return TickResult{Action: "error_fly_inventory", Mode: c.cfg.Mode, Reason: err.Error()}, err
	}
	volumes, err := c.fly.ListVolumes(ctx)
	if err != nil {
		c.setLastError(err.Error())
		return TickResult{Action: "error_fly_inventory", Mode: c.cfg.Mode, Reason: err.Error()}, err
	}

	baselineID, err := c.reconcileInventory(machines, volumes, nowMs)
	if err != nil {
		c.setLastError(err.Error())
		return TickResult{Action: "error_reconcile", Mode: c.cfg.Mode, Reason: err.Error()}, err
	}
	c.mu.Lock()
	c.lastReconcileAtMs = nowMs
	c.lastError = ""
	c.mu.Unlock()

	startedCount := 0
	for _, m := range machines {
		if m.State == "started" && !m.Cordoned {
			startedCount++
		}
	}
	recoveryResult := TickResult{Mode: c.cfg.Mode, ActiveMachines: startedCount, BaselineID: baselineID}
	if c.cfg.Mode == ModeEnforce {
		if pending := c.store.PendingScaleInOps(); len(pending) > 0 {
			res, err := c.resumeScaleIn(ctx, pending[0], machines, recoveryResult, nowMs)
			c.recordTickResult(res)
			return res, err
		}
	}

	// 1. Check any pending or unresolved scale_out operations.
	pendingOut := c.store.PendingScaleOutOps()
	if len(pendingOut) > 0 {
		op := pendingOut[0]
		if c.cfg.Mode != ModeEnforce || !c.cfg.AutoAddEnabled || op.State == OpStateUnresolved {
			res := recoveryResult
			res.Action = "blocked_unresolved_op"
			res.OpID = op.OpID
			res.Reason = op.LastError
			c.recordTickResult(res)
			return res, nil
		}
		res, err := c.continueScaleOut(ctx, op, machines, volumes, recoveryResult, nowMs)
		c.recordTickResult(res)
		return res, err
	}

	var activeMachines []Machine
	var burstMachines []Machine
	replicaCount := 0
	baselineStarted := false
	transitional := false
	for _, m := range machines {
		if m.State != "destroyed" && m.State != "destroying" {
			replicaCount++
		}
		if m.State != "started" && m.State != "stopped" && m.State != "destroyed" {
			transitional = true
		}
		if m.State == "started" && !m.Cordoned {
			baselineStarted = baselineStarted || m.ID == baselineID
			activeMachines = append(activeMachines, m)
			if m.ID != baselineID && m.Config.Metadata["air_role"] == "burst" {
				burstMachines = append(burstMachines, m)
			}
		}
	}

	metrics := c.collectGatewayMetrics(ctx, activeMachines)
	if !metrics.OK || !baselineStarted || transitional {
		if metrics.OK {
			metrics.Err = "baseline unavailable or Machine lifecycle in transition"
		}
		if err := c.store.Update(func(s *PersistentState) { s.SustainedHighTicks, s.SustainedLowTicks = 0, 0 }); err != nil {
			return recoveryResult, err
		}
		res := TickResult{
			Action:         "paused_missing_metrics",
			Mode:           c.cfg.Mode,
			ActiveMachines: len(activeMachines),
			BaselineID:     baselineID,
			Reason:         metrics.Err,
		}
		c.recordTickResult(res)
		return res, nil
	}

	var utilPct float64
	var spareConns int
	var isHighLoad, isLowLoad bool
	if c.cfg.TargetType == "server" {
		utilPct = metrics.AvgMemUtilPct
		highThresh := c.cfg.HighMemUtilPct
		if highThresh <= 0 {
			highThresh = 70
		}
		// Scale out only when every active server has reached the RAM threshold
		// (so a new burst tier is added only after the previous burst also fills up).
		isHighLoad = metrics.MinMemUtilPct >= highThresh
		if c.cfg.LowMemUtilPct > 0 {
			isLowLoad = !isHighLoad && utilPct <= c.cfg.LowMemUtilPct
		}
	} else {
		utilPct = (float64(metrics.ActiveConns) / float64(metrics.MaxConns)) * 100.0
		spareConns = max(0, metrics.MaxConns-int(metrics.ActiveConns))
		isHighLoad = utilPct >= c.cfg.HighConnUtilPct || spareConns < c.cfg.MinSpareConns ||
			(c.cfg.HighMemUtilPct > 0 && metrics.MinMemUtilPct >= c.cfg.HighMemUtilPct)
		isLowLoad = !isHighLoad && utilPct <= c.cfg.LowConnUtilPct && spareConns >= c.cfg.MinSpareConns*2
	}

	var highTicks, lowTicks int
	var lastOutMs, lastInMs int64
	if err := c.store.Update(func(s *PersistentState) {
		if isHighLoad {
			s.SustainedHighTicks++
		} else {
			s.SustainedHighTicks = 0
		}
		if isLowLoad {
			s.SustainedLowTicks++
		} else {
			s.SustainedLowTicks = 0
		}
		highTicks = s.SustainedHighTicks
		lowTicks = s.SustainedLowTicks
		lastOutMs = s.LastScaleOutAtMs
		lastInMs = s.LastScaleInAtMs
	}); err != nil {
		return TickResult{Action: "error_state_persist", Mode: c.cfg.Mode, Reason: err.Error()}, err
	}

	baseRes := TickResult{
		Mode:           c.cfg.Mode,
		ActiveMachines: len(activeMachines),
		BaselineID:     baselineID,
		ActiveConns:    metrics.ActiveConns,
		MaxConns:       metrics.MaxConns,
		UtilPct:        utilPct,
		PeakUtilPct:    metrics.PeakUtilPct,
		PeakMemUtilPct: metrics.PeakMemUtilPct,
		AvgMemUtilPct:  metrics.AvgMemUtilPct,
		SpareConns:     spareConns,
		HighTicks:      highTicks,
		LowTicks:       lowTicks,
	}

	// 2. Evaluate Scale-Out (auto-add).
	scaleOutCooldownOK := lastOutMs == 0 || (nowMs-lastOutMs) >= c.cfg.ScaleOutCooldown.Milliseconds()
	if c.cfg.AutoAddEnabled && highTicks >= c.cfg.SustainedHighTicks && replicaCount < c.cfg.MaxReplicas && scaleOutCooldownOK {
		if c.cfg.Mode != ModeEnforce {
			res := baseRes
			res.Action = "decision_scale_out"
			c.recordTickResult(res)
			return res, nil
		}
		res, err := c.executeScaleOut(ctx, machines, volumes, baselineID, baseRes, nowMs)
		c.recordTickResult(res)
		return res, err
	}

	// 3. Evaluate Scale-In (auto-remove, disabled by default).
	scaleInCooldownOK := max(lastInMs, lastOutMs) == 0 || (nowMs-max(lastInMs, lastOutMs)) >= c.cfg.ScaleInCooldown.Milliseconds()
	if c.cfg.AutoRemoveEnabled && len(burstMachines) > 0 && lowTicks >= c.cfg.SustainedLowTicks && scaleInCooldownOK {
		if c.cfg.BaselineMachineID == "" {
			res := baseRes
			res.Action = "defer_scale_in_no_baseline_configured"
			c.recordTickResult(res)
			return res, nil
		}
		var baseline *Machine
		for i := range activeMachines {
			if activeMachines[i].ID == c.cfg.BaselineMachineID {
				baseline = &activeMachines[i]
				break
			}
		}
		if baseline == nil {
			res := baseRes
			res.Action = "defer_scale_in_no_healthy_baseline"
			c.recordTickResult(res)
			return res, nil
		}
		sort.Slice(burstMachines, func(i, j int) bool { return burstMachines[i].ID < burstMachines[j].ID })
		targetBurst := burstMachines[0]
		remaining := make([]Machine, 0, len(activeMachines)-1)
		for _, m := range activeMachines {
			if m.ID != targetBurst.ID {
				remaining = append(remaining, m)
			}
		}
		capacity := c.collectGatewayMetrics(ctx, remaining)
		if !capacity.OK || float64(metrics.ActiveConns)*100 >= float64(capacity.MaxConns)*c.cfg.HighConnUtilPct ||
			int64(capacity.MaxConns)-metrics.ActiveConns < int64(c.cfg.MinSpareConns) {
			baseRes.Action = "defer_scale_in_insufficient_capacity"
			c.recordTickResult(baseRes)
			return baseRes, nil
		}
		if c.cfg.Mode != ModeEnforce {
			res := baseRes
			res.Action = "decision_scale_in"
			res.MachineID = targetBurst.ID
			c.recordTickResult(res)
			return res, nil
		}
		res, err := c.executeScaleIn(ctx, targetBurst, *baseline, baseRes, nowMs)
		c.recordTickResult(res)
		return res, err
	}

	res := baseRes
	res.Action = "noop"
	c.recordTickResult(res)
	return res, nil
}

func (c *Controller) recordTickResult(res TickResult) {
	c.mu.Lock()
	cp := res
	c.lastTick = &cp
	c.mu.Unlock()
}

func (c *Controller) nextBurstTier(machines []Machine, baselineID string) BurstTier {
	burstCount := 0
	for _, m := range machines {
		if m.State == "destroyed" || m.State == "destroying" || m.ID == baselineID {
			continue
		}
		burstCount++
	}
	if len(c.cfg.BurstTiers) == 0 {
		return BurstTier{
			CPUKind:  c.cfg.BurstCPUKind,
			CPUs:     c.cfg.BurstCPUs,
			MemoryMB: c.cfg.BurstMemoryMB,
		}
	}
	idx := burstCount
	if idx >= len(c.cfg.BurstTiers) {
		idx = len(c.cfg.BurstTiers) - 1
	}
	return c.cfg.BurstTiers[idx]
}

func (c *Controller) tierForOperation(op *Operation) BurstTier {
	tier := BurstTier{
		CPUKind:  c.cfg.BurstCPUKind,
		CPUs:     c.cfg.BurstCPUs,
		MemoryMB: c.cfg.BurstMemoryMB,
	}
	if op == nil || op.Details == nil {
		return tier
	}
	if kind, ok := op.Details["cpu_kind"].(string); ok && kind != "" {
		tier.CPUKind = kind
	}
	switch v := op.Details["cpus"].(type) {
	case int:
		if v > 0 {
			tier.CPUs = v
		}
	case float64:
		if v > 0 {
			tier.CPUs = int(v)
		}
	}
	switch v := op.Details["memory_mb"].(type) {
	case int:
		if v >= 256 {
			tier.MemoryMB = v
		}
	case float64:
		if v >= 256 {
			tier.MemoryMB = int(v)
		}
	}
	return tier
}

func isVolumeActive(v Volume) bool {
	return v.State == "" || strings.EqualFold(v.State, "created")
}

func (c *Controller) executeScaleOut(ctx context.Context, machines []Machine, volumes []Volume, baselineID string, baseRes TickResult, nowMs int64) (TickResult, error) {
	tier := c.nextBurstTier(machines, baselineID)
	opID := newOpID("out")
	if err := c.store.Update(func(s *PersistentState) {
		s.Operations[opID] = &Operation{
			OpID:        opID,
			Kind:        OpKindScaleOut,
			State:       OpStateIntent,
			CreatedAtMs: nowMs,
			UpdatedAtMs: nowMs,
			Details: map[string]any{
				"region":    c.cfg.Region,
				"cpu_kind":  tier.CPUKind,
				"cpus":      tier.CPUs,
				"memory_mb": tier.MemoryMB,
			},
		}
	}); err != nil {
		return baseRes, err
	}

	var vol *Volume
	for i := range volumes {
		v := &volumes[i]
		if isVolumeActive(*v) && v.Region == c.cfg.Region && v.AttachedMachineID == "" && strings.HasPrefix(v.Name, "air_gw_burst_") {
			vol = v
			break
		}
	}
	if vol == nil {
		createdVol, err := c.fly.CreateVolume(ctx, CreateVolumeRequest{
			Name:      "air_gw_burst_" + opID,
			Region:    c.cfg.Region,
			SizeGB:    c.cfg.BurstVolumeSizeGB,
			Encrypted: true,
		})
		if err != nil {
			// Check inventory before marking unresolved in case create succeeded before timeout.
			if freshVols, listErr := c.fly.ListVolumes(ctx); listErr == nil {
				vol = findVolumeForOp(freshVols, &Operation{OpID: opID})
			}
			if vol == nil {
				_ = c.store.Update(func(s *PersistentState) {
					if op := s.Operations[opID]; op != nil {
						op.State = OpStateUnresolved
						op.LastError = err.Error()
						op.UpdatedAtMs = nowMs
					}
				})
				res := baseRes
				res.Action = "scale_out_unresolved"
				res.OpID = opID
				res.Reason = err.Error()
				return res, err
			}
		} else {
			vol = createdVol
		}
	}

	if vol == nil || vol.ID == "" {
		_ = c.store.Update(func(s *PersistentState) {
			if op := s.Operations[opID]; op != nil {
				op.State = OpStateUnresolved
				op.LastError = "volume creation returned empty id"
				op.UpdatedAtMs = nowMs
			}
		})
		res := baseRes
		res.Action = "scale_out_unresolved"
		res.OpID = opID
		return res, nil
	}

	return c.createBurst(ctx, opID, tier, *vol, machines, baselineID, baseRes, nowMs)
}

func (c *Controller) createBurst(ctx context.Context, opID string, tier BurstTier, vol Volume, machines []Machine, baselineID string, baseRes TickResult, nowMs int64) (TickResult, error) {

	var baseline *Machine
	for i := range machines {
		if machines[i].ID == baselineID {
			baseline = &machines[i]
			break
		}
	}
	if baseline == nil || baseline.State != "started" || baseline.Cordoned || baseline.Config.Image == "" {
		baseRes.Action = "defer_scale_out_baseline_unavailable"
		return baseRes, nil
	}

	if err := c.store.Update(func(s *PersistentState) {
		if op := s.Operations[opID]; op != nil {
			op.State = OpStateVolumeReady
			op.VolumeID = vol.ID
			op.CreateAttempted = true
			op.UpdatedAtMs = nowMs
		}
	}); err != nil {
		return baseRes, err
	}

	req := c.buildBurstMachineRequest(opID, vol.ID, baseline, tier)
	var created *Machine
	var err error
	for attempt := 0; attempt < 5; attempt++ {
		created, err = c.fly.CreateMachine(ctx, req)
		if err == nil || !strings.Contains(strings.ToLower(err.Error()), "volume not found") {
			break
		}
		if attempt < 4 {
			if sleepErr := c.sleepFn(ctx, 2*time.Second); sleepErr != nil {
				err = sleepErr
				break
			}
		}
	}
	if err != nil {
		// Ambiguous create / timeout: check existing Fly inventory before attempting another create.
		if freshMachines, listErr := c.fly.ListMachines(ctx); listErr == nil {
			if existing := findMachineForOp(freshMachines, &Operation{OpID: opID}); existing != nil {
				created = existing
				err = nil
			}
		}
		if err != nil {
			_ = c.store.Update(func(s *PersistentState) {
				if op := s.Operations[opID]; op != nil {
					op.State = OpStateUnresolved
					op.LastError = err.Error()
					op.UpdatedAtMs = nowMs
				}
			})
			res := baseRes
			res.Action = "scale_out_unresolved"
			res.OpID = opID
			res.Reason = err.Error()
			return res, err
		}
	}

	if created == nil || created.ID == "" {
		_ = c.store.Update(func(s *PersistentState) {
			if op := s.Operations[opID]; op != nil {
				op.State = OpStateUnresolved
				op.LastError = "machine creation returned empty id"
				op.UpdatedAtMs = nowMs
			}
		})
		res := baseRes
		res.Action = "scale_out_unresolved"
		res.OpID = opID
		return res, nil
	}

	if err := c.store.Update(func(s *PersistentState) {
		if op := s.Operations[opID]; op != nil {
			op.State = OpStateMachineCreated
			op.MachineID = created.ID
			op.VolumeID = vol.ID
			op.UpdatedAtMs = nowMs
		}
	}); err != nil {
		return baseRes, err
	}

	return c.verifyAndAdmitBurst(ctx, opID, *created, vol, baseRes, nowMs)
}

func (c *Controller) buildBurstMachineRequest(opID, volumeID string, baseline *Machine, tier BurstTier) CreateMachineRequest {
	image := "registry.fly.io/" + c.cfg.AppName + ":latest"
	env := make(map[string]string)
	var services []ServiceConfig
	var files []FileConfig

	if baseline != nil {
		if baseline.Config.Image != "" {
			image = baseline.Config.Image
		}
		for k, v := range baseline.Config.Env {
			env[k] = v
		}
		for _, svc := range baseline.Config.Services {
			cp := svc
			cp.AutoStop = "off"
			f := false
			cp.AutoStart = &f
			services = append(services, cp)
		}
		files = append(files, baseline.Config.Files...)
	}

	mountPath := c.cfg.BurstMountPath
	if mountPath == "" {
		if c.cfg.TargetType == "server" {
			mountPath = "/var/lib/air"
		} else {
			mountPath = "/var/lib/air-gateway"
		}
	}

	if tier.MemoryMB > 0 && env["GOMEMLIMIT"] != "" {
		memLimitMiB := tier.MemoryMB * 75 / 100
		if memLimitMiB < 180 {
			memLimitMiB = 180
		}
		env["GOMEMLIMIT"] = fmt.Sprintf("%dMiB", memLimitMiB)
	}
	if c.cfg.TargetType != "server" && tier.MemoryMB > 0 && env["AIR_MAX_CLIENT_CONNS"] != "" {
		scaledMaxConns := tier.MemoryMB * 6
		if scaledMaxConns < 2000 {
			scaledMaxConns = 2000
		}
		if scaledMaxConns > 16384 {
			scaledMaxConns = 16384
		}
		env["AIR_MAX_CLIENT_CONNS"] = strconv.Itoa(scaledMaxConns)
	}

	if c.cfg.TargetType == "server" {
		if env["AIR_HTTP_ADDR"] == "" {
			env["AIR_HTTP_ADDR"] = fmt.Sprintf("[::]:%d", c.cfg.GatewayPrivateHTTPPort)
		}
	} else {
		env["AIR_BILLING_ENABLED"] = "true"
		env["AIR_METERING_LOG_DIR"] = "/var/lib/air-gateway/metering"
		env["AIR_GATEWAY_CORDONED"] = "false"
		env["AIR_GATEWAY_DISCOVERY_HOST"] = c.cfg.AppName + ".internal"
		env["AIR_GATEWAY_PEER_ADMIN_PORT"] = "9093"
		env["AIR_GATEWAY_PRIVATE_HTTP_ADDR"] = fmt.Sprintf("[::]:%d", c.cfg.GatewayPrivateHTTPPort)
	}

	return CreateMachineRequest{
		Region:                  c.cfg.Region,
		SkipLaunch:              false,
		SkipServiceRegistration: c.cfg.TargetType != "server",
		Config: MachineConfig{
			Image: image,
			Env:   env,
			Guest: GuestConfig{
				CPUKind:  tier.CPUKind,
				CPUs:     tier.CPUs,
				MemoryMB: tier.MemoryMB,
			},
			Mounts:   []MountConfig{{Volume: volumeID, Path: mountPath}},
			Services: services,
			Files:    files,
			Metadata: map[string]string{
				"air_role":  "burst",
				"air_op_id": opID,
			},
		},
	}
}

func (c *Controller) continueScaleOut(ctx context.Context, op *Operation, machines []Machine, volumes []Volume, baseRes TickResult, nowMs int64) (TickResult, error) {
	mm := findMachineForOp(machines, op)
	mv := findVolumeForOp(volumes, op)
	if mm == nil && mv != nil && !op.CreateAttempted && mv.AttachedMachineID == "" {
		return c.createBurst(ctx, op.OpID, c.tierForOperation(op), *mv, machines, baseRes.BaselineID, baseRes, nowMs)
	}
	if mm == nil || mv == nil {
		_ = c.store.Update(func(s *PersistentState) {
			if cur := s.Operations[op.OpID]; cur != nil {
				cur.State = OpStateUnresolved
				cur.LastError = "missing machine or volume during resume"
				cur.UpdatedAtMs = nowMs
			}
		})
		res := baseRes
		res.Action = "scale_out_unresolved"
		res.OpID = op.OpID
		return res, nil
	}
	return c.verifyAndAdmitBurst(ctx, op.OpID, *mm, *mv, baseRes, nowMs)
}

func (c *Controller) verifyAndAdmitBurst(ctx context.Context, opID string, machine Machine, vol Volume, baseRes TickResult, nowMs int64) (TickResult, error) {
	subsystemsOK := false
	var readinessDetail string
	for attempt := 0; attempt < c.cfg.ReadinessMaxAttempts; attempt++ {
		rep, err := c.prober.CheckReadiness(ctx, machine)
		if err != nil {
			readinessDetail = err.Error()
		} else if rep != nil {
			if c.cfg.TargetType == "server" {
				if rep.Ready || rep.Status == "ok" {
					subsystemsOK = true
					break
				}
				readinessDetail = fmt.Sprintf("status=%s ready=%v", rep.Status, rep.Ready)
			} else {
				checks := rep.Checks
				if checks["tls"].OK && checks["discovery"].OK && checks["backends"].OK && checks["metering"].OK {
					subsystemsOK = true
					break
				}
				readinessDetail = fmt.Sprintf("tls=%v(%s) discovery=%v(%s) backends=%v(%s) metering=%v(%s)",
					checks["tls"].OK, checks["tls"].Detail,
					checks["discovery"].OK, checks["discovery"].Detail,
					checks["backends"].OK, checks["backends"].Detail,
					checks["metering"].OK, checks["metering"].Detail)
			}
		}
		if attempt+1 < c.cfg.ReadinessMaxAttempts {
			if err := c.sleepFn(ctx, c.cfg.ReadinessRetryInterval); err != nil {
				return baseRes, err
			}
		}
	}

	meteringOK := c.cfg.TargetType == "server"
	var meteringDetail string
	if !meteringOK && subsystemsOK {
		ms, err := c.prober.CheckMeteringStatus(ctx, machine)
		if err != nil {
			meteringDetail = err.Error()
		} else if ms != nil && ms.BillingEnabled && ms.Writable && ms.SinkConfigured && ms.SinkHealthy && !ms.Blocked {
			meteringOK = true
		} else if ms != nil {
			meteringDetail = fmt.Sprintf("billing=%v writable=%v sink_cfg=%v sink_healthy=%v blocked=%v err=%q",
				ms.BillingEnabled, ms.Writable, ms.SinkConfigured, ms.SinkHealthy, ms.Blocked, ms.LastError)
		}
	}

	tlsPGOK := c.cfg.TargetType == "server"
	var tlsDetail string
	if !tlsPGOK && subsystemsOK && meteringOK {
		if err := c.prober.VerifyPostgresTLS(ctx, machine); err == nil {
			tlsPGOK = true
		} else {
			tlsDetail = err.Error()
		}
	}

	if !subsystemsOK || !meteringOK || !tlsPGOK {
		failReason := fmt.Sprintf("burst verification failed (subsystems=%v metering=%v tls_pg=%v)", subsystemsOK, meteringOK, tlsPGOK)
		if !subsystemsOK && readinessDetail != "" {
			failReason += " readiness: " + readinessDetail
		} else if !meteringOK && meteringDetail != "" {
			failReason += " metering: " + meteringDetail
		} else if !tlsPGOK && tlsDetail != "" {
			failReason += " tls_pg: " + tlsDetail
		}
		_ = c.store.Update(func(s *PersistentState) {
			if op := s.Operations[opID]; op != nil {
				op.State = OpStateMachineCreated
				op.LastError = failReason
				op.UpdatedAtMs = nowMs
			}
		})
		res := baseRes
		res.Action = "scale_out_failed_readiness"
		res.OpID = opID
		res.MachineID = machine.ID
		res.Reason = failReason
		return res, nil
	}

	if err := c.store.Update(func(s *PersistentState) {
		if op := s.Operations[opID]; op != nil {
			op.State = OpStateReadyVerified
			op.UpdatedAtMs = nowMs
		}
	}); err != nil {
		return baseRes, err
	}

	if c.cfg.TargetType != "server" {
		if err := c.prober.Uncordon(ctx, machine); err != nil {
			_ = c.store.Update(func(s *PersistentState) {
				if op := s.Operations[opID]; op != nil {
					op.State = OpStateReadyVerified
					op.LastError = "uncordon failed: " + err.Error()
					op.UpdatedAtMs = nowMs
				}
			})
			res := baseRes
			res.Action = "scale_out_failed_uncordon"
			res.OpID = opID
			res.MachineID = machine.ID
			return res, err
		}

		if err := c.fly.SetMachineCordoned(ctx, machine.ID, false); err != nil {
			return baseRes, err
		}
	}

	if err := c.store.Update(func(s *PersistentState) {
		if op := s.Operations[opID]; op != nil {
			op.State = OpStateAdmitted
			op.LastError = ""
			op.UpdatedAtMs = nowMs
		}
		s.LastScaleOutAtMs = nowMs
		s.SustainedHighTicks = 0
		vmSize := fmt.Sprintf("%s-%d", c.cfg.BurstCPUKind, c.cfg.BurstCPUs)
		if machine.Config.Guest.CPUKind != "" && machine.Config.Guest.CPUs > 0 {
			vmSize = fmt.Sprintf("%s-%d", machine.Config.Guest.CPUKind, machine.Config.Guest.CPUs)
		}
		s.MachineVolumes[machine.ID] = &MachineVolume{
			MachineID:   machine.ID,
			VolumeID:    vol.ID,
			Role:        "burst",
			Region:      machine.Region,
			SizeGB:      vol.SizeGB,
			VMSize:      vmSize,
			State:       "admitted",
			CreatedAtMs: nowMs,
			UpdatedAtMs: nowMs,
		}
	}); err != nil {
		return baseRes, err
	}

	res := baseRes
	res.Action = "scale_out_admitted"
	res.OpID = opID
	res.MachineID = machine.ID
	res.RetainedVolumeID = vol.ID
	return res, nil
}

func (c *Controller) executeScaleIn(ctx context.Context, burst Machine, baseline Machine, baseRes TickResult, nowMs int64) (TickResult, error) {
	// Explicit baseline protection: never remove the configured baseline Machine.
	if c.cfg.BaselineMachineID == "" || burst.ID == c.cfg.BaselineMachineID || burst.ID == baseline.ID {
		res := baseRes
		res.Action = "refused_baseline_removal"
		res.MachineID = burst.ID
		return res, nil
	}

	baseReady, err := c.prober.CheckReadiness(ctx, baseline)
	if err != nil || baseReady == nil || !baseReady.Ready {
		res := baseRes
		res.Action = "defer_scale_in_baseline_unhealthy"
		return res, nil
	}

	opID := newOpID("in")
	volID := ""
	if len(burst.Config.Mounts) > 0 {
		volID = burst.Config.Mounts[0].Volume
	}
	if err := c.store.Update(func(s *PersistentState) {
		s.Operations[opID] = &Operation{
			OpID:        opID,
			Kind:        OpKindScaleIn,
			State:       OpStateDraining,
			MachineID:   burst.ID,
			VolumeID:    volID,
			CreatedAtMs: nowMs,
			UpdatedAtMs: nowMs,
		}
	}); err != nil {
		return baseRes, err
	}

	return c.drainAndStop(ctx, burst, opID, volID, baseRes, nowMs)
}

func (c *Controller) drainAndStop(ctx context.Context, burst Machine, opID, volID string, baseRes TickResult, nowMs int64) (TickResult, error) {
	if err := c.fly.SetMachineCordoned(ctx, burst.ID, true); err != nil {
		return baseRes, err
	}
	if err := c.prober.Cordon(ctx, burst); err != nil {
		return baseRes, err
	}

	// 2. Drain sessions & flush metering, requiring fresh op_id-bound acknowledgement.
	ack, drainErr := c.prober.Drain(ctx, burst, opID, c.cfg.DrainTimeout)
	ackValid := drainErr == nil && ack != nil &&
		ack.OpID == opID &&
		ack.Drained &&
		ack.ActiveClients == 0 && ack.ActiveBackends == 0 &&
		ack.MeteringConfirmed &&
		ack.PendingBatches == 0 &&
		ack.QuarantinedCount == 0 &&
		ack.LegacyPendingCount == 0 &&
		!ack.Blocked

	if !ackValid {
		if err := c.restoreBurstAdmission(ctx, burst); err != nil {
			return baseRes, err
		}
		errMsg := "drain or metering confirmation failed"
		if ack != nil && ack.Error != "" {
			errMsg = ack.Error
		} else if drainErr != nil {
			errMsg = drainErr.Error()
		}
		_ = c.store.Update(func(s *PersistentState) {
			if op := s.Operations[opID]; op != nil {
				op.State = OpStateDeferred
				op.LastError = errMsg
				op.UpdatedAtMs = nowMs
			}
			s.SustainedLowTicks = 0
		})
		res := baseRes
		res.Action = "scale_in_deferred"
		res.OpID = opID
		res.MachineID = burst.ID
		res.Reason = errMsg
		return res, nil
	}

	if err := c.store.Update(func(s *PersistentState) {
		if op := s.Operations[opID]; op != nil {
			op.State = OpStateFlushed
			op.UpdatedAtMs = nowMs
		}
	}); err != nil {
		return baseRes, err
	}

	// 3. Stop Machine and confirm it is stopped before deletion.
	if err := c.fly.StopMachine(ctx, burst.ID); err != nil {
		return baseRes, err
	}
	var inspected *Machine
	for attempt := 0; attempt < 10; attempt++ {
		m, err := c.fly.GetMachine(ctx, burst.ID)
		if err == nil && m != nil {
			inspected = m
			if m.State == "stopped" {
				break
			}
		}
		if attempt+1 < 10 {
			retryDelay := min(c.cfg.ReadinessRetryInterval, time.Second)
			if err := c.sleepFn(ctx, retryDelay); err != nil {
				return baseRes, err
			}
		}
	}
	if inspected == nil || inspected.State != "stopped" {
		stateStr := "unknown"
		if inspected != nil {
			stateStr = inspected.State
		}
		res := baseRes
		res.Action = "scale_in_deferred_not_stopped"
		res.Reason = fmt.Sprintf("Machine state %s has not reached stopped", stateStr)
		res.OpID = opID
		res.MachineID = burst.ID
		return res, nil
	}

	if err := c.store.Update(func(s *PersistentState) {
		if op := s.Operations[opID]; op != nil {
			op.State = OpStateStopped
			op.UpdatedAtMs = nowMs
		}
	}); err != nil {
		return baseRes, err
	}

	return c.deleteStoppedBurst(ctx, burst, opID, volID, baseRes, nowMs)
}

func (c *Controller) deleteStoppedBurst(ctx context.Context, burst Machine, opID, volID string, baseRes TickResult, nowMs int64) (TickResult, error) {

	// 4. Delete ONLY the stopped burst Machine and RETAIN its volume.
	if err := c.fly.DeleteMachine(ctx, burst.ID); err != nil {
		return baseRes, err
	}

	if err := c.store.Update(func(s *PersistentState) {
		if op := s.Operations[opID]; op != nil {
			op.State = OpStateDeleted
			op.UpdatedAtMs = nowMs
		}
		s.LastScaleInAtMs = nowMs
		s.SustainedLowTicks = 0
		if volID != "" {
			vmSize := fmt.Sprintf("%s-%d", c.cfg.BurstCPUKind, c.cfg.BurstCPUs)
			if burst.Config.Guest.CPUKind != "" && burst.Config.Guest.CPUs > 0 {
				vmSize = fmt.Sprintf("%s-%d", burst.Config.Guest.CPUKind, burst.Config.Guest.CPUs)
			}
			s.MachineVolumes[burst.ID] = &MachineVolume{
				MachineID:   burst.ID,
				VolumeID:    volID,
				Role:        "burst",
				Region:      burst.Region,
				SizeGB:      c.cfg.BurstVolumeSizeGB,
				VMSize:      vmSize,
				State:       "retained_detached",
				CreatedAtMs: nowMs,
				UpdatedAtMs: nowMs,
			}
		}
	}); err != nil {
		return baseRes, err
	}

	res := baseRes
	res.Action = "scale_in_deleted_machine_retained_volume"
	res.OpID = opID
	res.MachineID = burst.ID
	res.RetainedVolumeID = volID
	return res, nil
}

func (c *Controller) restoreBurstAdmission(ctx context.Context, burst Machine) error {
	if err := c.prober.Uncordon(ctx, burst); err != nil {
		return err
	}
	return c.fly.SetMachineCordoned(ctx, burst.ID, false)
}

func (c *Controller) resumeScaleIn(ctx context.Context, op *Operation, machines []Machine, res TickResult, nowMs int64) (TickResult, error) {
	res.Action, res.OpID, res.MachineID = "scale_in_recovery_wait", op.OpID, op.MachineID
	if !c.cfg.AutoRemoveEnabled || c.cfg.BaselineMachineID == "" || op.MachineID == c.cfg.BaselineMachineID {
		return res, nil
	}
	burst := findMachineForOp(machines, op)
	if burst == nil || burst.Config.Metadata["air_role"] != "burst" {
		return res, nil
	}
	if burst.State == "started" {
		// A restart can invalidate the old drain acknowledgement and restore admission.
		if err := c.restoreBurstAdmission(ctx, *burst); err != nil {
			return res, err
		}
		return res, c.store.Update(func(s *PersistentState) {
			s.Operations[op.OpID].State = OpStateDeferred
			s.Operations[op.OpID].UpdatedAtMs = nowMs
			s.SustainedLowTicks = 0
		})
	}
	if burst.State == "stopped" && op.State == OpStateStopped {
		return c.deleteStoppedBurst(ctx, *burst, op.OpID, op.VolumeID, res, nowMs)
	}
	if burst.State == "stopped" && op.State == OpStateDraining {
		// The machine stopped without a recorded flush. Keep its volume attached.
		return res, c.store.Update(func(s *PersistentState) {
			s.Operations[op.OpID].State = OpStateDeferred
			s.Operations[op.OpID].LastError = "stopped before metering flush was confirmed"
			s.Operations[op.OpID].UpdatedAtMs = nowMs
		})
	}
	return res, nil
}

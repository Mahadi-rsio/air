package autoscaler

import (
	"fmt"
	"math"
	"os"
	"strconv"
	"strings"
	"time"
)

const (
	ModeDecisionOnly = "decision_only"
	ModeEnforce      = "enforce"
)

// BurstTier defines the VM guest sizing for a burst scale-out step.
type BurstTier struct {
	CPUKind  string
	CPUs     int
	MemoryMB int
}

// Config holds runtime configuration for the standalone Fly.io gateway autoscaler.
type Config struct {
	AppName                string
	FlyAPIBase             string
	FlyAPIToken            string
	Region                 string
	InternalToken          string
	Mode                   string
	TargetType             string
	AutoAddEnabled         bool
	AutoRemoveEnabled      bool
	BaselineMachineID      string
	MaxReplicas            int
	SustainedHighTicks     int
	SustainedLowTicks      int
	ScaleOutCooldown       time.Duration
	ScaleInCooldown        time.Duration
	HighConnUtilPct        float64
	LowConnUtilPct         float64
	HighMemUtilPct         float64
	LowMemUtilPct          float64
	MinSpareConns          int
	BurstCPUKind           string
	BurstCPUs              int
	BurstMemoryMB          int
	BurstTiers             []BurstTier
	BurstVolumeSizeGB      int
	BurstMountPath         string
	DrainTimeout           time.Duration
	ReadinessMaxAttempts   int
	ReadinessRetryInterval time.Duration
	GatewayPrivateHTTPPort int
	GatewayPGPort          int
	GatewayTLSServerName         string
	GatewayTLSCAPath             string
	GatewayTLSInsecureSkipVerify bool
	StateDir               string
	HTTPAddr               string
	SocketAddr             string
	TickInterval           time.Duration
	FlyAPITimeout          time.Duration
}

// DefaultConfig returns safe defaults: decision_only mode with automatic scale-in disabled.
func DefaultConfig() Config {
	return Config{
		AppName:                "air-pg-gateway",
		FlyAPIBase:             "https://api.machines.dev/v1",
		Region:                 "sin",
		Mode:                   ModeDecisionOnly,
		TargetType:             "gateway",
		AutoAddEnabled:         true,
		AutoRemoveEnabled:      false,
		MaxReplicas:            2,
		SustainedHighTicks:     3,
		SustainedLowTicks:      5,
		ScaleOutCooldown:       300 * time.Second,
		ScaleInCooldown:        600 * time.Second,
		HighConnUtilPct:        75,
		LowConnUtilPct:         25,
		HighMemUtilPct:         0,
		LowMemUtilPct:          0,
		MinSpareConns:          64,
		BurstCPUKind:           "shared",
		BurstCPUs:              4,
		BurstMemoryMB:          1024,
		BurstVolumeSizeGB:      1,
		BurstMountPath:         "/var/lib/air-gateway",
		DrainTimeout:           30 * time.Second,
		ReadinessMaxAttempts:   8,
		ReadinessRetryInterval: 1500 * time.Millisecond,
		GatewayPrivateHTTPPort: 8082,
		GatewayPGPort:          5432,
		GatewayTLSServerName:   "air-pg-gateway.fly.dev",
		StateDir:               "/var/lib/air-autoscaler",
		HTTPAddr:               "[::]:8080",
		SocketAddr:             "[::]:8081",
		TickInterval:           60 * time.Second,
		FlyAPITimeout:          15 * time.Second,
	}
}

func envStr(key, fallback string) string {
	if v := strings.TrimSpace(os.Getenv(key)); v != "" {
		return v
	}
	return fallback
}

func envBool(key string, fallback bool) bool {
	if v := strings.TrimSpace(os.Getenv(key)); v != "" {
		return v == "1" || strings.EqualFold(v, "true") || strings.EqualFold(v, "yes")
	}
	return fallback
}

func envInt(key string, fallback, minVal int) int {
	if v := strings.TrimSpace(os.Getenv(key)); v != "" {
		if n, err := strconv.Atoi(v); err == nil && n >= minVal {
			return n
		}
	}
	return fallback
}

func envFloat(key string, fallback float64) float64 {
	if v := strings.TrimSpace(os.Getenv(key)); v != "" {
		if f, err := strconv.ParseFloat(v, 64); err == nil {
			return f
		}
	}
	return fallback
}

// LoadConfig loads autoscaler configuration from environment variables.
func LoadConfig() Config {
	return loadConfigWithPrefix("")
}

// LoadSecondaryConfig loads an optional secondary autoscaler target (e.g.
// air-pg-gateway alongside air-pg-server) when SECONDARY_TARGET_APP is set.
func LoadSecondaryConfig() (Config, bool) {
	if envStr("SECONDARY_TARGET_APP", "") == "" {
		return Config{}, false
	}
	return loadConfigWithPrefix("SECONDARY_"), true
}

func loadConfigWithPrefix(prefix string) Config {
	env := func(key string) string {
		if prefix != "" {
			if v := envStr(prefix+key, ""); v != "" {
				return v
			}
		}
		return envStr(key, "")
	}
	pStr := func(key, fallback string) string {
		if v := env(key); v != "" {
			return v
		}
		return fallback
	}
	pBool := func(key string, fallback bool) bool {
		if v := env(key); v != "" {
			return v == "1" || strings.EqualFold(v, "true") || strings.EqualFold(v, "yes")
		}
		return fallback
	}
	pInt := func(key string, fallback, minVal int) int {
		if v := env(key); v != "" {
			if n, err := strconv.Atoi(v); err == nil && n >= minVal {
				return n
			}
		}
		return fallback
	}
	pFloat := func(key string, fallback float64) float64 {
		if v := env(key); v != "" {
			if f, err := strconv.ParseFloat(v, 64); err == nil {
				return f
			}
		}
		return fallback
	}

	c := DefaultConfig()
	if prefix == "" {
		c.AppName = pStr("AUTOSCALER_TARGET_APP", c.AppName)
		c.TargetType = strings.ToLower(pStr("AUTOSCALER_TARGET_TYPE", c.TargetType))
		c.StateDir = pStr("AUTOSCALER_STATE_DIR", c.StateDir)
	} else {
		c.AppName = envStr(prefix+"TARGET_APP", c.AppName)
		c.TargetType = strings.ToLower(envStr(prefix+"TARGET_TYPE", "gateway"))
		c.StateDir = envStr(prefix+"STATE_DIR", "/var/lib/air-autoscaler/gateway")
	}
	if c.TargetType != "server" {
		c.TargetType = "gateway"
	}

	c.FlyAPIBase = strings.TrimRight(pStr("FLY_API_BASE", c.FlyAPIBase), "/")
	c.FlyAPIToken = pStr("FLY_API_TOKEN", "")
	c.Region = pStr("AUTOSCALER_TARGET_REGION", envStr("FLY_REGION", c.Region))
	c.InternalToken = pStr("AIR_INTERNAL_TOKEN", "")

	mode := strings.ToLower(pStr("AUTOSCALER_MODE", c.Mode))
	c.Mode = ModeDecisionOnly
	if mode == ModeEnforce {
		c.Mode = ModeEnforce
	}

	c.AutoAddEnabled = pBool("AUTO_ADD_ENABLED", c.AutoAddEnabled)
	c.AutoRemoveEnabled = pBool("AUTO_REMOVE_ENABLED", c.AutoRemoveEnabled)
	if prefix == "" {
		c.BaselineMachineID = envStr("BASELINE_MACHINE_ID", "")
		c.MaxReplicas = envInt("MAX_GATEWAY_REPLICAS", c.MaxReplicas, 1)
	} else {
		c.BaselineMachineID = envStr(prefix+"BASELINE_MACHINE_ID", "")
		c.MaxReplicas = pInt("MAX_REPLICAS", envInt(prefix+"MAX_GATEWAY_REPLICAS", 6, 1), 1)
	}
	c.SustainedHighTicks = pInt("SUSTAINED_HIGH_TICKS", c.SustainedHighTicks, 1)
	c.SustainedLowTicks = pInt("SUSTAINED_LOW_TICKS", c.SustainedLowTicks, 1)
	c.ScaleOutCooldown = time.Duration(pInt("SCALE_OUT_COOLDOWN_SEC", int(c.ScaleOutCooldown.Seconds()), 0)) * time.Second
	c.ScaleInCooldown = time.Duration(pInt("SCALE_IN_COOLDOWN_SEC", int(c.ScaleInCooldown.Seconds()), 0)) * time.Second
	c.HighConnUtilPct = pFloat("HIGH_CONN_UTIL_PCT", c.HighConnUtilPct)
	c.LowConnUtilPct = pFloat("LOW_CONN_UTIL_PCT", c.LowConnUtilPct)
	c.HighMemUtilPct = pFloat("HIGH_MEM_UTIL_PCT", c.HighMemUtilPct)
	c.LowMemUtilPct = pFloat("LOW_MEM_UTIL_PCT", c.LowMemUtilPct)
	c.MinSpareConns = pInt("MIN_SPARE_CONNS", c.MinSpareConns, 0)
	c.BurstCPUKind = pStr("BURST_CPU_KIND", c.BurstCPUKind)
	c.BurstCPUs = pInt("BURST_CPUS", c.BurstCPUs, 1)
	c.BurstMemoryMB = pInt("BURST_MEMORY_MB", c.BurstMemoryMB, 256)
	if rawTiers := pStr("BURST_SIZE_TIERS", ""); rawTiers != "" {
		c.BurstTiers = parseBurstTiers(rawTiers, c.BurstCPUKind)
	}
	c.BurstVolumeSizeGB = pInt("BURST_VOLUME_SIZE_GB", c.BurstVolumeSizeGB, 1)
	defaultMount := "/var/lib/air-gateway"
	if c.TargetType == "server" {
		defaultMount = "/var/lib/air"
	}
	c.BurstMountPath = pStr("BURST_VOLUME_MOUNT_PATH", defaultMount)
	c.DrainTimeout = time.Duration(pInt("DRAIN_TIMEOUT_MS", int(c.DrainTimeout.Milliseconds()), 1000)) * time.Millisecond
	c.ReadinessMaxAttempts = pInt("READINESS_MAX_ATTEMPTS", c.ReadinessMaxAttempts, 1)
	c.ReadinessRetryInterval = time.Duration(pInt("READINESS_RETRY_MS", int(c.ReadinessRetryInterval.Milliseconds()), 0)) * time.Millisecond
	c.GatewayPrivateHTTPPort = pInt("GATEWAY_PRIVATE_HTTP_PORT", c.GatewayPrivateHTTPPort, 1)
	c.GatewayPGPort = pInt("GATEWAY_PG_PORT", c.GatewayPGPort, 1)
	c.GatewayTLSServerName = pStr("AIR_GATEWAY_TLS_SERVER_NAME", c.AppName+".fly.dev")
	c.GatewayTLSCAPath = pStr("AIR_GATEWAY_TLS_CA", "")
	c.GatewayTLSInsecureSkipVerify = pBool("AIR_GATEWAY_TLS_INSECURE_SKIP_VERIFY", false)
	c.HTTPAddr = envStr("AUTOSCALER_HTTP_ADDR", c.HTTPAddr)
	c.SocketAddr = envStr("AUTOSCALER_SOCKET_ADDR", c.SocketAddr)
	c.TickInterval = time.Duration(pInt("AUTOSCALER_TICK_INTERVAL_SEC", int(c.TickInterval.Seconds()), 1)) * time.Second
	c.FlyAPITimeout = time.Duration(pInt("FLY_API_TIMEOUT_MS", int(c.FlyAPITimeout.Milliseconds()), 500)) * time.Millisecond
	return c
}

// Validate rejects settings that make the control loop unsafe or unusable.
func (c Config) Validate() error {
	if math.IsNaN(c.LowConnUtilPct) || math.IsNaN(c.HighConnUtilPct) ||
		c.LowConnUtilPct < 0 || c.HighConnUtilPct > 100 || c.LowConnUtilPct >= c.HighConnUtilPct {
		return fmt.Errorf("connection utilization thresholds must satisfy 0 <= low < high <= 100")
	}
	if c.FlyAPIToken == "" || c.InternalToken == "" {
		return fmt.Errorf("FLY_API_TOKEN and AIR_INTERNAL_TOKEN are required")
	}
	if c.Mode == ModeEnforce && c.BaselineMachineID == "" {
		return fmt.Errorf("BASELINE_MACHINE_ID is required in enforce mode")
	}
	return nil
}

// parseBurstTiers parses comma-separated "<cpu_kind>:<cpus>:<memory_mb>" entries
// (or "<cpus>:<memory_mb>" using defaultCPUKind).
func parseBurstTiers(raw, defaultCPUKind string) []BurstTier {
	var tiers []BurstTier
	for _, part := range strings.Split(raw, ",") {
		part = strings.TrimSpace(part)
		if part == "" {
			continue
		}
		fields := strings.Split(part, ":")
		var kind string
		var cpusStr, memStr string
		switch len(fields) {
		case 2:
			kind = defaultCPUKind
			cpusStr, memStr = fields[0], fields[1]
		case 3:
			kind = strings.TrimSpace(fields[0])
			cpusStr, memStr = fields[1], fields[2]
		default:
			continue
		}
		if kind == "" {
			kind = "shared"
		}
		cpus, err1 := strconv.Atoi(strings.TrimSpace(cpusStr))
		memMB, err2 := strconv.Atoi(strings.TrimSpace(memStr))
		if err1 != nil || err2 != nil || cpus < 1 || memMB < 256 {
			continue
		}
		tiers = append(tiers, BurstTier{
			CPUKind:  kind,
			CPUs:     cpus,
			MemoryMB: memMB,
		})
	}
	return tiers
}

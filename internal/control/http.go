package control

import (
	"context"
	"crypto/subtle"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log"
	"math"
	"net"
	"net/http"
	"net/url"
	"os"
	"strconv"
	"strings"
	"time"

	"github.com/Mahadi-rsio/air/internal/auth"
	"github.com/Mahadi-rsio/air/internal/backup"
	"github.com/Mahadi-rsio/air/internal/cell"
	"github.com/Mahadi-rsio/air/internal/tenant"
	"github.com/gin-gonic/gin"
	"github.com/jackc/pgx/v5"
)

const (
	accountIDContextKey = "air_account_id"
	maxJSONBodyBytes    = 16 * 1024
)

type createDatabaseReq struct {
	TenantID  string `json:"tenant_id"`
	Namespace string `json:"namespace,omitempty"`
	AccountID string `json:"account_id,omitempty"`
}

type triggerBackupReq struct {
	Type string `json:"type"`
}

type restoreDatabaseReq struct {
	BackupID    string `json:"backup_id,omitempty"`
	TargetLSN   string `json:"target_lsn,omitempty"`
	TargetTime  string `json:"target_time,omitempty"`
	NewTenantID string `json:"new_tenant_id,omitempty"`
	VerifyQuery string `json:"verify_query,omitempty"`
}

type verifyBackupReq struct {
	StreamHash  bool `json:"stream_hash,omitempty"`
	DeepRestore bool `json:"deep_restore,omitempty"`
}

// HTTPHandler returns an http.Handler backed by Gin exposing the AIR Control Plane REST API:
//   - GET    /healthz
//   - POST   /v1/databases                          (Header: Authorization: Bearer <token>, Idempotency-Key; Body: {"tenant_id": "..."})
//   - GET    /v1/databases/:id                      (Header: Authorization: Bearer <token>)
//   - DELETE /v1/databases/:id                      (Header: Authorization: Bearer <token>)
//   - DELETE /v1/api-keys/:id                       (Header: Authorization: Bearer <token>)
//   - POST   /v1/databases/:id/backups              (Header: Authorization: Bearer <token>)
//   - GET    /v1/databases/:id/backups              (Header: Authorization: Bearer <token>)
//   - POST   /v1/databases/:id/backups/:bkp/verify  (Header: Authorization: Bearer <token>)
//   - POST   /v1/databases/:id/restore              (Header: Authorization: Bearer <token>)
//   - GET    /v1/databases/:id/offload              (Header: Authorization: Bearer <token>)
func (cp *ControlPlane) HTTPHandler() http.Handler {
	gin.SetMode(gin.ReleaseMode)
	r := gin.New()
	r.Use(gin.Recovery())

	r.GET("/healthz", func(c *gin.Context) {
		if err := cp.db.Ping(c.Request.Context()); err != nil {
			c.JSON(http.StatusServiceUnavailable, gin.H{"status": "unhealthy", "error": err.Error()})
			return
		}
		c.JSON(http.StatusOK, gin.H{"status": "ok"})
	})

	r.GET("/readyz", func(c *gin.Context) {
		if err := cp.db.Ping(c.Request.Context()); err != nil {
			c.JSON(http.StatusServiceUnavailable, gin.H{"ready": false, "status": "unhealthy", "error": err.Error()})
			return
		}
		c.JSON(http.StatusOK, gin.H{"ready": true, "status": "ok"})
	})

	v1 := r.Group("/v1", cp.authMiddleware())
	{
		createHandler := func(c *gin.Context) {
			idemKey := strings.TrimSpace(c.GetHeader("Idempotency-Key"))
			if idemKey == "" {
				c.JSON(http.StatusBadRequest, gin.H{"error": "Idempotency-Key header is required"})
				return
			}
			var req createDatabaseReq
			if !decodeJSONBody(c, &req, false) {
				return
			}
			tid := strings.TrimSpace(req.TenantID)
			if tid == "" {
				tid = strings.TrimSpace(req.Namespace)
			}
			resp, err := cp.ProvisionDatabase(c.Request.Context(), c.GetString(accountIDContextKey), idemKey, tid)
			if err != nil {
				writeControlError(c, err)
				return
			}
			c.JSON(http.StatusCreated, resp)
		}
		v1.POST("/databases", createHandler)
		v1.POST("/namespaces", createHandler)
		v1.GET("/namespaces/:id", func(c *gin.Context) {
			info, err := cp.GetDatabase(c.Request.Context(), c.GetString(accountIDContextKey), c.Param("id"))
			if err != nil {
				writeControlError(c, err)
				return
			}
			c.JSON(http.StatusOK, info)
		})
		v1.DELETE("/namespaces/:id", func(c *gin.Context) {
			if err := cp.DeleteDatabase(c.Request.Context(), c.GetString(accountIDContextKey), c.Param("id")); err != nil {
				writeControlError(c, err)
				return
			}
			c.JSON(http.StatusOK, gin.H{"status": "deleted", "tenant_id": c.Param("id")})
		})

		v1.GET("/databases/:id", func(c *gin.Context) {
			info, err := cp.GetDatabase(c.Request.Context(), c.GetString(accountIDContextKey), c.Param("id"))
			if err != nil {
				writeControlError(c, err)
				return
			}
			c.JSON(http.StatusOK, info)
		})

		v1.DELETE("/databases/:id", func(c *gin.Context) {
			id := c.Param("id")
			if err := cp.DeleteDatabase(c.Request.Context(), c.GetString(accountIDContextKey), id); err != nil {
				writeControlError(c, err)
				return
			}
			c.JSON(http.StatusOK, gin.H{"status": "purged", "tenant_id": id})
		})

		v1.DELETE("/api-keys/:id", func(c *gin.Context) {
			id := c.Param("id")
			if err := cp.RevokeAPIKey(c.Request.Context(), c.GetString(accountIDContextKey), id); err != nil {
				writeControlError(c, err)
				return
			}
			c.JSON(http.StatusOK, gin.H{"status": "revoked", "key_id": id})
		})

		v1.POST("/databases/:id/backups", func(c *gin.Context) {
			var req triggerBackupReq
			if !decodeJSONBody(c, &req, true) {
				return
			}
			resp, err := cp.TriggerBackup(c.Request.Context(), c.GetString(accountIDContextKey), c.Param("id"), req.Type)
			if err != nil {
				writeControlError(c, err)
				return
			}
			c.JSON(http.StatusCreated, resp)
		})

		v1.GET("/databases/:id/backups", func(c *gin.Context) {
			manifests, err := cp.ListBackups(c.Request.Context(), c.GetString(accountIDContextKey), c.Param("id"))
			if err != nil {
				writeControlError(c, err)
				return
			}
			c.JSON(http.StatusOK, gin.H{"backups": manifests})
		})

		v1.POST("/databases/:id/backups/:backup_id/verify", func(c *gin.Context) {
			var req verifyBackupReq
			if !decodeJSONBody(c, &req, true) {
				return
			}
			rep, err := cp.VerifyDatabaseBackup(c.Request.Context(), c.GetString(accountIDContextKey), c.Param("id"), c.Param("backup_id"), req.StreamHash, req.DeepRestore)
			if err != nil {
				writeControlError(c, err)
				return
			}
			c.JSON(http.StatusOK, rep)
		})

		v1.POST("/databases/:id/restore", func(c *gin.Context) {
			var req restoreDatabaseReq
			if !decodeJSONBody(c, &req, true) {
				return
			}
			resp, err := cp.RestoreDatabaseWithOptions(c.Request.Context(), c.GetString(accountIDContextKey), c.Param("id"), RestoreOptions{
				BackupID:    req.BackupID,
				TargetLSN:   req.TargetLSN,
				TargetTime:  req.TargetTime,
				NewTenantID: req.NewTenantID,
				VerifyQuery: req.VerifyQuery,
			})
			if err != nil {
				writeControlError(c, err)
				return
			}
			c.JSON(http.StatusOK, resp)
		})

		v1.GET("/databases/:id/offload", func(c *gin.Context) {
			st, err := cp.GetLatestOffloadStatus(c.Request.Context(), c.GetString(accountIDContextKey), c.Param("id"))
			if err != nil {
				writeControlError(c, err)
				return
			}
			c.JSON(http.StatusOK, st)
		})
	}

	cp.registerInternalRoutes(r)
	return r
}

// RunnerHTTPHandler exposes only /healthz and /internal/v1/* so Air DB acts solely
// as a database runner controlled by air-gateway.
func (cp *ControlPlane) RunnerHTTPHandler() http.Handler {
	gin.SetMode(gin.ReleaseMode)
	r := gin.New()
	r.Use(gin.Recovery())

	r.GET("/healthz", func(c *gin.Context) {
		if err := cp.db.Ping(c.Request.Context()); err != nil {
			c.JSON(http.StatusServiceUnavailable, gin.H{"status": "unhealthy", "error": err.Error()})
			return
		}
		c.JSON(http.StatusOK, gin.H{"status": "ok"})
	})

	r.GET("/readyz", func(c *gin.Context) {
		if err := cp.db.Ping(c.Request.Context()); err != nil {
			c.JSON(http.StatusServiceUnavailable, gin.H{"ready": false, "status": "unhealthy", "error": err.Error()})
			return
		}
		c.JSON(http.StatusOK, gin.H{"ready": true, "status": "ok"})
	})

	cp.registerInternalRoutes(r)
	return r
}

func (cp *ControlPlane) registerInternalRoutes(r *gin.Engine) {
	internal := r.Group("/internal/v1", cp.internalAuthMiddleware())
	{
		internal.POST("/databases", func(c *gin.Context) {
			var req createDatabaseReq
			if !decodeJSONBody(c, &req, false) {
				return
			}
			accountID := strings.TrimSpace(req.AccountID)
			if accountID == "" {
				accountID = "acc_gateway"
			}
			idemKey := strings.TrimSpace(c.GetHeader("Idempotency-Key"))
			if idemKey == "" {
				idemKey = "gw-" + req.TenantID
			}
			resp, err := cp.ProvisionDatabase(c.Request.Context(), accountID, idemKey, req.TenantID)
			if err != nil {
				writeControlError(c, err)
				return
			}
			c.JSON(http.StatusCreated, resp)
		})

		internal.GET("/databases", func(c *gin.Context) {
			list, err := cp.ListDatabases(c.Request.Context(), strings.TrimSpace(c.Query("account_id")))
			if err != nil {
				writeControlError(c, err)
				return
			}
			c.JSON(http.StatusOK, gin.H{"databases": list})
		})

		internal.GET("/databases/:id", func(c *gin.Context) {
			info, err := cp.GetDatabase(c.Request.Context(), "", c.Param("id"))
			if err != nil {
				writeControlError(c, err)
				return
			}
			c.JSON(http.StatusOK, info)
		})

		internal.DELETE("/databases/:id", func(c *gin.Context) {
			id := c.Param("id")
			if err := cp.DeleteDatabase(c.Request.Context(), "", id); err != nil {
				writeControlError(c, err)
				return
			}
			c.JSON(http.StatusOK, gin.H{"status": "purged", "tenant_id": id})
		})

		internal.POST("/databases/:id/suspend", func(c *gin.Context) {
			id := c.Param("id")
			if err := cp.SuspendTenant(c.Request.Context(), id, 3*time.Second, nil); err != nil {
				writeControlError(c, err)
				return
			}
			resp := gin.H{"status": "SUSPENDED", "tenant_id": id}
			if st, err := cp.GetLatestOffloadStatus(c.Request.Context(), "", id); err == nil && st != nil {
				resp["generation"] = st.Generation
				resp["offload_op_id"] = st.OpID
				resp["offload_state"] = st.State
			}
			c.JSON(http.StatusOK, resp)
		})

		internal.GET("/databases/:id/offload", func(c *gin.Context) {
			st, err := cp.GetLatestOffloadStatus(c.Request.Context(), "", c.Param("id"))
			if err != nil {
				writeControlError(c, err)
				return
			}
			c.JSON(http.StatusOK, st)
		})

		internal.GET("/offloads/:op_id", func(c *gin.Context) {
			st, err := cp.GetOffloadStatus(c.Request.Context(), c.Param("op_id"))
			if err != nil {
				writeControlError(c, err)
				return
			}
			c.JSON(http.StatusOK, st)
		})

		internal.POST("/databases/:id/start", func(c *gin.Context) {
			id := c.Param("id")
			port, host, sockDir, appPass, err := cp.WakeTenantWithHost(c.Request.Context(), id)
			if err != nil {
				writeControlError(c, err)
				return
			}
			cp.TouchTenantActivity(id)
			c.JSON(http.StatusOK, gin.H{
				"tenant_id":    id,
				"state":        "ACTIVE",
				"host":         host,
				"port":         port,
				"sock_dir":     sockDir,
				"app_password": appPass,
			})
		})

		internal.POST("/databases/:id/lock", func(c *gin.Context) {
			id := c.Param("id")
			if err := cp.LockDatabase(c.Request.Context(), id, 3*time.Second, nil); err != nil {
				writeControlError(c, err)
				return
			}
			c.JSON(http.StatusOK, gin.H{"status": "LOCKED", "tenant_id": id})
		})

		internal.POST("/databases/:id/unlock", func(c *gin.Context) {
			id := c.Param("id")
			if err := cp.UnlockDatabase(c.Request.Context(), id); err != nil {
				writeControlError(c, err)
				return
			}
			c.JSON(http.StatusOK, gin.H{"status": "SUSPENDED", "tenant_id": id})
		})

		internal.GET("/tenants/:id/route", func(c *gin.Context) {
			id := c.Param("id")
			state, port, host, sockDir, appPass, err := cp.GetTenantRouteHostAndCredentials(c.Request.Context(), id)
			if err != nil {
				if errors.Is(err, pgx.ErrNoRows) {
					c.JSON(http.StatusNotFound, gin.H{"error": "tenant not found"})
					return
				}
				c.JSON(http.StatusBadRequest, gin.H{"error": err.Error()})
				return
			}
			c.JSON(http.StatusOK, gin.H{
				"tenant_id":    id,
				"state":        state,
				"host":         host,
				"port":         port,
				"sock_dir":     sockDir,
				"app_password": appPass,
			})
		})

		internal.POST("/tenants/:id/wake", func(c *gin.Context) {
			id := c.Param("id")
			port, host, sockDir, appPass, err := cp.WakeTenantWithHost(c.Request.Context(), id)
			if err != nil {
				if errors.Is(err, pgx.ErrNoRows) {
					c.JSON(http.StatusNotFound, gin.H{"error": "tenant not found"})
					return
				}
				c.JSON(http.StatusServiceUnavailable, gin.H{"error": err.Error()})
				return
			}
			cp.TouchTenantActivity(id)
			c.JSON(http.StatusOK, gin.H{
				"tenant_id":    id,
				"state":        "ACTIVE",
				"host":         host,
				"port":         port,
				"sock_dir":     sockDir,
				"app_password": appPass,
			})
		})

		internal.POST("/tenants/:id/activity", func(c *gin.Context) {
			id := c.Param("id")
			if err := tenant.ValidateID(id); err != nil {
				c.JSON(http.StatusBadRequest, gin.H{"error": err.Error()})
				return
			}
			cp.TouchTenantActivity(id)
			c.Status(http.StatusNoContent)
		})

		internal.GET("/metrics", func(c *gin.Context) {
			usedBytes, totalBytes, utilPct := readMachineMemoryStats()
			activeTenants := 0
			if cp.agent != nil {
				activeTenants = cp.agent.ActiveTenantCount()
			}
			c.JSON(http.StatusOK, gin.H{
				"host":           cp.effectiveBackendHost(),
				"active_tenants": activeTenants,
				"memory": gin.H{
					"used_bytes":  usedBytes,
					"total_bytes": totalBytes,
					"util_pct":    utilPct,
				},
			})
		})
	}
}

// readMachineMemoryStats returns (usedBytes, totalBytes, utilPct) using /proc/meminfo
// (MemTotal - MemAvailable, which accurately reflects reclaimable page cache vs real pressure),
// bounded by cgroup v2 memory.max when set.
func readMachineMemoryStats() (uint64, uint64, float64) {
	var memTotalKB, memAvailKB uint64
	if raw, err := os.ReadFile("/proc/meminfo"); err == nil {
		for _, line := range strings.Split(string(raw), "\n") {
			fields := strings.Fields(line)
			if len(fields) < 2 {
				continue
			}
			v, perr := strconv.ParseUint(fields[1], 10, 64)
			if perr != nil {
				continue
			}
			switch fields[0] {
			case "MemTotal:":
				memTotalKB = v
			case "MemAvailable:":
				memAvailKB = v
			}
		}
	}
	if memTotalKB > 0 {
		total := memTotalKB * 1024
		avail := memAvailKB * 1024
		if avail > total {
			avail = total
		}
		used := total - avail
		pct := (float64(used) / float64(total)) * 100.0
		return used, total, pct
	}
	// Fallback to cgroup v2 if /proc/meminfo unavailable.
	curRaw, err1 := os.ReadFile("/sys/fs/cgroup/memory.current")
	maxRaw, err2 := os.ReadFile("/sys/fs/cgroup/memory.max")
	if err1 == nil && err2 == nil {
		cur, e1 := strconv.ParseUint(strings.TrimSpace(string(curRaw)), 10, 64)
		maxVal, e2 := strconv.ParseUint(strings.TrimSpace(string(maxRaw)), 10, 64)
		if e1 == nil && e2 == nil && maxVal > 0 {
			return cur, maxVal, (float64(cur) / float64(maxVal)) * 100.0
		}
	}
	return 0, 0, 0
}

// StartAutoscalerSocketReporter maintains a persistent TCP socket connection to the
// autoscaler and pushes memory/tenant metrics without polling.
func (cp *ControlPlane) StartAutoscalerSocketReporter(ctx context.Context, addr string) {
	addr = strings.TrimSpace(addr)
	if addr == "" {
		return
	}
	machineID := strings.TrimSpace(os.Getenv("FLY_MACHINE_ID"))
	if machineID == "" {
		machineID = cp.effectiveBackendHost()
	}

	type socketMemory struct {
		UsedBytes  uint64  `json:"used_bytes"`
		TotalBytes uint64  `json:"total_bytes"`
		UtilPct    float64 `json:"util_pct"`
	}
	type socketFrame struct {
		Token         string       `json:"token,omitempty"`
		MachineID     string       `json:"machine_id"`
		Host          string       `json:"host,omitempty"`
		ActiveTenants int          `json:"active_tenants"`
		Memory        socketMemory `json:"memory"`
		TsMs          int64        `json:"ts_ms"`
	}

	go func() {
		for {
			if ctx.Err() != nil {
				return
			}
			dialer := net.Dialer{Timeout: 5 * time.Second, KeepAlive: 15 * time.Second}
			conn, err := dialer.DialContext(ctx, "tcp", addr)
			if err != nil {
				select {
				case <-ctx.Done():
					return
				case <-time.After(2 * time.Second):
					continue
				}
			}
			log.Printf("[air-server] connected telemetry socket to autoscaler (%s)", addr)

			lastSent := time.Time{}
			lastPct := -100.0
			ticker := time.NewTicker(1 * time.Second)
			connBroken := false
			for !connBroken {
				used, total, pct := readMachineMemoryStats()
				now := time.Now()
				if lastSent.IsZero() || pct >= 70.0 || math.Abs(pct-lastPct) >= 2.0 || now.Sub(lastSent) >= 10*time.Second {
					activeTenants := 0
					if cp.agent != nil {
						activeTenants = cp.agent.ActiveTenantCount()
					}
					frame := socketFrame{
						Token:         cp.internalToken,
						MachineID:     machineID,
						Host:          cp.effectiveBackendHost(),
						ActiveTenants: activeTenants,
						Memory: socketMemory{
							UsedBytes:  used,
							TotalBytes: total,
							UtilPct:    pct,
						},
						TsMs: now.UnixMilli(),
					}
					b, _ := json.Marshal(frame)
					b = append(b, '\n')
					_ = conn.SetWriteDeadline(now.Add(5 * time.Second))
					if _, werr := conn.Write(b); werr != nil {
						log.Printf("[air-server] autoscaler socket write failed: %v", werr)
						connBroken = true
						break
					}
					lastSent = now
					lastPct = pct
				}
				select {
				case <-ctx.Done():
					ticker.Stop()
					_ = conn.Close()
					return
				case <-ticker.C:
				}
			}
			ticker.Stop()
			_ = conn.Close()
			select {
			case <-ctx.Done():
				return
			case <-time.After(2 * time.Second):
			}
		}
	}()
}

func (cp *ControlPlane) internalAuthMiddleware() gin.HandlerFunc {
	return func(c *gin.Context) {
		if cp.internalToken == "" {
			if InsecureNoInternalTokenAllowed() {
				c.Next()
				return
			}
			c.AbortWithStatusJSON(http.StatusUnauthorized, gin.H{"error": ErrUnauthorized.Error()})
			return
		}
		tok := strings.TrimSpace(c.GetHeader("X-Air-Internal-Token"))
		if tok == "" {
			authHeader := strings.TrimSpace(c.GetHeader("Authorization"))
			if len(authHeader) > 7 && strings.EqualFold(authHeader[:7], "Bearer ") {
				tok = strings.TrimSpace(authHeader[7:])
			}
		}
		if subtle.ConstantTimeCompare([]byte(tok), []byte(cp.internalToken)) != 1 {
			c.AbortWithStatusJSON(http.StatusUnauthorized, gin.H{"error": ErrUnauthorized.Error()})
			return
		}
		c.Next()
	}
}

// NewHTTPPoolDrainFn returns a cooperative pool drain callback that calls air-gateway's admin HTTP API.
func NewHTTPPoolDrainFn(gatewayAdminURL, internalToken string) func(tenantID string, timeout time.Duration) error {
	base := strings.TrimRight(strings.TrimSpace(gatewayAdminURL), "/")
	if base == "" {
		return nil
	}
	client := &http.Client{Timeout: 5 * time.Second}
	return func(tenantID string, timeout time.Duration) error {
		if timeout <= 0 {
			timeout = 2 * time.Second
		}
		ctx, cancel := context.WithTimeout(context.Background(), timeout+2*time.Second)
		defer cancel()
		endpoint := fmt.Sprintf("%s/internal/v1/tenants/%s/drain?timeout=%s", base, url.PathEscape(tenantID), url.QueryEscape(timeout.String()))
		req, err := http.NewRequestWithContext(ctx, http.MethodPost, endpoint, nil)
		if err != nil {
			return err
		}
		if internalToken != "" {
			req.Header.Set("X-Air-Internal-Token", internalToken)
		}
		resp, err := client.Do(req)
		if err != nil {
			return err
		}
		defer func() {
			_, _ = io.Copy(io.Discard, resp.Body)
			_ = resp.Body.Close()
		}()
		if resp.StatusCode == http.StatusOK {
			return nil
		}
		if resp.StatusCode == http.StatusConflict {
			return fmt.Errorf("%w: gateway vetoed drain", cell.ErrDrainVetoed)
		}
		return fmt.Errorf("gateway drain failed with status %d", resp.StatusCode)
	}
}

func (cp *ControlPlane) authMiddleware() gin.HandlerFunc {
	return func(c *gin.Context) {
		authHeader := strings.TrimSpace(c.GetHeader("Authorization"))
		if len(authHeader) < 8 || !strings.EqualFold(authHeader[:7], "Bearer ") {
			c.AbortWithStatusJSON(http.StatusUnauthorized, gin.H{"error": ErrUnauthorized.Error()})
			return
		}
		rawToken := strings.TrimSpace(authHeader[7:])

		var accountID string
		if cp.jwtVerifier != nil && auth.LooksLikeJWT(rawToken) {
			claims, err := cp.jwtVerifier.Verify(c.Request.Context(), rawToken)
			if err != nil {
				c.AbortWithStatusJSON(http.StatusUnauthorized, gin.H{"error": ErrUnauthorized.Error()})
				return
			}
			accountID = claims.AccountID
		} else {
			var err error
			accountID, _, err = cp.AuthenticateAPIKey(c.Request.Context(), rawToken)
			if err != nil {
				if errors.Is(err, ErrUnauthorized) {
					c.AbortWithStatusJSON(http.StatusUnauthorized, gin.H{"error": err.Error()})
				} else {
					c.AbortWithStatusJSON(http.StatusInternalServerError, gin.H{"error": "authentication check failed"})
				}
				return
			}
		}

		if hdrAcct := strings.TrimSpace(c.GetHeader("X-Account-ID")); hdrAcct != "" && hdrAcct != accountID {
			c.AbortWithStatusJSON(http.StatusForbidden, gin.H{"error": ErrForbidden.Error()})
			return
		}
		c.Set(accountIDContextKey, accountID)
		c.Next()
	}
}

func decodeJSONBody(c *gin.Context, dst any, allowEOF bool) bool {
	err := json.NewDecoder(http.MaxBytesReader(c.Writer, c.Request.Body, maxJSONBodyBytes)).Decode(dst)
	if err != nil && (!allowEOF || !errors.Is(err, io.EOF)) {
		c.JSON(http.StatusBadRequest, gin.H{"error": "invalid JSON body"})
		return false
	}
	return true
}

func writeControlError(c *gin.Context, err error) {
	status := http.StatusBadRequest
	switch {
	case errors.Is(err, ErrNotFound):
		status = http.StatusNotFound
	case errors.Is(err, ErrForbidden):
		status = http.StatusForbidden
	case errors.Is(err, ErrIdempotencyConflict):
		status = http.StatusConflict
	case errors.Is(err, ErrBackupNotConfigured):
		status = http.StatusServiceUnavailable
	case errors.Is(err, backup.ErrTargetOutOfRange), errors.Is(err, backup.ErrInvalidRecoveryTarget):
		status = http.StatusUnprocessableEntity
	case errors.Is(err, backup.ErrInvalidBackupManifest), errors.Is(err, backup.ErrObjectChecksum), errors.Is(err, backup.ErrObjectMissing), errors.Is(err, backup.ErrMissingWALSegment), errors.Is(err, backup.ErrWALDiscontinuity):
		status = http.StatusConflict
	}
	c.JSON(status, gin.H{"error": err.Error()})
}

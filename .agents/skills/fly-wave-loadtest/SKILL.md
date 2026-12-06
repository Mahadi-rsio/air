---
name: fly-wave-loadtest
description: >-
  Run, monitor, and clean up the Fly.io wave load test for Air (air-pg-server,
  air-pg-gateway, air-pg-autoscaler, air-pg-pageserver, air-pg-read-engine).
  Use when the user asks to run a load test, benchmark autoscaling/concurrency
  on Fly.io, wipe test DBs/volumes before a run, or clean up Fly load test
  resources afterward.
---

# Fly.io Wave Load Test Runbook

This skill encodes the exact end-to-end procedure for running the Fly.io-hosted
wave load test (`./scripts/loadtest-waves.sh`) against the `sin` cluster and
cleaning up all billable resources afterward.

## Environment & Baseline Inventory

Always prefix `fly` commands with:
```bash
export PATH="$HOME/.fly/bin:$PATH"
```

Core baseline machines in `sin` (never destroy these or their baseline volumes):
- `air-pg-server`: baseline machine `080e625dfde148`, baseline volume `vol_re1x05zxn6x2emd4`
- `air-pg-gateway`: baseline machine `83dde2db704368` (`256MB / 1x CPU`), baseline volume `vol_vgnz8512n0wyw214`
- `air-pg-autoscaler`: baseline machine `28623d4f6d74d8`
- `air-pg-pageserver`: baseline machine `84ee503b2391d8`
- `air-pg-read-engine`: baseline machine `6837171a0465d8`
- `air-pg-loadgen`: temporary app (0 machines outside active test runs)

## Step 1: Deploy Code Changes (If Any)

Always use remote Docker builds without Depot:
```bash
fly deploy -c deploy/fly/fly.server.toml --remote-only --depot=false -y
fly deploy -c deploy/fly/fly.gateway.toml --remote-only --depot=false -y
fly deploy -c deploy/fly/fly.autoscaler.toml --remote-only --depot=false -y
```
Start `air-pg-pageserver` and `air-pg-read-engine` before deploying `air-pg-server`,
and start `air-pg-server` before deploying `air-pg-gateway`, so smoke checks pass.

## Step 2: Pre-Flight Clean Slate

1. Verify no stale burst machines or volumes exist on `air-pg-server`, `air-pg-gateway`, or `air-pg-loadgen`. Destroy any non-baseline machines/volumes first.
2. Start the baseline machines (`pageserver`, `read-engine`, `server`, `gateway`).
3. Wipe previous test databases and volume data (targeting the exact baseline `--machine` ID):
```bash
export PATH="$HOME/.fly/bin:$PATH"
fly ssh console -a air-pg-server --machine 080e625dfde148 -C 'sh -c "psql \"\$AIR_META_DSN\" -c \"TRUNCATE TABLE clusters, idempotency_records, provisioning_ops CASCADE;\" && rm -rf /var/lib/air/tenants/active/* /var/lib/air/tenants/claiming/* /var/lib/air/lfc/* /var/lib/air/spool/wal/* && df -h /var/lib/air"'
fly ssh console -a air-pg-pageserver --machine 84ee503b2391d8 -C 'sh -c "rm -rf /var/lib/air-pageserver/ps_layers/* /var/lib/air-pageserver/wal/* /var/lib/air-pageserver/cache/* && df -h /var/lib/air-pageserver"'
fly ssh console -a air-pg-gateway --machine 83dde2db704368 -C 'sh -c "rm -rf /var/lib/air-gateway/metering/* && df -h /var/lib/air-gateway"'
```
4. Restart `air-pg-server` and wait ~15s so the 6-slot warm `initdb` pool populates:
```bash
fly machine restart 080e625dfde148 --app air-pg-server >/dev/null
sleep 15
```

## Step 3: Run the Detached Wave Load Test

Run `./scripts/loadtest-waves.sh` (it builds `scripts/wave-loadtest`, clears both primary and secondary autoscaler state files, launches a temporary `2x CPU / 2GB RAM` `air-pg-loadgen` VM in `sin`, runs `wave-loadtest` detached via `nohup` so SSH tunnel drops cannot interrupt it, and streams logs):
```bash
export PATH="$HOME/.fly/bin:$PATH"
./scripts/loadtest-waves.sh
```

Configurable env vars (with defaults):
- `WAVE_SIZE=10` (DBs added per wave)
- `WAVE_INTERVAL=1m`
- `MAX_WAVES=10`
- `CONNS_PER_DB=100`
- `THINK=1s`
- `DIAL_CONC=200`
- `CREATE_CONC=2`

## Step 4: Monitor Live Progress

While running in the background:
- Read the background task log for wave QPS, active DBs/connections, and error counts.
- Check autoscaling and machine tiers:
```bash
export PATH="$HOME/.fly/bin:$PATH"
fly machines list -a air-pg-server
fly machines list -a air-pg-gateway
fly logs -a air-pg-autoscaler --no-tail | grep -E "scale_out|blocked|telemetry" | tail -n 25
```

Expected tiered autoscaling at `65%` RAM (only when all active machines reach `>= 65%`):
- `air-pg-server` (max 10): `1GB 1x -> 2GB 2x -> 4GB 2x -> 6GB 4x -> 8GB 4x`
- `air-pg-gateway` (max 10): `256MB 1x` baseline → `1GB 2x -> 2GB 2x -> 4GB 2x -> 8GB 4x`

## Step 5: Mandatory Post-Test Cleanup

ALWAYS run this immediately after every test (whether it completes, fails, or is canceled).
Stop `air-pg-autoscaler` **first** so it cannot spawn new bursts during teardown!

```bash
export PATH="$HOME/.fly/bin:$PATH"

# 1. Stop autoscaler first so no new bursts spawn
fly machine stop 28623d4f6d74d8 --app air-pg-autoscaler || true

# 2. Destroy all burst machines & volumes + loadgen
for id in $(fly machines list -a air-pg-server --json | python3 -c 'import sys,json; print(" ".join(m["id"] for m in json.load(sys.stdin) if m["id"] != "080e625dfde148"))'); do
  fly machine destroy "$id" --app air-pg-server --force || true
done
for vid in $(fly volumes list -a air-pg-server --json | python3 -c 'import sys,json; print(" ".join(v["id"] for v in json.load(sys.stdin) if v["id"] != "vol_re1x05zxn6x2emd4"))'); do
  fly volumes destroy "$vid" --app air-pg-server -y || true
done
for id in $(fly machines list -a air-pg-gateway --json | python3 -c 'import sys,json; print(" ".join(m["id"] for m in json.load(sys.stdin) if m["id"] != "83dde2db704368"))'); do
  fly machine destroy "$id" --app air-pg-gateway --force || true
done
for vid in $(fly volumes list -a air-pg-gateway --json | python3 -c 'import sys,json; print(" ".join(v["id"] for v in json.load(sys.stdin) if v["id"] != "vol_vgnz8512n0wyw214"))'); do
  fly volumes destroy "$vid" --app air-pg-gateway -y || true
done
for id in $(fly machines list -a air-pg-loadgen --json | python3 -c 'import sys,json; print(" ".join(m["id"] for m in json.load(sys.stdin)))'); do
  fly machine destroy "$id" --app air-pg-loadgen --force || true
done

# 3. Stop all remaining baseline machines
fly machine stop 080e625dfde148 --app air-pg-server || true
fly machine stop 83dde2db704368 --app air-pg-gateway || true
fly machine stop 84ee503b2391d8 --app air-pg-pageserver || true
fly machine stop 6837171a0465d8 --app air-pg-read-engine || true

# 4. Verify zero public IPs remain on air-pg-gateway and all machines are stopped
fly ips list -a air-pg-gateway
```

## Security & Output Hygiene
- Never print `AIR_INTERNAL_TOKEN`, `AIR_META_DSN`, or any Fly tokens/secrets in logs or responses.
- Report peak concurrent DBs, peak active connections, peak/avg QPS, latency percentiles, query/creation error counts, autoscaled tiers, and confirmed cleanup status.

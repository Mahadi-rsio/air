package readadapter

import (
	"context"
	"errors"
	"fmt"
	"strings"
)

// SnapshotBehindPrefix prefixes Read Engine error messages returned when the
// query snapshot cannot prove it includes the tenant's required WAL watermark.
const SnapshotBehindPrefix = "AIR_SNAPSHOT_BEHIND:"

// ErrSnapshotBehind indicates the Read Engine's query snapshot does not meet
// the required (generation, minLSN) watermark and the caller should fall back
// to the PostgreSQL primary before any results are sent to the client.
var ErrSnapshotBehind = errors.New(SnapshotBehindPrefix + " snapshot behind required watermark")

// SnapshotBehindError provides structured diagnostics for a watermark rejection.
type SnapshotBehindError struct {
	RequiredGen string
	ActualGen   string
	RequiredLSN uint64
	ActualLSN   uint64
	Reason      string
}

func (e *SnapshotBehindError) Error() string {
	if e.Reason != "" {
		return fmt.Sprintf("%s %s (required_gen=%q actual_gen=%q required_lsn=%s actual_lsn=%s)",
			SnapshotBehindPrefix, e.Reason, e.RequiredGen, e.ActualGen, FormatPGLSN(e.RequiredLSN), formatLSNHex(e.ActualLSN))
	}
	return fmt.Sprintf("%s required_gen=%q actual_gen=%q required_lsn=%s actual_lsn=%s",
		SnapshotBehindPrefix, e.RequiredGen, e.ActualGen, FormatPGLSN(e.RequiredLSN), formatLSNHex(e.ActualLSN))
}

func (e *SnapshotBehindError) Unwrap() error {
	return ErrSnapshotBehind
}

// ReadWatermarkRequirement specifies the minimum WAL LSN and optional database
// generation that the Read Engine's actual query snapshot must satisfy.
type ReadWatermarkRequirement struct {
	Generation string
	MinLSN     uint64
}

type readWatermarkCtxKey struct{}

// ContextWithReadWatermark attaches a ReadWatermarkRequirement to ctx.
func ContextWithReadWatermark(ctx context.Context, req ReadWatermarkRequirement) context.Context {
	if ctx == nil {
		ctx = context.Background()
	}
	return context.WithValue(ctx, readWatermarkCtxKey{}, req)
}

// ReadWatermarkFromContext extracts an attached ReadWatermarkRequirement from ctx.
func ReadWatermarkFromContext(ctx context.Context) (ReadWatermarkRequirement, bool) {
	if ctx == nil {
		return ReadWatermarkRequirement{}, false
	}
	req, ok := ctx.Value(readWatermarkCtxKey{}).(ReadWatermarkRequirement)
	if !ok || (req.MinLSN == 0 && req.Generation == "") {
		return ReadWatermarkRequirement{}, false
	}
	return req, true
}

// parseReadWatermark parses the air.read_watermark session variable value.
// Accepted formats:
//   - "" / "off" / "0": clears the watermark requirement
//   - "<generation>@<X/YYYYYYYY>": requires matching generation (if non-empty) and LSN >= parsed LSN
//   - "<X/YYYYYYYY>": requires LSN >= parsed LSN without generation pinning
func parseReadWatermark(raw string) (ReadWatermarkRequirement, error) {
	s := strings.TrimSpace(raw)
	if s == "" || strings.EqualFold(s, "off") || s == "0" {
		return ReadWatermarkRequirement{}, nil
	}
	sep := strings.LastIndexByte(s, '@')
	if sep < 0 {
		if colon := strings.LastIndexByte(s, ':'); colon >= 0 {
			slash := strings.IndexByte(s, '/')
			if slash < 0 || colon < slash {
				sep = colon
			}
		}
	}
	if sep >= 0 {
		gen := strings.TrimSpace(s[:sep])
		lsnStr := strings.TrimSpace(s[sep+1:])
		var lsn uint64
		if lsnStr != "" && lsnStr != "0" {
			lsn = ParsePGLSN(lsnStr)
			if lsn == 0 {
				return ReadWatermarkRequirement{}, fmt.Errorf("invalid air.read_watermark LSN %q", lsnStr)
			}
		}
		return ReadWatermarkRequirement{Generation: gen, MinLSN: lsn}, nil
	}
	lsn := ParsePGLSN(s)
	if lsn == 0 {
		return ReadWatermarkRequirement{}, fmt.Errorf("invalid air.read_watermark value %q", raw)
	}
	return ReadWatermarkRequirement{MinLSN: lsn}, nil
}

// verifySnapshotMeetsWatermark ensures the snapshot actually used to execute a
// query satisfies req. Sentinel LSNs (0 and ^uint64(0)) never satisfy MinLSN > 0.
func verifySnapshotMeetsWatermark(req ReadWatermarkRequirement, actualGen string, actualLSN uint64) error {
	if req.Generation != "" && actualGen != req.Generation {
		return &SnapshotBehindError{
			RequiredGen: req.Generation,
			ActualGen:   actualGen,
			RequiredLSN: req.MinLSN,
			ActualLSN:   actualLSN,
			Reason:      "generation mismatch",
		}
	}
	if req.MinLSN > 0 && (actualLSN == 0 || actualLSN == ^uint64(0) || actualLSN < req.MinLSN) {
		return &SnapshotBehindError{
			RequiredGen: req.Generation,
			ActualGen:   actualGen,
			RequiredLSN: req.MinLSN,
			ActualLSN:   actualLSN,
			Reason:      "snapshot LSN behind required watermark",
		}
	}
	return nil
}

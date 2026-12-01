//go:build linux

package gateway

import "syscall"

// rusageThread is Linux's RUSAGE_THREAD constant (1).
const rusageThread = 1

// threadCPUTimeUs returns the cumulative user+system CPU time (in microseconds)
// consumed by the calling OS thread. Used for lightweight per-query CPU metering.
func threadCPUTimeUs() uint64 {
	var ru syscall.Rusage
	if err := syscall.Getrusage(rusageThread, &ru); err != nil {
		return 0
	}
	userUs := uint64(ru.Utime.Sec)*1_000_000 + uint64(ru.Utime.Usec)
	sysUs := uint64(ru.Stime.Sec)*1_000_000 + uint64(ru.Stime.Usec)
	return userUs + sysUs
}

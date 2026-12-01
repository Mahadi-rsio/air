//go:build !linux

package gateway

func threadCPUTimeUs() uint64 {
	return 0
}

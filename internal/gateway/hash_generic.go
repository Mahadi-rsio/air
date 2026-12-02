//go:build !amd64 || purego

package gateway

var hwSSE42Detected = false

func hashStringCRC32CHW(s string, seed1, seed2 uint32) uint64 {
	return hashStringCRC32CPureGo(s, seed1, seed2)
}

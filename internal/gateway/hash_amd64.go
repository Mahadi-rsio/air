//go:build amd64 && !purego

package gateway

import "golang.org/x/sys/cpu"

var hwSSE42Detected = cpu.X86.HasSSE42

//go:noescape
func hashStringSSE42(s string, seed1, seed2 uint32) uint64

func hashStringCRC32CHW(s string, seed1, seed2 uint32) uint64 {
	return hashStringSSE42(s, seed1, seed2)
}

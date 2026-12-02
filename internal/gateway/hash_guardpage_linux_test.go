//go:build linux && amd64 && !purego

package gateway

import (
	"os"
	"syscall"
	"testing"
	"unsafe"
)

// TestHashStringSSE42GuardPageNoOverread places strings of every length 0..512
// (and 4096) flush against an OS PROT_NONE guard page. Any 1-byte overread by
// hashStringSSE42 will immediately fault with SIGSEGV.
func TestHashStringSSE42GuardPageNoOverread(t *testing.T) {
	if !hwSSE42Detected {
		t.Skip("SSE4.2 not available on this CPU")
	}
	pageSize := os.Getpagesize()
	mem, err := syscall.Mmap(-1, 0, pageSize*2, syscall.PROT_READ|syscall.PROT_WRITE, syscall.MAP_PRIVATE|syscall.MAP_ANON)
	if err != nil {
		t.Fatalf("mmap failed: %v", err)
	}
	defer func() { _ = syscall.Munmap(mem) }()

	// Mark the second page PROT_NONE so any read past page 0 immediately faults.
	if err := syscall.Mprotect(mem[pageSize:], syscall.PROT_NONE); err != nil {
		t.Fatalf("mprotect PROT_NONE failed: %v", err)
	}

	for i := 0; i < pageSize; i++ {
		mem[i] = byte((i*73 + 19) & 0xFF)
	}

	const (
		s1 = uint32(0x7f4a7c15)
		s2 = uint32(0x1ce4e5b9)
	)
	lengths := make([]int, 0, 520)
	for n := 0; n <= 512; n++ {
		lengths = append(lengths, n)
	}
	if pageSize >= 4096 {
		lengths = append(lengths, 1024, 2048, 4095, 4096)
	}

	for _, n := range lengths {
		if n > pageSize {
			continue
		}
		var s string
		if n > 0 {
			start := pageSize - n
			s = unsafe.String(&mem[start], n)
		}
		hw := hashStringSSE42(s, s1, s2)
		pg := hashStringCRC32CPureGo(s, s1, s2)
		if hw != pg {
			t.Fatalf("guard-page len=%d mismatch: hw=0x%016x pg=0x%016x", n, hw, pg)
		}
	}
}

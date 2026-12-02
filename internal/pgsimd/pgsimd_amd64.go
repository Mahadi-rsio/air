//go:build amd64

package pgsimd

import "golang.org/x/sys/cpu"

var hasAVX2 = cpu.X86.HasAVX2

//go:noescape
func isZeroPageAVX2(p *byte, n int) bool

//go:noescape
func containsUint32AVX2(p *uint32, n int, target uint32) bool

//go:noescape
func unpackLinePointersAMD64(src *byte, dst *uint16, n int)

// IsZeroBytes returns true if every byte in b is 0, using AVX2 when available.
func IsZeroBytes(b []byte) bool {
	if len(b) == 0 {
		return true
	}
	if hasAVX2 {
		return isZeroPageAVX2(&b[0], len(b))
	}
	for _, v := range b {
		if v != 0 {
			return false
		}
	}
	return true
}

// ContainsUint32 reports whether target is present in xs, using AVX2 when len(xs) >= 8.
func ContainsUint32(xs []uint32, target uint32) bool {
	n := len(xs)
	if n == 0 {
		return false
	}
	if hasAVX2 && n >= 8 {
		return containsUint32AVX2(&xs[0], n, target)
	}
	for _, v := range xs {
		if v == target {
			return true
		}
	}
	return false
}

// UnpackLinePointers unpacks n 4-byte PostgreSQL ItemIdData entries starting at src
// into n packed 6-byte {Offset, Flags, Length} uint16 triples starting at dst.
// Caller must guarantee src has at least n*4 bytes and dst has capacity for n*3 uint16s.
func UnpackLinePointers(src *byte, dst *uint16, n int) {
	if n <= 0 {
		return
	}
	unpackLinePointersAMD64(src, dst, n)
}

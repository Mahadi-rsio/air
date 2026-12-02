//go:build !amd64

package pgsimd

import (
	"encoding/binary"
	"unsafe"
)

// IsZeroBytes returns true if every byte in b is 0.
func IsZeroBytes(b []byte) bool {
	for _, v := range b {
		if v != 0 {
			return false
		}
	}
	return true
}

// ContainsUint32 reports whether target is present in xs.
func ContainsUint32(xs []uint32, target uint32) bool {
	for _, v := range xs {
		if v == target {
			return true
		}
	}
	return false
}

// UnpackLinePointers unpacks n 4-byte PostgreSQL ItemIdData entries starting at src
// into n packed 6-byte {Offset, Flags, Length} uint16 triples starting at dst.
func UnpackLinePointers(src *byte, dst *uint16, n int) {
	if n <= 0 {
		return
	}
	srcSlice := unsafe.Slice(src, n*4)
	dstSlice := unsafe.Slice(dst, n*3)
	for i := 0; i < n; i++ {
		raw := binary.LittleEndian.Uint32(srcSlice[i*4 : (i+1)*4])
		dstSlice[i*3] = uint16(raw & 0x7FFF)
		dstSlice[i*3+1] = uint16((raw >> 15) & 0x0003)
		dstSlice[i*3+2] = uint16((raw >> 17) & 0x7FFF)
	}
}

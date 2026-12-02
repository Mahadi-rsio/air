package readadapter

import (
	"unsafe"

	"github.com/Mahadi-rsio/air/internal/pgsimd"
)

// Compile-time check that LinePointer is exactly 6 bytes with {Offset@0, Flags@2, Length@4}.
var _ [6]byte = [unsafe.Sizeof(LinePointer{})]byte{}

func isZeroPageFast(page []byte) bool {
	return pgsimd.IsZeroBytes(page)
}

func containsUint32Fast(xs []uint32, target uint32) bool {
	return pgsimd.ContainsUint32(xs, target)
}

func parseLinePointersFast(page []byte, n int, out []LinePointer) []LinePointer {
	if n <= 0 {
		return out[:0]
	}
	out = out[:n]
	pgsimd.UnpackLinePointers(&page[PGPageHeaderSize], (*uint16)(unsafe.Pointer(&out[0])), n)
	return out
}

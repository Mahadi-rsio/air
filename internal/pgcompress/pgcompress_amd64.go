//go:build amd64

package pgcompress

import "fmt"

//go:noescape
func lz4DecompressBlockAMD64(dst *byte, dstLen int, src *byte, srcLen int) int

//go:noescape
func pglzDecompressAMD64(dst *byte, dstLen int, src *byte, srcLen int) int

// DecompressLZ4BlockInto decompresses raw LZ4 block src into dst using amd64 assembly.
func DecompressLZ4BlockInto(dst, src []byte) (int, error) {
	if len(dst) == 0 {
		if len(src) == 0 {
			return 0, nil
		}
		return 0, fmt.Errorf("%w: non-empty lz4 block for empty dst", ErrCorruptInput)
	}
	if len(src) == 0 {
		return 0, nil
	}
	n := lz4DecompressBlockAMD64(&dst[0], len(dst), &src[0], len(src))
	if n < 0 {
		return 0, fmt.Errorf("%w: lz4 decode error code %d", ErrCorruptInput, n)
	}
	return n, nil
}

// DecompressPGLZInto decompresses PostgreSQL PGLZ src into dst using amd64 assembly.
func DecompressPGLZInto(dst, src []byte) (int, error) {
	if len(dst) == 0 {
		if len(src) == 0 {
			return 0, nil
		}
		return 0, fmt.Errorf("%w: non-empty pglz block for empty dst", ErrCorruptInput)
	}
	if len(src) == 0 {
		return 0, nil
	}
	n := pglzDecompressAMD64(&dst[0], len(dst), &src[0], len(src))
	if n < 0 {
		return 0, fmt.Errorf("%w: pglz decode error code %d", ErrCorruptInput, n)
	}
	return n, nil
}

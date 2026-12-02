package pgcompress

import (
	"errors"
	"fmt"
)

var (
	ErrInvalidSize      = errors.New("pgcompress: invalid raw size")
	ErrCorruptInput     = errors.New("pgcompress: corrupt or truncated compressed block")
	ErrSizeMismatch     = errors.New("pgcompress: decompressed size mismatch")
)

// DecompressLZ4Block decompresses a raw LZ4 block (as produced by PostgreSQL's
// LZ4_compress_default / WAL FPI / TOAST) into a new slice of exact length rawSize.
func DecompressLZ4Block(src []byte, rawSize int) ([]byte, error) {
	if rawSize < 0 {
		return nil, fmt.Errorf("%w: %d", ErrInvalidSize, rawSize)
	}
	if rawSize == 0 {
		if len(src) == 0 {
			return []byte{}, nil
		}
		return nil, fmt.Errorf("%w: non-empty lz4 block for rawSize=0", ErrCorruptInput)
	}
	if len(src) == 0 {
		return nil, fmt.Errorf("%w: empty lz4 block for rawSize=%d", ErrCorruptInput, rawSize)
	}
	dst := make([]byte, rawSize)
	n, err := DecompressLZ4BlockInto(dst, src)
	if err != nil {
		return nil, err
	}
	if n != rawSize {
		return nil, fmt.Errorf("%w: lz4 got=%d want=%d", ErrSizeMismatch, n, rawSize)
	}
	return dst, nil
}

// DecompressPGLZ decompresses a PostgreSQL PGLZ payload (WAL FPI or TOAST)
// into a new slice of exact length rawSize.
func DecompressPGLZ(src []byte, rawSize int) ([]byte, error) {
	if rawSize < 0 {
		return nil, fmt.Errorf("%w: %d", ErrInvalidSize, rawSize)
	}
	if rawSize == 0 {
		if len(src) == 0 {
			return []byte{}, nil
		}
		return nil, fmt.Errorf("%w: non-empty pglz block for rawSize=0", ErrCorruptInput)
	}
	if len(src) == 0 {
		return nil, fmt.Errorf("%w: empty pglz block for rawSize=%d", ErrCorruptInput, rawSize)
	}
	dst := make([]byte, rawSize)
	n, err := DecompressPGLZInto(dst, src)
	if err != nil {
		return nil, err
	}
	if n != rawSize {
		return nil, fmt.Errorf("%w: pglz got=%d want=%d", ErrSizeMismatch, n, rawSize)
	}
	return dst, nil
}

// decompressLZ4BlockGo is the pure-Go reference implementation for raw LZ4 blocks.
func decompressLZ4BlockGo(dst, src []byte) (int, error) {
	rawSize := len(dst)
	dp := 0
	sp := 0
	for sp < len(src) {
		token := src[sp]
		sp++

		litLen := int(token >> 4)
		if litLen == 15 {
			for {
				if sp >= len(src) {
					return 0, fmt.Errorf("%w: truncated lz4 literal length", ErrCorruptInput)
				}
				b := src[sp]
				sp++
				litLen += int(b)
				if b != 255 {
					break
				}
			}
		}
		if litLen < 0 || sp+litLen > len(src) || dp+litLen > rawSize {
			return 0, fmt.Errorf("%w: lz4 literal out of bounds", ErrCorruptInput)
		}
		copy(dst[dp:dp+litLen], src[sp:sp+litLen])
		dp += litLen
		sp += litLen

		if sp == len(src) {
			break
		}

		if sp+2 > len(src) {
			return 0, fmt.Errorf("%w: truncated lz4 match offset", ErrCorruptInput)
		}
		off := int(src[sp]) | (int(src[sp+1]) << 8)
		sp += 2
		if off <= 0 || off > dp {
			return 0, fmt.Errorf("%w: invalid lz4 match offset=%d dstLen=%d", ErrCorruptInput, off, dp)
		}

		matchLen := int(token&0x0F) + 4
		if (token & 0x0F) == 15 {
			for {
				if sp >= len(src) {
					return 0, fmt.Errorf("%w: truncated lz4 match length", ErrCorruptInput)
				}
				b := src[sp]
				sp++
				matchLen += int(b)
				if b != 255 {
					break
				}
			}
		}
		if matchLen < 4 || dp+matchLen > rawSize {
			return 0, fmt.Errorf("%w: lz4 match exceeds rawSize", ErrCorruptInput)
		}
		for k := 0; k < matchLen; k++ {
			dst[dp] = dst[dp-off]
			dp++
		}
	}
	return dp, nil
}

// decompressPGLZGo is the pure-Go reference implementation for PostgreSQL PGLZ.
func decompressPGLZGo(dst, src []byte) (int, error) {
	rawSize := len(dst)
	dp := 0
	sp := 0
	for sp < len(src) && dp < rawSize {
		ctrl := src[sp]
		sp++
		for bit := 0; bit < 8 && sp < len(src) && dp < rawSize; bit++ {
			if (ctrl & (1 << uint(bit))) != 0 {
				if sp+2 > len(src) {
					return 0, fmt.Errorf("%w: truncated pglz backreference", ErrCorruptInput)
				}
				b0 := int(src[sp])
				b1 := int(src[sp+1])
				sp += 2
				matchLen := (b0 & 0x0f) + 3
				matchOff := ((b0 & 0xf0) << 4) | b1
				if matchLen == 18 {
					if sp >= len(src) {
						return 0, fmt.Errorf("%w: truncated pglz extended length", ErrCorruptInput)
					}
					matchLen += int(src[sp])
					sp++
				}
				if matchOff <= 0 || matchOff > dp {
					return 0, fmt.Errorf("%w: invalid pglz offset=%d dstLen=%d", ErrCorruptInput, matchOff, dp)
				}
				for k := 0; k < matchLen && dp < rawSize; k++ {
					dst[dp] = dst[dp-matchOff]
					dp++
				}
			} else {
				dst[dp] = src[sp]
				dp++
				sp++
			}
		}
	}
	return dp, nil
}

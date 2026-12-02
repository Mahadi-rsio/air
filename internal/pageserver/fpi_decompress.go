package pageserver

import (
	"fmt"

	"github.com/Mahadi-rsio/air/internal/pgcompress"
)

// decompressFPIPayload decompresses a PostgreSQL 17 full-page image payload
// compressed with PGLZ, LZ4, or ZSTD to rawSize bytes.
func decompressFPIPayload(imageInfo uint8, src []byte, rawSize int) ([]byte, error) {
	if rawSize <= 0 || rawSize > PageSize {
		return nil, fmt.Errorf("pageserver: invalid FPI rawSize=%d", rawSize)
	}
	switch {
	case (imageInfo & BkpImageCompressPGLZ) != 0:
		return pglzDecompressFPI(src, rawSize)
	case (imageInfo & BkpImageCompressLZ4) != 0:
		return lz4BlockDecompressFPI(src, rawSize)
	case (imageInfo & BkpImageCompressZSTD) != 0:
		_, dec, err := getV2Zstd()
		if err != nil {
			return nil, fmt.Errorf("pageserver: zstd FPI decoder init: %w", err)
		}
		out, err := dec.DecodeAll(src, make([]byte, 0, rawSize))
		if err != nil {
			return nil, fmt.Errorf("pageserver: zstd FPI decompress: %w", err)
		}
		if len(out) != rawSize {
			return nil, fmt.Errorf("pageserver: zstd FPI size mismatch got=%d want=%d", len(out), rawSize)
		}
		return out, nil
	default:
		return nil, ErrCompressedFPI
	}
}

// pglzDecompressFPI implements PostgreSQL's pglz_decompress for WAL FPIs.
func pglzDecompressFPI(src []byte, rawSize int) ([]byte, error) {
	out, err := pgcompress.DecompressPGLZ(src, rawSize)
	if err != nil {
		return nil, fmt.Errorf("pageserver: pglz FPI decompress: %w", err)
	}
	return out, nil
}

// lz4BlockDecompressFPI implements raw LZ4 block decompression matching PostgreSQL's LZ4_decompress_safe.
func lz4BlockDecompressFPI(src []byte, rawSize int) ([]byte, error) {
	out, err := pgcompress.DecompressLZ4Block(src, rawSize)
	if err != nil {
		return nil, fmt.Errorf("pageserver: lz4 FPI decompress: %w", err)
	}
	return out, nil
}

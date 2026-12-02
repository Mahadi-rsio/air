package pgcompress

import (
	"bytes"
	"encoding/binary"
	"testing"
)

func buildLZ4TestBlock(raw []byte) []byte {
	// Build a valid LZ4 block with literals, RLE (off=1), small overlap (off=3),
	// medium match (off=8), and large match (off=32).
	var out []byte
	// Sequence 1: 32-byte literal, then RLE match of 64 bytes at off=1
	lit1 := bytes.Repeat([]byte("A"), 32)
	// token: lit=15 (+17), match=15 (+45 -> 64)
	out = append(out, 0xFF, 17)
	out = append(out, lit1...)
	out = append(out, 1, 0) // off = 1
	out = append(out, 45)   // matchLen = 4 + 15 + 45 = 64

	// Sequence 2: 5-byte literal "XYZ12", then overlapping match of 21 bytes at off=3
	out = append(out, (5<<4)|15)
	out = append(out, "XYZ12"...)
	out = append(out, 3, 0) // off = 3
	out = append(out, 2)    // matchLen = 4 + 15 + 2 = 21

	// Sequence 3: 0 literals, non-overlapping match of 48 bytes at off=32
	out = append(out, 0x0F)
	out = append(out, 32, 0) // off = 32
	out = append(out, 29)    // matchLen = 4 + 15 + 29 = 48

	// Sequence 4: final literals (20 bytes)
	out = append(out, 0xF0, 5)
	out = append(out, bytes.Repeat([]byte("0123456789"), 2)...)
	return out
}

func buildPGLZTestBlock() ([]byte, int) {
	// Construct a PGLZ stream exercising literals, off=1 RLE, off=3 overlap,
	// off=16 wide copy, and extended match length (matchLen == 18 + ext).
	var src []byte
	// Ctrl 1: 8 literals "ABCDEFGH" (ctrl = 0x00)
	src = append(src, 0x00)
	src = append(src, "ABCDEFGH"...)
	// Ctrl 2: 8 literals "IJKLMNOP" (ctrl = 0x00)
	src = append(src, 0x00)
	src = append(src, "IJKLMNOP"...)
	// Ctrl 3: bit0=match(off=1, len=25 -> ext=7), bit1=match(off=3, len=10),
	//         bit2=match(off=16, len=40 -> ext=22), bit3=lit('Z'), rest=lits
	ctrl3 := byte(0b00000111)
	src = append(src, ctrl3)
	// bit0: off=1, rawLen=18 (15+3) + ext 7 = 25
	src = append(src, 0x0F, 0x01, 7)
	// bit1: off=3, len=10 -> b0 low nibble = 7
	src = append(src, 0x07, 0x03)
	// bit2: off=16, len=40 -> rawLen=18 + ext 22
	src = append(src, 0x0F, 0x10, 22)
	// bit3..7: 5 literals
	src = append(src, 'Z', '1', '2', '3', '4')

	rawLen := 8 + 8 + 25 + 10 + 40 + 5
	return src, rawLen
}

func TestLZ4DecompressMatchesGo(t *testing.T) {
	comp := buildLZ4TestBlock(nil)
	rawSize := 32 + 64 + 5 + 21 + 48 + 20

	dstGo := make([]byte, rawSize)
	nGo, errGo := decompressLZ4BlockGo(dstGo, comp)
	if errGo != nil || nGo != rawSize {
		t.Fatalf("Go reference failed: n=%d err=%v", nGo, errGo)
	}

	got, err := DecompressLZ4Block(comp, rawSize)
	if err != nil {
		t.Fatalf("DecompressLZ4Block failed: %v", err)
	}
	if !bytes.Equal(got, dstGo) {
		t.Fatalf("LZ4 mismatch:\n got=%x\nwant=%x", got, dstGo)
	}
}

func TestPGLZDecompressMatchesGo(t *testing.T) {
	comp, rawSize := buildPGLZTestBlock()

	dstGo := make([]byte, rawSize)
	nGo, errGo := decompressPGLZGo(dstGo, comp)
	if errGo != nil || nGo != rawSize {
		t.Fatalf("Go reference failed: n=%d err=%v", nGo, errGo)
	}

	got, err := DecompressPGLZ(comp, rawSize)
	if err != nil {
		t.Fatalf("DecompressPGLZ failed: %v", err)
	}
	if !bytes.Equal(got, dstGo) {
		t.Fatalf("PGLZ mismatch:\n got=%x\nwant=%x", got, dstGo)
	}
}

func TestCorruptInputsRejected(t *testing.T) {
	// LZ4 corrupt cases
	lz4Bad := [][]byte{
		{0xF0},                   // truncated lit len
		{0x50, 'a', 'b'},         // lit OOB
		{0x10, 'a', 0x01},        // truncated match offset
		{0x10, 'a', 0x00, 0x00},  // zero offset
		{0x10, 'a', 0x05, 0x00},  // offset > dstLen
		{0x1F, 'a', 0x01, 0x00},  // truncated match len
		{0x10, 'a', 0x01, 0x00},  // match exceeds rawSize (when rawSize=2)
	}
	for i, tc := range lz4Bad {
		if _, err := DecompressLZ4Block(tc, 2); err == nil {
			t.Errorf("lz4 bad case %d unexpectedly succeeded", i)
		}
	}

	// PGLZ corrupt cases
	pglzBad := [][]byte{
		{0x01, 0x00},             // truncated backreference
		{0x01, 0x00, 0x00},       // zero offset
		{0x01, 0x00, 0x05},       // offset > dstLen
		{0x02, 'A', 0x0F, 0x01},  // truncated extended length
	}
	for i, tc := range pglzBad {
		if _, err := DecompressPGLZ(tc, 16); err == nil {
			t.Errorf("pglz bad case %d unexpectedly succeeded", i)
		}
	}
}

func make8KBLZ4Page() []byte {
	// Simulate an 8192-byte PostgreSQL page compressed with LZ4 (mix of literals, RLE, and 32B-offset matches).
	var src []byte
	written := 0
	// Initial 64-byte literal header + 4-byte match at off=16
	src = append(src, 0xF0, 64-15)
	for i := 0; i < 64; i++ {
		src = append(src, byte(i+1))
	}
	src = append(src, 16, 0) // matchLen = 4, off = 16
	written += 68
	// Emit repeated 32-byte matches + 8-byte literals until 8192 bytes
	for written < 8192-64 {
		// 8-byte literal + 40-byte match at off=48
		src = append(src, (8<<4)|15)
		var lit [8]byte
		binary.LittleEndian.PutUint64(lit[:], uint64(written))
		src = append(src, lit[:]...)
		src = append(src, 48, 0)
		src = append(src, 40-19) // 21
		written += 48
	}
	rem := 8192 - written
	if rem >= 15 {
		src = append(src, 0xF0, byte(rem-15))
	} else {
		src = append(src, byte(rem<<4))
	}
	src = append(src, make([]byte, rem)...)
	return src
}

func make8KBPGLZPage() []byte {
	// Simulate an 8192-byte PostgreSQL page compressed with PGLZ.
	var src []byte
	// 16 literal bytes
	src = append(src, 0x00)
	src = append(src, bytes.Repeat([]byte("PG17DATA"), 1)...)
	src = append(src, 0x00)
	src = append(src, bytes.Repeat([]byte("HEAPROW!"), 1)...)
	written := 16
	for written < 8192 {
		// 8 backreferences per control byte (ctrl=0xFF), each copying 64 bytes from off=16
		src = append(src, 0xFF)
		for b := 0; b < 8 && written < 8192; b++ {
			src = append(src, 0x0F, 16, 64-18)
			written += 64
		}
	}
	return src
}

func BenchmarkLZ4Decompress8KB(b *testing.B) {
	comp := make8KBLZ4Page()
	dst := make([]byte, 8192)
	b.Run("Go", func(b *testing.B) {
		b.SetBytes(8192)
		for i := 0; i < b.N; i++ {
			n, err := decompressLZ4BlockGo(dst, comp)
			if err != nil || n != 8192 {
				b.Fatalf("n=%d err=%v", n, err)
			}
		}
	})
	b.Run("ASM", func(b *testing.B) {
		b.SetBytes(8192)
		for i := 0; i < b.N; i++ {
			n, err := DecompressLZ4BlockInto(dst, comp)
			if err != nil || n != 8192 {
				b.Fatalf("n=%d err=%v", n, err)
			}
		}
	})
}

func BenchmarkPGLZDecompress8KB(b *testing.B) {
	comp := make8KBPGLZPage()
	dst := make([]byte, 8192)
	b.Run("Go", func(b *testing.B) {
		b.SetBytes(8192)
		for i := 0; i < b.N; i++ {
			n, err := decompressPGLZGo(dst, comp)
			if err != nil || n != 8192 {
				b.Fatalf("n=%d err=%v", n, err)
			}
		}
	})
	b.Run("ASM", func(b *testing.B) {
		b.SetBytes(8192)
		for i := 0; i < b.N; i++ {
			n, err := DecompressPGLZInto(dst, comp)
			if err != nil || n != 8192 {
				b.Fatalf("n=%d err=%v", n, err)
			}
		}
	})
}

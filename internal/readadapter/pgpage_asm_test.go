package readadapter

import (
	"encoding/binary"
	"testing"
)

func TestIsZeroPageAVX2EdgeCases(t *testing.T) {
	// Empty and all-zero 8KiB page
	if !IsZeroPage(nil) {
		t.Fatal("expected nil page to be zero")
	}
	zero := make([]byte, PGPageSize)
	if !IsZeroPage(zero) {
		t.Fatal("expected all-zero 8KiB page to return true")
	}
	// Non-zero byte at every interesting boundary (0, 31, 32, 127, 128, 4096, 8190, 8191)
	positions := []int{0, 1, 7, 8, 15, 31, 32, 63, 95, 127, 128, 255, 4096, 8184, 8190, 8191}
	for _, pos := range positions {
		zero[pos] = 1
		if IsZeroPage(zero) {
			t.Fatalf("expected non-zero page with byte at %d to return false", pos)
		}
		zero[pos] = 0
	}
	// Non-multiple-of-128 slice lengths
	for _, n := range []int{1, 7, 8, 15, 31, 32, 33, 127, 128, 129, 200} {
		b := make([]byte, n)
		if !IsZeroPage(b) {
			t.Fatalf("len=%d all zero returned false", n)
		}
		b[n-1] = 0x80
		if IsZeroPage(b) {
			t.Fatalf("len=%d last byte non-zero returned true", n)
		}
	}
}

func TestContainsUint32AVX2EdgeCases(t *testing.T) {
	for _, n := range []int{0, 1, 7, 8, 9, 15, 16, 17, 64, 131} {
		xs := make([]uint32, n)
		for i := range xs {
			xs[i] = uint32(1000 + i*3)
		}
		if containsUint32Fast(xs, 999999) {
			t.Fatalf("n=%d unexpectedly found absent target", n)
		}
		if n > 0 {
			for _, idx := range []int{0, n / 2, n - 1} {
				if !containsUint32Fast(xs, xs[idx]) {
					t.Fatalf("n=%d failed to find xs[%d]=%d", n, idx, xs[idx])
				}
			}
		}
	}
}

func TestParseLinePointersAMD64MatchesReference(t *testing.T) {
	page := make([]byte, PGPageSize)
	const count = 123
	hdr := PageHeader{
		Lower:           uint16(PGPageHeaderSize + count*4),
		Upper:           4096,
		Special:         PGPageSize,
		PageSizeVersion: PGExpectedPageSizeVer,
	}
	for i := 0; i < count; i++ {
		off := uint32((4096 + i*16) & 0x7FFF)
		flags := uint32(i % 4)
		length := uint32((24 + i*3) & 0x7FFF)
		raw := off | (flags << 15) | (length << 17)
		binary.LittleEndian.PutUint32(page[PGPageHeaderSize+i*4:], raw)
	}
	got := ParseLinePointers(page, hdr)
	if len(got) != count {
		t.Fatalf("len(got)=%d want=%d", len(got), count)
	}
	for i := 0; i < count; i++ {
		wantOff := uint16((4096 + i*16) & 0x7FFF)
		wantFlags := uint16(i % 4)
		wantLen := uint16((24 + i*3) & 0x7FFF)
		if got[i].Offset != wantOff || got[i].Flags != wantFlags || got[i].Length != wantLen {
			t.Fatalf("item %d: got=%+v want={Offset:%d Flags:%d Length:%d}", i, got[i], wantOff, wantFlags, wantLen)
		}
	}
}

func BenchmarkIsZeroPage8KB(b *testing.B) {
	zero := make([]byte, PGPageSize)
	b.Run("Go", func(b *testing.B) {
		b.SetBytes(PGPageSize)
		for i := 0; i < b.N; i++ {
			if !isZeroPageGo(zero) {
				b.Fatal("unexpected")
			}
		}
	})
	b.Run("AVX2", func(b *testing.B) {
		b.SetBytes(PGPageSize)
		for i := 0; i < b.N; i++ {
			if !IsZeroPage(zero) {
				b.Fatal("unexpected")
			}
		}
	})
}

func BenchmarkContainsUint32_64XIPs(b *testing.B) {
	xs := make([]uint32, 64)
	for i := range xs {
		xs[i] = uint32(100 + i)
	}
	target := uint32(9999) // worst case: full scan
	b.Run("Go", func(b *testing.B) {
		for i := 0; i < b.N; i++ {
			found := false
			for _, v := range xs {
				if v == target {
					found = true
					break
				}
			}
			if found {
				b.Fatal("unexpected")
			}
		}
	})
	b.Run("AVX2", func(b *testing.B) {
		for i := 0; i < b.N; i++ {
			if containsUint32Fast(xs, target) {
				b.Fatal("unexpected")
			}
		}
	})
}

func BenchmarkParseLinePointers_128Items(b *testing.B) {
	page := make([]byte, PGPageSize)
	const count = 128
	hdr := PageHeader{Lower: uint16(PGPageHeaderSize + count*4), Upper: 4096, Special: PGPageSize}
	for i := 0; i < count; i++ {
		raw := uint32(4096+i*16) | (1 << 15) | (64 << 17)
		binary.LittleEndian.PutUint32(page[PGPageHeaderSize+i*4:], raw)
	}
	dst := make([]LinePointer, 0, count)
	b.Run("Go", func(b *testing.B) {
		for i := 0; i < b.N; i++ {
			out := dst[:0]
			for j := 0; j < count; j++ {
				raw := binary.LittleEndian.Uint32(page[PGPageHeaderSize+j*4 : PGPageHeaderSize+(j+1)*4])
				out = append(out, LinePointer{
					Offset: uint16(raw & 0x7FFF),
					Flags:  uint16((raw >> 15) & 0x0003),
					Length: uint16((raw >> 17) & 0x7FFF),
				})
			}
			dst = out
		}
	})
	b.Run("ASM", func(b *testing.B) {
		for i := 0; i < b.N; i++ {
			dst = ParseLinePointersInto(page, hdr, dst)
		}
	})
}

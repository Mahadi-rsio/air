package pageserver_test

import (
	"encoding/binary"
	"testing"

	"github.com/Mahadi-rsio/air/internal/pageserver"
)

func maxAlign8(n int) int {
	return (n + 7) &^ 7
}

func buildEndLSNTestWALRecord(totLen int, rmid uint8, info uint8) []byte {
	if totLen < pageserver.SizeOfXLogRecord {
		panic("totLen must be >= SizeOfXLogRecord")
	}
	raw := make([]byte, totLen)
	binary.LittleEndian.PutUint32(raw[0:4], uint32(totLen))
	raw[16] = info
	raw[17] = rmid
	if totLen > pageserver.SizeOfXLogRecord {
		mainLen := totLen - pageserver.SizeOfXLogRecord - 2
		if mainLen >= 0 && mainLen <= 255 {
			raw[pageserver.SizeOfXLogRecord] = pageserver.XLRBlockIDDataShort
			raw[pageserver.SizeOfXLogRecord+1] = uint8(mainLen)
		} else {
			mainLen = totLen - pageserver.SizeOfXLogRecord - 5
			raw[pageserver.SizeOfXLogRecord] = pageserver.XLRBlockIDDataLong
			binary.LittleEndian.PutUint32(raw[pageserver.SizeOfXLogRecord+1:pageserver.SizeOfXLogRecord+5], uint32(mainLen))
		}
	}
	return raw
}

func buildEndLSNTestWALPage(pageAddr uint64, info uint16, remLen uint32) []byte {
	page := make([]byte, pageserver.XLogPageSize)
	binary.LittleEndian.PutUint16(page[0:2], pageserver.XLogPageMagic)
	binary.LittleEndian.PutUint16(page[2:4], info)
	binary.LittleEndian.PutUint64(page[8:16], pageAddr)
	binary.LittleEndian.PutUint32(page[16:20], remLen)
	return page
}

func TestWALParserEndLSN_UnalignedRecord(t *testing.T) {
	// 26-byte record (totLen % 8 == 2): PostgreSQL advances LSN by maxAlign8(26) == 32.
	recBytes := buildEndLSNTestWALRecord(26, pageserver.RmXactID, pageserver.XLogXactCommit)
	startLSN := uint64(0x01B2C350)
	wantEnd := startLSN + 32

	rec, err := pageserver.DecodeWALRecord(startLSN, recBytes)
	if err != nil {
		t.Fatalf("DecodeWALRecord: %v", err)
	}
	if rec.EndLSN != wantEnd {
		t.Fatalf("DecodeWALRecord EndLSN = %#x, want %#x", rec.EndLSN, wantEnd)
	}

	pageAddr := uint64(0x01B2C000)
	page := buildEndLSNTestWALPage(pageAddr, 0, 0)
	copy(page[pageserver.SizeOfShortPHD:], recBytes)
	wantPageEnd := pageAddr + uint64(pageserver.SizeOfShortPHD) + 32

	recs, err := pageserver.ParseWALPages(page)
	if err != nil {
		t.Fatalf("ParseWALPages: %v", err)
	}
	if len(recs) != 1 || recs[0].EndLSN != wantPageEnd {
		t.Fatalf("ParseWALPages got %d recs, EndLSN=%#x, want %#x", len(recs), recs[0].EndLSN, wantPageEnd)
	}

	var sp pageserver.WALStreamParser
	srecs, err := sp.Push(page[:pageserver.SizeOfShortPHD+32])
	if err != nil {
		t.Fatalf("WALStreamParser.Push: %v", err)
	}
	if len(srecs) != 1 || srecs[0].EndLSN != wantPageEnd {
		t.Fatalf("WALStreamParser.Push got %d recs, EndLSN=%#x, want %#x", len(srecs), srecs[0].EndLSN, wantPageEnd)
	}
}

func TestWALParserEndLSN_ExactPageAndSegmentBoundary(t *testing.T) {
	// Fill an entire WAL page from SizeOfShortPHD to XLogPageSize with a single record.
	fillLen := pageserver.XLogPageSize - pageserver.SizeOfShortPHD
	recBytes := buildEndLSNTestWALRecord(fillLen-3, pageserver.RmXactID, pageserver.XLogXactCommit) // maxAlign8(fillLen-3) == fillLen

	// Case 1: regular page boundary -> nextPage + SizeOfShortPHD.
	pageAddr := uint64(0x01002000)
	page := buildEndLSNTestWALPage(pageAddr, 0, 0)
	copy(page[pageserver.SizeOfShortPHD:], recBytes)
	wantRegular := pageAddr + uint64(pageserver.XLogPageSize) + uint64(pageserver.SizeOfShortPHD)

	recs, err := pageserver.ParseWALPages(page)
	if err != nil {
		t.Fatalf("ParseWALPages(regular): %v", err)
	}
	if len(recs) != 1 || recs[0].EndLSN != wantRegular {
		t.Fatalf("regular boundary EndLSN = %#x, want %#x", recs[0].EndLSN, wantRegular)
	}

	var sp pageserver.WALStreamParser
	srecs, err := sp.Push(page)
	if err != nil {
		t.Fatalf("WALStreamParser.Push(regular): %v", err)
	}
	if len(srecs) != 1 || srecs[0].EndLSN != wantRegular {
		t.Fatalf("stream regular boundary EndLSN = %#x, want %#x", srecs[0].EndLSN, wantRegular)
	}

	// Case 2: segment boundary (last page of 16 MiB segment) -> nextPage + SizeOfLongPHD.
	segLastPage := pageserver.XLogSegSize - uint64(pageserver.XLogPageSize)
	segPage := buildEndLSNTestWALPage(segLastPage, 0, 0)
	copy(segPage[pageserver.SizeOfShortPHD:], recBytes)
	wantSeg := pageserver.XLogSegSize + uint64(pageserver.SizeOfLongPHD)

	recs, err = pageserver.ParseWALPages(segPage)
	if err != nil {
		t.Fatalf("ParseWALPages(segment): %v", err)
	}
	if len(recs) != 1 || recs[0].EndLSN != wantSeg {
		t.Fatalf("segment boundary EndLSN = %#x, want %#x", recs[0].EndLSN, wantSeg)
	}
}

func TestWALParserEndLSN_ContinuationRecord(t *testing.T) {
	// Place a record near the end of page 1 so 100 bytes spill into page 2 (unaligned tail).
	page1Addr := uint64(0x01002000)
	page2Addr := page1Addr + uint64(pageserver.XLogPageSize)

	// Pad page 1 with a filler record leaving 64 bytes at the end of page 1.
	fillerLen := pageserver.XLogPageSize - pageserver.SizeOfShortPHD - 64
	filler := buildEndLSNTestWALRecord(fillerLen, pageserver.RmXactID, pageserver.XLogXactCommit)

	// Continuation record: 64 bytes on page 1 + 37 bytes on page 2 = 101 bytes total.
	tailLen := 37
	contRec := buildEndLSNTestWALRecord(64+tailLen, pageserver.RmXactID, pageserver.XLogXactCommit)

	p1 := buildEndLSNTestWALPage(page1Addr, 0, 0)
	copy(p1[pageserver.SizeOfShortPHD:], filler)
	copy(p1[pageserver.XLogPageSize-64:], contRec[:64])

	p2 := buildEndLSNTestWALPage(page2Addr, pageserver.XLPFirstIsContRecord, uint32(tailLen))
	copy(p2[pageserver.SizeOfShortPHD:], contRec[64:])

	wantContEnd := page2Addr + uint64(pageserver.SizeOfShortPHD) + uint64(maxAlign8(tailLen))

	combined := append(append([]byte(nil), p1...), p2...)
	recs, err := pageserver.ParseWALPages(combined)
	if err != nil {
		t.Fatalf("ParseWALPages(cont): %v", err)
	}
	if len(recs) != 2 {
		t.Fatalf("ParseWALPages(cont) got %d recs, want 2", len(recs))
	}
	if recs[1].EndLSN != wantContEnd {
		t.Fatalf("ParseWALPages continuation EndLSN = %#x, want %#x", recs[1].EndLSN, wantContEnd)
	}

	var sp pageserver.WALStreamParser
	s1, err := sp.Push(p1)
	if err != nil {
		t.Fatalf("WALStreamParser.Push(p1): %v", err)
	}
	if len(s1) != 1 {
		t.Fatalf("expected 1 record from p1, got %d", len(s1))
	}
	// Deliver page 2 up to aligned end of continuation tail.
	s2, err := sp.Push(p2[:pageserver.SizeOfShortPHD+maxAlign8(tailLen)])
	if err != nil {
		t.Fatalf("WALStreamParser.Push(p2): %v", err)
	}
	if len(s2) != 1 || s2[0].EndLSN != wantContEnd {
		t.Fatalf("WALStreamParser continuation EndLSN = %#x, want %#x", s2[0].EndLSN, wantContEnd)
	}
}

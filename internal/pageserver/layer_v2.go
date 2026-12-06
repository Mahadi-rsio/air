package pageserver

import (
	"bufio"
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/binary"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"sort"
	"sync"

	"github.com/Mahadi-rsio/air/internal/crypto"
	"github.com/klauspost/compress/zstd"
)

const (
	LayerVersionV2 uint16 = 2

	LayerCodecNone  uint8 = 0
	LayerCodecZstd  uint8 = 1
	LayerCodecCAWAL uint8 = 2

	v2TargetChunkRawBytes = 64 * 1024
	v2MaxRecordsPerChunk  = 64
	v2ChunkDirEntrySize   = 20
	v2WALMetaSize         = 20
	v2IndexHeaderSize     = 8
	v2IndexEntrySize      = 44
	maxV2DecompressedSize = 256 * 1024 * 1024
	maxV2WALTableSize     = 1024 * 1024 * 1024
)

var (
	v2ZstdOnce sync.Once
	v2ZstdEnc  *zstd.Encoder
	v2ZstdDec  *zstd.Decoder
	v2ZstdErr  error

	v2RawChunkPool = sync.Pool{
		New: func() any {
			b := make([]byte, 0, v2TargetChunkRawBytes+PageSize*2)
			return &b
		},
	}
	v2CompChunkPool = sync.Pool{
		New: func() any {
			b := make([]byte, 0, v2TargetChunkRawBytes+PageSize*2)
			return &b
		},
	}
)

func getV2Zstd() (*zstd.Encoder, *zstd.Decoder, error) {
	v2ZstdOnce.Do(func() {
		v2ZstdEnc, v2ZstdErr = zstd.NewWriter(nil,
			zstd.WithEncoderLevel(zstd.SpeedDefault),
			zstd.WithWindowSize(64*1024),
		)
		if v2ZstdErr != nil {
			return
		}
		v2ZstdDec, v2ZstdErr = zstd.NewReader(nil)
	})
	return v2ZstdEnc, v2ZstdDec, v2ZstdErr
}

func compressV2Payload(raw []byte, forceNone bool) ([]byte, uint8, error) {
	if forceNone || len(raw) < 32 {
		return raw, LayerCodecNone, nil
	}
	enc, _, err := getV2Zstd()
	if err != nil {
		return nil, 0, err
	}
	comp := enc.EncodeAll(raw, make([]byte, 0, len(raw)/2+64))
	if len(comp) >= len(raw) {
		// Preserve original uncompressed data when compression is ineffective.
		return raw, LayerCodecNone, nil
	}
	return comp, LayerCodecZstd, nil
}

func compressV2PayloadInto(raw []byte, dst []byte, forceNone bool) ([]byte, uint8, error) {
	if forceNone || len(raw) < 32 {
		return raw, LayerCodecNone, nil
	}
	enc, _, err := getV2Zstd()
	if err != nil {
		return nil, 0, err
	}
	comp := enc.EncodeAll(raw, dst[:0])
	if len(comp) >= len(raw) {
		return raw, LayerCodecNone, nil
	}
	return comp, LayerCodecZstd, nil
}

func decompressV2Payload(data []byte, codec uint8, rawLen uint32) ([]byte, error) {
	return decompressV2PayloadMax(data, codec, rawLen, maxV2DecompressedSize)
}

func decompressV2PayloadMax(data []byte, codec uint8, rawLen uint32, maxAllowed uint64) ([]byte, error) {
	if uint64(rawLen) > maxAllowed {
		return nil, fmt.Errorf("pageserver: v2 rawLen %d exceeds max %d", rawLen, maxAllowed)
	}
	switch codec {
	case LayerCodecNone:
		if uint32(len(data)) != rawLen {
			return nil, fmt.Errorf("pageserver: v2 raw length mismatch got=%d want=%d", len(data), rawLen)
		}
		return data, nil
	case LayerCodecZstd:
		_, dec, err := getV2Zstd()
		if err != nil {
			return nil, err
		}
		hint := int(rawLen)
		if hint > 1<<20 {
			hint = 1 << 20
		}
		out, err := dec.DecodeAll(data, make([]byte, 0, hint))
		if err != nil {
			return nil, fmt.Errorf("pageserver: v2 zstd decode: %w", err)
		}
		if uint32(len(out)) != rawLen {
			return nil, fmt.Errorf("pageserver: v2 zstd length mismatch got=%d want=%d", len(out), rawLen)
		}
		return out, nil
	default:
		return nil, fmt.Errorf("pageserver: unsupported v2 codec %d", codec)
	}
}

type v2ChunkMeta struct {
	Offset    uint64
	CipherLen uint32
	RawLen    uint32
	Codec     uint8
}

type v2WALTableMeta struct {
	Offset    uint64
	CipherLen uint32
	RawLen    uint32
	Codec     uint8
}

type v2EncodeResult struct {
	FileSize        int64
	SHA256Hex       string
	StartKey        Key
	EndKey          Key
	CAWALBlobHashes []string
}

type v2EncodeOptions struct {
	DisableCompression   bool
	CAWAL                *CAWALStore
	CAWALInlineThreshold int
	Ctx                  context.Context
}

func v2ChunkAAD(aadKey string, chunkIdx int, codec uint8, rawLen uint32) string {
	return fmt.Sprintf("%s#v2c%d|codec=%d|raw=%d", aadKey, chunkIdx, codec, rawLen)
}

func v2WALTableAAD(aadKey string, codec uint8, rawLen uint32) string {
	return fmt.Sprintf("%s#v2wal|codec=%d|raw=%d", aadKey, codec, rawLen)
}

func v2IndexAAD(aadKey string, codec uint8, rawLen uint32) string {
	return fmt.Sprintf("%s#v2idx|codec=%d|raw=%d", aadKey, codec, rawLen)
}

// EncodeLayerV2Bytes encodes sorted records into Layer Format V2 in memory (primarily for tests/benchmarks).
func EncodeLayerV2Bytes(tenantID string, epoch int64, aadKey string, kind LayerKind, endLSN uint64, recs []LayerRecord, kms *crypto.EnvelopeKMS) ([]byte, error) {
	var buf bytes.Buffer
	if _, err := EncodeLayerV2ToWriter(&buf, tenantID, epoch, aadKey, kind, endLSN, recs, kms, v2EncodeOptions{}); err != nil {
		return nil, err
	}
	return buf.Bytes(), nil
}

// EncodeLayerV2ToWriter streams sorted LayerRecords into Layer Format V2 directly to w
type v2PendingRec struct {
	rec          LayerRecord
	walIDPlusOne uint32
}

// v2StreamWriter encodes already-sorted LayerRecords into Layer Format V2 incrementally
// with bounded chunk buffers (~64 KiB) and single-pass incremental SHA-256 calculation.
type v2StreamWriter struct {
	tenantID      string
	epoch         int64
	aadKey        string
	kind          LayerKind
	endLSN        uint64
	kms           *crypto.EnvelopeKMS
	opts          v2EncodeOptions
	encrypted     bool
	hasher        interface{ Sum([]byte) []byte }
	bw            *bufio.Writer
	offset        uint64
	walTable      [][]byte
	walBuckets    map[[32]byte][]uint32
	chunks        []v2ChunkMeta
	index         []LayerIndexEntry
	chunkBuf      []v2PendingRec
	chunkRawBytes int
	hasKeys       bool
	startKey      Key
	endKey        Key
}

func newV2StreamWriter(w io.Writer, tenantID string, epoch int64, aadKey string, kind LayerKind, endLSN uint64, kms *crypto.EnvelopeKMS, opts v2EncodeOptions) *v2StreamWriter {
	h := sha256.New()
	return &v2StreamWriter{
		tenantID:   tenantID,
		epoch:      epoch,
		aadKey:     aadKey,
		kind:       kind,
		endLSN:     endLSN,
		kms:        kms,
		opts:       opts,
		encrypted:  kms != nil,
		hasher:     h,
		bw:         bufio.NewWriterSize(io.MultiWriter(w, h), 64*1024),
		walBuckets: make(map[[32]byte][]uint32),
		chunkBuf:   make([]v2PendingRec, 0, v2MaxRecordsPerChunk),
	}
}

func (sw *v2StreamWriter) internWAL(wal []byte) uint32 {
	if len(wal) == 0 {
		return 0
	}
	sum := sha256.Sum256(wal)
	for _, idx := range sw.walBuckets[sum] {
		if bytes.Equal(sw.walTable[idx], wal) {
			return idx + 1
		}
	}
	idx := uint32(len(sw.walTable))
	sw.walTable = append(sw.walTable, wal)
	sw.walBuckets[sum] = append(sw.walBuckets[sum], idx)
	return idx + 1
}

func (sw *v2StreamWriter) flushChunk() error {
	if len(sw.chunkBuf) == 0 {
		return nil
	}
	chunkIdx := len(sw.chunks)
	headerSize := 4 + len(sw.chunkBuf)*4
	totalRaw := headerSize
	for _, pr := range sw.chunkBuf {
		totalRaw += 12 + len(pr.rec.Delta.PageImage)
	}
	rawPtr := v2RawChunkPool.Get().(*[]byte)
	if cap(*rawPtr) < totalRaw {
		*rawPtr = make([]byte, totalRaw)
	}
	rawChunk := (*rawPtr)[:totalRaw]
	defer func() {
		if cap(*rawPtr) <= 512*1024 {
			v2RawChunkPool.Put(rawPtr)
		}
	}()

	binary.LittleEndian.PutUint32(rawChunk[0:4], uint32(len(sw.chunkBuf)))

	pos := headerSize
	for i, pr := range sw.chunkBuf {
		binary.LittleEndian.PutUint32(rawChunk[4+i*4:8+i*4], uint32(pos))
		binary.LittleEndian.PutUint32(rawChunk[pos:pos+4], pr.rec.Delta.RelSize)
		pLen := len(pr.rec.Delta.PageImage)
		binary.LittleEndian.PutUint32(rawChunk[pos+4:pos+8], uint32(pLen))
		copy(rawChunk[pos+8:pos+8+pLen], pr.rec.Delta.PageImage)
		binary.LittleEndian.PutUint32(rawChunk[pos+8+pLen:pos+12+pLen], pr.walIDPlusOne)
		pos += 12 + pLen

		sw.index = append(sw.index, LayerIndexEntry{
			Key:    pr.rec.Key,
			LSN:    pr.rec.Delta.LSN,
			Offset: uint64(chunkIdx),
			Length: uint32(i),
			Flags:  pr.rec.Delta.Flags,
		})
	}

	compPtr := v2CompChunkPool.Get().(*[]byte)
	if cap(*compPtr) < totalRaw {
		*compPtr = make([]byte, 0, totalRaw)
	}
	defer func() {
		if cap(*compPtr) <= 512*1024 {
			v2CompChunkPool.Put(compPtr)
		}
	}()

	payload, codec, err := compressV2PayloadInto(rawChunk, *compPtr, sw.opts.DisableCompression)
	if err != nil {
		return err
	}
	rawLen := uint32(len(rawChunk))
	if sw.encrypted {
		payload, err = sw.kms.EncryptObject(sw.tenantID, sw.epoch, v2ChunkAAD(sw.aadKey, chunkIdx, codec, rawLen), payload)
		if err != nil {
			return err
		}
	}

	if _, err := sw.bw.Write(payload); err != nil {
		return err
	}
	sw.chunks = append(sw.chunks, v2ChunkMeta{
		Offset:    sw.offset,
		CipherLen: uint32(len(payload)),
		RawLen:    rawLen,
		Codec:     codec,
	})
	sw.offset += uint64(len(payload))
	sw.chunkBuf = sw.chunkBuf[:0]
	sw.chunkRawBytes = 0
	return nil
}

// Add appends a record (must be called in non-decreasing (Key, LSN) order).
func (sw *v2StreamWriter) Add(rec LayerRecord) error {
	if !sw.hasKeys {
		sw.startKey = rec.Key
		sw.hasKeys = true
	}
	sw.endKey = rec.Key

	walID := sw.internWAL(rec.Delta.WALRecord)
	sw.chunkBuf = append(sw.chunkBuf, v2PendingRec{rec: rec, walIDPlusOne: walID})
	sw.chunkRawBytes += 12 + len(rec.Delta.PageImage)
	if sw.chunkRawBytes >= v2TargetChunkRawBytes || len(sw.chunkBuf) >= v2MaxRecordsPerChunk {
		return sw.flushChunk()
	}
	return nil
}

func (sw *v2StreamWriter) Finish() (v2EncodeResult, error) {
	var res v2EncodeResult
	if sw.hasKeys {
		res.StartKey = sw.startKey
		res.EndKey = sw.endKey
	}
	if err := sw.flushChunk(); err != nil {
		return res, err
	}

	var walMeta v2WALTableMeta
	if len(sw.walTable) > 0 {
		walRawSize := 4
		for _, wBytes := range sw.walTable {
			walRawSize += 4 + len(wBytes)
		}
		walRaw := make([]byte, walRawSize)
		binary.LittleEndian.PutUint32(walRaw[0:4], uint32(len(sw.walTable)))
		pos := 4
		for _, wBytes := range sw.walTable {
			binary.LittleEndian.PutUint32(walRaw[pos:pos+4], uint32(len(wBytes)))
			copy(walRaw[pos+4:pos+4+len(wBytes)], wBytes)
			pos += 4 + len(wBytes)
		}
		walRawLen := uint32(len(walRaw))
		var walPayload []byte
		var walCodec uint8
		useExternalCAWAL := false
		if sw.opts.CAWAL != nil && !sw.encrypted {
			threshold := sw.opts.CAWALInlineThreshold
			if threshold <= 0 {
				threshold = sw.opts.CAWAL.InlineThreshold()
			}
			if len(walRaw) >= threshold {
				useExternalCAWAL = true
				sw.opts.CAWAL.RecordExternalSelection()
			} else {
				sw.opts.CAWAL.RecordInlineSelection()
			}
		}
		if useExternalCAWAL {
			cctx := sw.opts.Ctx
			if cctx == nil {
				cctx = context.Background()
			}
			putRes, pErr := sw.opts.CAWAL.PutBlobIfAbsent(cctx, walRaw)
			if pErr != nil {
				return res, pErr
			}
			sw.opts.CAWAL.Pin(putRes.Hash)
			rawHash, hErr := hex.DecodeString(putRes.Hash)
			if hErr != nil {
				sw.opts.CAWAL.Unpin(putRes.Hash)
				return res, hErr
			}
			walPayload = rawHash
			walCodec = LayerCodecCAWAL
			res.CAWALBlobHashes = []string{putRes.Hash}
		} else {
			var cErr error
			walPayload, walCodec, cErr = compressV2Payload(walRaw, sw.opts.DisableCompression)
			if cErr != nil {
				return res, cErr
			}
			if sw.encrypted {
				walPayload, cErr = sw.kms.EncryptObject(sw.tenantID, sw.epoch, v2WALTableAAD(sw.aadKey, walCodec, walRawLen), walPayload)
				if cErr != nil {
					return res, cErr
				}
			}
		}
		if _, err := sw.bw.Write(walPayload); err != nil {
			return res, err
		}
		walMeta = v2WALTableMeta{
			Offset:    sw.offset,
			CipherLen: uint32(len(walPayload)),
			RawLen:    walRawLen,
			Codec:     walCodec,
		}
		sw.offset += uint64(len(walPayload))
	}

	idxRawSize := 4 + len(sw.chunks)*v2ChunkDirEntrySize + v2WALMetaSize + len(sw.index)*v2IndexEntrySize
	idxRaw := make([]byte, idxRawSize)
	binary.LittleEndian.PutUint32(idxRaw[0:4], uint32(len(sw.chunks)))
	pos := 4
	for _, cm := range sw.chunks {
		binary.LittleEndian.PutUint64(idxRaw[pos:pos+8], cm.Offset)
		binary.LittleEndian.PutUint32(idxRaw[pos+8:pos+12], cm.CipherLen)
		binary.LittleEndian.PutUint32(idxRaw[pos+12:pos+16], cm.RawLen)
		idxRaw[pos+16] = cm.Codec
		pos += v2ChunkDirEntrySize
	}
	binary.LittleEndian.PutUint64(idxRaw[pos:pos+8], walMeta.Offset)
	binary.LittleEndian.PutUint32(idxRaw[pos+8:pos+12], walMeta.CipherLen)
	binary.LittleEndian.PutUint32(idxRaw[pos+12:pos+16], walMeta.RawLen)
	idxRaw[pos+16] = walMeta.Codec
	pos += v2WALMetaSize

	for _, e := range sw.index {
		e.Key.Encode(idxRaw[pos : pos+24])
		binary.LittleEndian.PutUint64(idxRaw[pos+24:pos+32], e.LSN)
		binary.LittleEndian.PutUint32(idxRaw[pos+32:pos+36], uint32(e.Offset))
		binary.LittleEndian.PutUint32(idxRaw[pos+36:pos+40], e.Length)
		binary.LittleEndian.PutUint32(idxRaw[pos+40:pos+44], e.Flags)
		pos += v2IndexEntrySize
	}

	idxPayload, idxCodec, err := compressV2Payload(idxRaw, sw.opts.DisableCompression)
	if err != nil {
		return res, err
	}
	idxRawLen := uint32(len(idxRaw))
	if sw.encrypted {
		idxPayload, err = sw.kms.EncryptObject(sw.tenantID, sw.epoch, v2IndexAAD(sw.aadKey, idxCodec, idxRawLen), idxPayload)
		if err != nil {
			return res, err
		}
	}

	var idxHdr [v2IndexHeaderSize]byte
	idxHdr[0] = idxCodec
	binary.LittleEndian.PutUint32(idxHdr[4:8], idxRawLen)

	indexOff := sw.offset
	if _, err := sw.bw.Write(idxHdr[:]); err != nil {
		return res, err
	}
	if _, err := sw.bw.Write(idxPayload); err != nil {
		return res, err
	}
	indexTotalLen := uint32(v2IndexHeaderSize + len(idxPayload))
	sw.offset += uint64(indexTotalLen)

	var footer [LayerFooterSize]byte
	binary.LittleEndian.PutUint32(footer[0:4], LayerMagic)
	binary.LittleEndian.PutUint16(footer[4:6], LayerVersionV2)
	footer[6] = byte(sw.kind)
	if sw.encrypted {
		footer[7] = 1
	}
	binary.LittleEndian.PutUint64(footer[8:16], indexOff)
	binary.LittleEndian.PutUint32(footer[16:20], indexTotalLen)
	binary.LittleEndian.PutUint32(footer[20:24], uint32(len(sw.index)))
	binary.LittleEndian.PutUint64(footer[24:32], sw.endLSN)
	if _, err := sw.bw.Write(footer[:]); err != nil {
		return res, err
	}
	sw.offset += uint64(LayerFooterSize)

	if err := sw.bw.Flush(); err != nil {
		return res, err
	}
	res.FileSize = int64(sw.offset)
	res.SHA256Hex = hex.EncodeToString(sw.hasher.Sum(nil))
	return res, nil
}

// EncodeLayerV2ToWriter streams sorted LayerRecords into Layer Format V2 directly to w
// with bounded chunk buffers and single-pass incremental SHA-256 computation.
func EncodeLayerV2ToWriter(w io.Writer, tenantID string, epoch int64, aadKey string, kind LayerKind, endLSN uint64, recs []LayerRecord, kms *crypto.EnvelopeKMS, opts v2EncodeOptions) (v2EncodeResult, error) {
	sorted := true
	for i := 1; i < len(recs); i++ {
		if c := recs[i-1].Key.Compare(recs[i].Key); c > 0 || (c == 0 && recs[i-1].Delta.LSN > recs[i].Delta.LSN) {
			sorted = false
			break
		}
	}
	if !sorted {
		sort.Slice(recs, func(i, j int) bool {
			if c := recs[i].Key.Compare(recs[j].Key); c != 0 {
				return c < 0
			}
			return recs[i].Delta.LSN < recs[j].Delta.LSN
		})
	}
	sw := newV2StreamWriter(w, tenantID, epoch, aadKey, kind, endLSN, kms, opts)
	for _, rec := range recs {
		if err := sw.Add(rec); err != nil {
			return v2EncodeResult{}, err
		}
	}
	return sw.Finish()
}

type decodedV2Index struct {
	chunks   []v2ChunkMeta
	walTable v2WALTableMeta
	entries  []LayerIndexEntry
}

func decodeLayerV2Index(raw []byte, meta LayerMeta, count uint32, kms *crypto.EnvelopeKMS) (decodedV2Index, error) {
	var out decodedV2Index
	if len(raw) < v2IndexHeaderSize {
		return out, errors.New("pageserver: truncated v2 index header")
	}
	idxCodec := raw[0]
	idxRawLen := binary.LittleEndian.Uint32(raw[4:8])
	payload := raw[v2IndexHeaderSize:]

	if meta.Encrypted {
		if kms == nil {
			return out, errors.New("pageserver: encrypted v2 layer requires KMS")
		}
		var err error
		payload, err = kms.DecryptObject(meta.TenantID, meta.Epoch, v2IndexAAD(meta.aadKey(), idxCodec, idxRawLen), payload)
		if err != nil {
			return out, err
		}
	}

	data, err := decompressV2Payload(payload, idxCodec, idxRawLen)
	if err != nil {
		return out, err
	}
	if len(data) < 4+v2WALMetaSize {
		return out, errors.New("pageserver: truncated v2 index body")
	}

	chunkCount := uint64(binary.LittleEndian.Uint32(data[0:4]))
	expectedSize := 4 + chunkCount*v2ChunkDirEntrySize + v2WALMetaSize + uint64(count)*v2IndexEntrySize
	if uint64(len(data)) != expectedSize {
		return out, fmt.Errorf("pageserver: v2 index size mismatch got=%d want=%d", len(data), expectedSize)
	}

	chunks := make([]v2ChunkMeta, int(chunkCount))
	pos := 4
	for i := 0; i < int(chunkCount); i++ {
		chunks[i] = v2ChunkMeta{
			Offset:    binary.LittleEndian.Uint64(data[pos : pos+8]),
			CipherLen: binary.LittleEndian.Uint32(data[pos+8 : pos+12]),
			RawLen:    binary.LittleEndian.Uint32(data[pos+12 : pos+16]),
			Codec:     data[pos+16],
		}
		pos += v2ChunkDirEntrySize
	}

	walMeta := v2WALTableMeta{
		Offset:    binary.LittleEndian.Uint64(data[pos : pos+8]),
		CipherLen: binary.LittleEndian.Uint32(data[pos+8 : pos+12]),
		RawLen:    binary.LittleEndian.Uint32(data[pos+12 : pos+16]),
		Codec:     data[pos+16],
	}
	pos += v2WALMetaSize

	entries := make([]LayerIndexEntry, count)
	for i := 0; i < int(count); i++ {
		entries[i] = LayerIndexEntry{
			Key:    DecodeKey(data[pos : pos+24]),
			LSN:    binary.LittleEndian.Uint64(data[pos+24 : pos+32]),
			Offset: uint64(binary.LittleEndian.Uint32(data[pos+32 : pos+36])), // chunkIdx
			Length: binary.LittleEndian.Uint32(data[pos+36 : pos+40]),         // recInChunkIdx
			Flags:  binary.LittleEndian.Uint32(data[pos+40 : pos+44]),
		}
		pos += v2IndexEntrySize
	}

	out.chunks = chunks
	out.walTable = walMeta
	out.entries = entries
	return out, nil
}

func decodeV2WALTable(raw []byte, meta LayerMeta, wm v2WALTableMeta, kms *crypto.EnvelopeKMS) ([][]byte, error) {
	return decodeV2WALTableWithCAS(context.Background(), raw, meta, wm, kms, nil)
}

func decodeV2WALTableWithCAS(ctx context.Context, raw []byte, meta LayerMeta, wm v2WALTableMeta, kms *crypto.EnvelopeKMS, cawal *CAWALStore) ([][]byte, error) {
	if wm.CipherLen == 0 {
		return nil, nil
	}
	if uint64(wm.RawLen) > maxV2WALTableSize {
		return nil, fmt.Errorf("pageserver: v2 wal table rawLen %d exceeds max %d", wm.RawLen, maxV2WALTableSize)
	}
	payload := raw
	if meta.Encrypted {
		if kms == nil {
			return nil, errors.New("pageserver: encrypted v2 WAL table requires KMS")
		}
		var err error
		payload, err = kms.DecryptObject(meta.TenantID, meta.Epoch, v2WALTableAAD(meta.aadKey(), wm.Codec, wm.RawLen), payload)
		if err != nil {
			return nil, err
		}
	}

	var plain []byte
	switch wm.Codec {
	case LayerCodecNone:
		if uint32(len(payload)) != wm.RawLen {
			return nil, fmt.Errorf("pageserver: v2 raw length mismatch got=%d want=%d", len(payload), wm.RawLen)
		}
		plain = payload
	case LayerCodecZstd:
		var err error
		plain, err = decompressV2PayloadMax(payload, LayerCodecZstd, wm.RawLen, maxV2WALTableSize)
		if err != nil {
			return nil, err
		}
	case LayerCodecCAWAL:
		if cawal == nil {
			return nil, errors.New("pageserver: LayerCodecCAWAL requires CAWALStore")
		}
		if len(payload) != 32 {
			return nil, fmt.Errorf("pageserver: invalid CA-WAL hash length %d", len(payload))
		}
		hashHex := hex.EncodeToString(payload)
		var err error
		plain, err = cawal.GetBlobVerified(ctx, hashHex)
		if err != nil {
			return nil, err
		}
		if uint32(len(plain)) != wm.RawLen {
			return nil, fmt.Errorf("pageserver: v2 CA-WAL length mismatch got=%d want=%d", len(plain), wm.RawLen)
		}
	default:
		return nil, fmt.Errorf("pageserver: unsupported v2 codec %d", wm.Codec)
	}

	if len(plain) < 4 {
		return nil, errors.New("pageserver: truncated v2 WAL table")
	}
	count := uint64(binary.LittleEndian.Uint32(plain[0:4]))
	if count*4 > uint64(len(plain))-4 {
		return nil, fmt.Errorf("pageserver: malformed v2 WAL table count=%d len=%d", count, len(plain))
	}
	out := make([][]byte, int(count))
	pos := 4
	for i := 0; i < int(count); i++ {
		if pos+4 > len(plain) {
			return nil, errors.New("pageserver: truncated v2 WAL entry length")
		}
		n := int(binary.LittleEndian.Uint32(plain[pos : pos+4]))
		pos += 4
		if pos+n > len(plain) {
			return nil, errors.New("pageserver: truncated v2 WAL entry body")
		}
		if n > 0 {
			out[i] = plain[pos : pos+n : pos+n]
			pos += n
		}
	}
	if pos != len(plain) {
		return nil, fmt.Errorf("pageserver: v2 wal table length mismatch got=%d want=%d", pos, len(plain))
	}
	return out, nil
}

func decodeV2ChunkRaw(rawCipher []byte, meta LayerMeta, chunkIdx int, cm v2ChunkMeta, kms *crypto.EnvelopeKMS) ([]byte, error) {
	payload := rawCipher
	if meta.Encrypted {
		if kms == nil {
			return nil, errors.New("pageserver: encrypted v2 chunk requires KMS")
		}
		var err error
		payload, err = kms.DecryptObject(meta.TenantID, meta.Epoch, v2ChunkAAD(meta.aadKey(), chunkIdx, cm.Codec, cm.RawLen), payload)
		if err != nil {
			return nil, err
		}
	}
	return decompressV2Payload(payload, cm.Codec, cm.RawLen)
}

func extractV2RecordFromChunk(chunkRaw []byte, recIdx uint32, lsn, flags uint64) (WALDelta, uint32, error) {
	if len(chunkRaw) < 4 {
		return WALDelta{}, 0, errors.New("pageserver: truncated v2 chunk")
	}
	recCount := binary.LittleEndian.Uint32(chunkRaw[0:4])
	if recIdx >= recCount {
		return WALDelta{}, 0, fmt.Errorf("pageserver: v2 record index %d out of bounds (%d)", recIdx, recCount)
	}
	offPos := 4 + int(recIdx)*4
	if offPos+4 > len(chunkRaw) {
		return WALDelta{}, 0, errors.New("pageserver: truncated v2 chunk offset table")
	}
	pos := int(binary.LittleEndian.Uint32(chunkRaw[offPos : offPos+4]))
	if pos+12 > len(chunkRaw) {
		return WALDelta{}, 0, errors.New("pageserver: truncated v2 record header")
	}
	relSize := binary.LittleEndian.Uint32(chunkRaw[pos : pos+4])
	pLen := int(binary.LittleEndian.Uint32(chunkRaw[pos+4 : pos+8]))
	if pos+12+pLen > len(chunkRaw) {
		return WALDelta{}, 0, errors.New("pageserver: truncated v2 record page")
	}
	var page []byte
	if pLen > 0 {
		page = append([]byte(nil), chunkRaw[pos+8:pos+8+pLen]...)
	}
	walIDPlusOne := binary.LittleEndian.Uint32(chunkRaw[pos+8+pLen : pos+12+pLen])
	return WALDelta{
		LSN:       lsn,
		Flags:     uint32(flags),
		PageImage: page,
		RelSize:   relSize,
	}, walIDPlusOne, nil
}

func (s *LayerStore) loadV2WALTable(ctx context.Context, meta LayerMeta, idxData *layerIndexData) ([][]byte, error) {
	if idxData.walMeta.CipherLen == 0 {
		return nil, nil
	}
	idxData.walMu.Lock()
	if idxData.walLoaded {
		wt := idxData.walTable
		idxData.walMu.Unlock()
		return wt, nil
	}
	idxData.walMu.Unlock()

	raw, err := s.ReadRange(ctx, meta, int64(idxData.walMeta.Offset), int64(idxData.walMeta.CipherLen))
	if err != nil {
		return nil, err
	}
	wt, err := decodeV2WALTableWithCAS(ctx, raw, meta, idxData.walMeta, s.kms, s.cawal)
	if err != nil {
		if !errors.Is(err, crypto.ErrDEKMissing) && !errors.Is(err, context.Canceled) && !errors.Is(err, context.DeadlineExceeded) {
			if s.cache != nil && s.s3c != nil && s.bucket != "" {
				s.evictCorruptDiskCache(meta, int64(idxData.walMeta.Offset), int64(idxData.walMeta.CipherLen))
				if raw2, rErr := s.ReadRange(ctx, meta, int64(idxData.walMeta.Offset), int64(idxData.walMeta.CipherLen)); rErr == nil {
					wt, err = decodeV2WALTableWithCAS(ctx, raw2, meta, idxData.walMeta, s.kms, s.cawal)
				}
			}
		}
		if err != nil {
			return nil, err
		}
	}

	var addedBytes int64
	idxData.walMu.Lock()
	if !idxData.walLoaded {
		idxData.walTable = wt
		idxData.walLoaded = true
		for _, wb := range wt {
			addedBytes += int64(len(wb)) + 24
		}
	} else {
		wt = idxData.walTable
	}
	idxData.walMu.Unlock()
	if addedBytes > 0 && s.idxCache != nil {
		s.idxCache.addExtraBytes(meta.R2Key, addedBytes)
	}
	return wt, nil
}

func (s *LayerStore) lookupKeysInLayerV2(ctx context.Context, meta LayerMeta, idxData *layerIndexData, keys []Key, lsn uint64) ([][]WALDelta, error) {
	out := make([][]WALDelta, len(keys))
	type v2Match struct {
		keySlot  int
		order    int
		chunkIdx uint32
		recIdx   uint32
		lsn      uint64
		flags    uint32
	}
	var matches []v2Match
	chunkNeeded := make(map[uint32]struct{})
	for ki, k := range keys {
		if idxData.bloom != nil && !idxData.bloom.mayContain(k) {
			continue
		}
		start := findKeyStart(idxData.entries, idxData.sparse, k)
		ord := 0
		for i := start; i < len(idxData.entries) && idxData.entries[i].Key.Compare(k) == 0; i++ {
			e := idxData.entries[i]
			if lsn != 0 && e.LSN > lsn {
				break
			}
			cIdx := uint32(e.Offset)
			if int(cIdx) >= len(idxData.chunks) {
				return nil, fmt.Errorf("pageserver: v2 chunk index %d out of bounds (%d)", cIdx, len(idxData.chunks))
			}
			matches = append(matches, v2Match{
				keySlot:  ki,
				order:    ord,
				chunkIdx: cIdx,
				recIdx:   e.Length,
				lsn:      e.LSN,
				flags:    e.Flags,
			})
			chunkNeeded[cIdx] = struct{}{}
			ord++
		}
	}
	if len(matches) == 0 {
		return out, nil
	}

	uniqueChunks := make([]uint32, 0, len(chunkNeeded))
	for cIdx := range chunkNeeded {
		uniqueChunks = append(uniqueChunks, cIdx)
	}
	sort.Slice(uniqueChunks, func(i, j int) bool {
		return idxData.chunks[uniqueChunks[i]].Offset < idxData.chunks[uniqueChunks[j]].Offset
	})

	var keyEpoch uint64
	if s.decodedChunks != nil && s.kms != nil {
		ep, err := s.kms.TenantKeyEpoch(meta.TenantID)
		if err != nil {
			return nil, err
		}
		keyEpoch = ep
	}

	decompressedChunks := make(map[uint32][]byte, len(uniqueChunks))
	var missingChunks []uint32
	if s.decodedChunks != nil {
		for _, cIdx := range uniqueChunks {
			dKey := DecodedChunkKey{
				TenantID:   meta.TenantID,
				Generation: meta.Generation,
				LayerID:    meta.R2Key,
				ChunkIdx:   cIdx,
				KeyEpoch:   keyEpoch,
			}
			if chunkRaw, ok := s.decodedChunks.Get(dKey); ok {
				decompressedChunks[cIdx] = chunkRaw
			} else {
				missingChunks = append(missingChunks, cIdx)
			}
		}
		if len(missingChunks) == 1 {
			// Single miss: use GetOrDecode for singleflight deduplication across concurrent readers.
			cIdx := missingChunks[0]
			cm := idxData.chunks[cIdx]
			dKey := DecodedChunkKey{
				TenantID:   meta.TenantID,
				Generation: meta.Generation,
				LayerID:    meta.R2Key,
				ChunkIdx:   cIdx,
				KeyEpoch:   keyEpoch,
			}
			chunkRaw, err := s.decodedChunks.GetOrDecode(ctx, dKey, func() ([]byte, error) {
				return s.readAndDecodeV2ChunkWithRecovery(ctx, meta, int(cIdx), cm)
			})
			if err != nil {
				return nil, err
			}
			decompressedChunks[cIdx] = chunkRaw
			missingChunks = nil
		}
	} else {
		missingChunks = uniqueChunks
	}

	if len(missingChunks) > 0 {
		i := 0
		for i < len(missingChunks) {
			firstMeta := idxData.chunks[missingChunks[i]]
			spanStart := int64(firstMeta.Offset)
			spanEnd := spanStart + int64(firstMeta.CipherLen)
			j := i + 1
			for j < len(missingChunks) {
				cm := idxData.chunks[missingChunks[j]]
				nextStart := int64(cm.Offset)
				nextEnd := nextStart + int64(cm.CipherLen)
				if nextStart-spanEnd > coalesceGapBytes || nextEnd-spanStart > maxCoalescedSpan {
					break
				}
				if nextEnd > spanEnd {
					spanEnd = nextEnd
				}
				j++
			}

			spanBuf, err := s.ReadRange(ctx, meta, spanStart, spanEnd-spanStart)
			if err != nil {
				return nil, err
			}
			for k := i; k < j; k++ {
				cIdx := missingChunks[k]
				cm := idxData.chunks[cIdx]
				relOff := int64(cm.Offset) - spanStart
				cipherSlice := spanBuf[relOff : relOff+int64(cm.CipherLen)]
				chunkRaw, err := decodeV2ChunkRaw(cipherSlice, meta, int(cIdx), cm, s.kms)
				if err != nil {
					if !errors.Is(err, crypto.ErrDEKMissing) && !errors.Is(err, context.Canceled) && !errors.Is(err, context.DeadlineExceeded) {
						if s.cache != nil && s.s3c != nil && s.bucket != "" {
							s.evictCorruptDiskCache(meta, int64(cm.Offset), int64(cm.CipherLen))
							chunkRaw, err = s.readAndDecodeV2ChunkOnce(ctx, meta, int(cIdx), cm)
						}
					}
					if err != nil {
						return nil, err
					}
				}
				decompressedChunks[cIdx] = chunkRaw
				if s.decodedChunks != nil {
					dKey := DecodedChunkKey{
						TenantID:   meta.TenantID,
						Generation: meta.Generation,
						LayerID:    meta.R2Key,
						ChunkIdx:   cIdx,
						KeyEpoch:   keyEpoch,
					}
					s.decodedChunks.Put(dKey, chunkRaw)
				}
			}
			i = j
		}
	}

	type resolvedMatch struct {
		keySlot      int
		order        int
		delta        WALDelta
		walIDPlusOne uint32
	}
	resolved := make([]resolvedMatch, 0, len(matches))
	needWAL := false
	for _, m := range matches {
		delta, walIDPlusOne, err := extractV2RecordFromChunk(decompressedChunks[m.chunkIdx], m.recIdx, m.lsn, uint64(m.flags))
		if err != nil {
			if s.decodedChunks != nil {
				s.decodedChunks.Evict(DecodedChunkKey{
					TenantID:   meta.TenantID,
					Generation: meta.Generation,
					LayerID:    meta.R2Key,
					ChunkIdx:   m.chunkIdx,
					KeyEpoch:   keyEpoch,
				})
			}
			cm := idxData.chunks[m.chunkIdx]
			s.evictCorruptDiskCache(meta, int64(cm.Offset), int64(cm.CipherLen))
			return nil, err
		}
		if walIDPlusOne > 0 {
			needWAL = true
		}
		resolved = append(resolved, resolvedMatch{
			keySlot:      m.keySlot,
			order:        m.order,
			delta:        delta,
			walIDPlusOne: walIDPlusOne,
		})
	}

	var walTable [][]byte
	if needWAL {
		var err error
		walTable, err = s.loadV2WALTable(ctx, meta, idxData)
		if err != nil {
			return nil, err
		}
	}

	for _, rm := range resolved {
		if rm.walIDPlusOne > 0 {
			idx := int(rm.walIDPlusOne - 1)
			if idx >= len(walTable) {
				return nil, fmt.Errorf("pageserver: v2 WAL index %d out of bounds (%d)", idx, len(walTable))
			}
			rm.delta.WALRecord = walTable[idx]
		}
		out[rm.keySlot] = append(out[rm.keySlot], rm.delta)
	}
	return out, nil
}

func (s *LayerStore) readAndDecodeV2ChunkOnce(ctx context.Context, meta LayerMeta, chunkIdx int, cm v2ChunkMeta) ([]byte, error) {
	cipherSlice, err := s.ReadRange(ctx, meta, int64(cm.Offset), int64(cm.CipherLen))
	if err != nil {
		return nil, err
	}
	return decodeV2ChunkRaw(cipherSlice, meta, chunkIdx, cm, s.kms)
}

func (s *LayerStore) readAndDecodeV2ChunkWithRecovery(ctx context.Context, meta LayerMeta, chunkIdx int, cm v2ChunkMeta) ([]byte, error) {
	chunkRaw, err := s.readAndDecodeV2ChunkOnce(ctx, meta, chunkIdx, cm)
	if err == nil {
		return chunkRaw, nil
	}
	if errors.Is(err, crypto.ErrDEKMissing) || errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) {
		return nil, err
	}
	if s.cache != nil && s.s3c != nil && s.bucket != "" {
		s.evictCorruptDiskCache(meta, int64(cm.Offset), int64(cm.CipherLen))
		return s.readAndDecodeV2ChunkOnce(ctx, meta, chunkIdx, cm)
	}
	return nil, err
}

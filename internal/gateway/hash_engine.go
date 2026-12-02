package gateway

import (
	"crypto/rand"
	"encoding/binary"
	"hash/crc32"
	"hash/maphash"
	"io"
	"math/bits"
	"os"
	"sync/atomic"
)

const (
	// EnvDisableHWHash disables hardware-accelerated hashing (SSE4.2 CRC32C and
	// maphash AES-NI) and forces portable pure-Go fallbacks (SipHash-2-4 for
	// untrusted SQL, pure-Go CRC32C for internal fast hashing).
	EnvDisableHWHash = "AIR_GATEWAY_DISABLE_HW_HASH"

	// RouteHashVersion identifies the current route-cache hashing scheme for
	// explicit cache invalidation across upgrades or rollbacks.
	RouteHashVersion uint32 = 2
)

var (
	crc32cCastagnoliTable = crc32.MakeTable(crc32.Castagnoli)

	defaultHashEngine = newHashEngine(rand.Reader, envBool(EnvDisableHWHash, false), hwSSE42Detected)
)

// HashBackend identifies the active hashing backend for a given role.
type HashBackend string

const (
	HashBackendMapHashKeyed   HashBackend = "maphash_keyed"
	HashBackendSipHash24Keyed HashBackend = "siphash24_keyed_purego"
	HashBackendDisabled       HashBackend = "disabled_csprng_failed"

	InternalHashBackendSSE42  HashBackend = "crc32c_sse42_asm"
	InternalHashBackendPureGo HashBackend = "crc32c_purego"
)

// HashEngineStatus is a safe, secret-free observability snapshot of the hashing subsystem.
type HashEngineStatus struct {
	Version          uint32
	UntrustedBackend HashBackend
	InternalBackend  HashBackend
	HWAccelAvailable bool
	HWAccelEnabled   bool
	FallbackActive   bool
	KeyedReady       bool
	SelfTestPassed   bool
	SelfTestFailures uint64
}

// hashEngine encapsulates runtime-dispatched hashing with CSPRNG-seeded keyed
// hashing for untrusted SQL, audited SSE4.2/pure-Go CRC32C for internal fast
// hashing, and startup self-test fail-safe logic.
type hashEngine struct {
	keyedReady       bool
	hwAvailable      bool
	hwEnabled        atomic.Bool
	selfTestPassed   bool
	selfTestFailures atomic.Uint64

	mapSeed  maphash.Seed
	sipK0    uint64
	sipK1    uint64
	crcSeed1 uint32
	crcSeed2 uint32
}

func newHashEngine(entropy io.Reader, disableHW bool, hwSSE42 bool) *hashEngine {
	e := &hashEngine{
		hwAvailable: hwSSE42,
	}

	// 1. Cryptographically secure seed initialization. Never fall back to a
	// predictable seed if CSPRNG fails: fail closed by disabling keyed caching.
	var keyMat [24]byte
	if entropy != nil {
		if _, err := io.ReadFull(entropy, keyMat[:]); err == nil {
			e.sipK0 = binary.LittleEndian.Uint64(keyMat[0:8])
			e.sipK1 = binary.LittleEndian.Uint64(keyMat[8:16])
			e.crcSeed1 = binary.LittleEndian.Uint32(keyMat[16:20])
			e.crcSeed2 = binary.LittleEndian.Uint32(keyMat[20:24])
			e.mapSeed = maphash.MakeSeed()
			e.keyedReady = true
		}
	}

	// 2. Startup self-test of SipHash-2-4 (official reference vector) and
	// SSE4.2 CRC32C assembly vs pure-Go reference implementation.
	e.selfTestPassed = e.runSelfTest(!disableHW && hwSSE42)
	if !disableHW && e.selfTestPassed {
		e.hwEnabled.Store(true)
	} else {
		e.hwEnabled.Store(false)
	}
	return e
}

// runSelfTest validates SipHash-2-4 against the reference vector and (when
// SSE4.2 is enabled) verifies bit-exact equivalence between hashStringCRC32CHW
// and hashStringCRC32CPureGo across all boundary lengths.
func (e *hashEngine) runSelfTest(testSSE42 bool) bool {
	// Official SipHash-2-4 test vector (Aumasson & Bernstein):
	// key = 00 01 ... 0f, msg = 00 01 ... 0e -> 0xa129ca6149be45e5
	const (
		refK0  = uint64(0x0706050403020100)
		refK1  = uint64(0x0f0e0d0c0b0a0908)
		refOut = uint64(0xa129ca6149be45e5)
	)
	refMsg := string([]byte{0, 1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14})
	if sipHash24String(refK0, refK1, refMsg) != refOut {
		e.selfTestFailures.Add(1)
		e.keyedReady = false
		return false
	}

	if testSSE42 {
		lengths := []int{0, 1, 2, 3, 4, 5, 7, 8, 9, 15, 16, 17, 23, 24, 31, 32, 48, 64}
		buf := make([]byte, 64)
		for i := range buf {
			buf[i] = byte(i*37 + 11)
		}
		const (
			s1 = uint32(0x7f4a7c15)
			s2 = uint32(0x1ce4e5b9)
		)
		for _, n := range lengths {
			s := string(buf[:n])
			hw := hashStringCRC32CHW(s, s1, s2)
			pg := hashStringCRC32CPureGo(s, s1, s2)
			if hw != pg {
				e.selfTestFailures.Add(1)
				return false
			}
		}
	}
	return true
}

// SetHWAccelEnabled toggles hardware acceleration at runtime (useful for
// emergency rollback or testing). Cannot enable hardware acceleration if the
// startup self-test failed.
func (e *hashEngine) SetHWAccelEnabled(enabled bool) {
	if enabled && e.selfTestPassed {
		e.hwEnabled.Store(true)
	} else {
		e.hwEnabled.Store(false)
	}
}

// HashUntrustedSQL hashes client-supplied SQL using a per-process CSPRNG-keyed
// hash resistant to hash-flooding attacks. Returns (0, false) if secure
// initialization failed (caller must bypass the cache).
func (e *hashEngine) HashUntrustedSQL(sql string) (uint64, bool) {
	if !e.keyedReady {
		return 0, false
	}
	if e.hwEnabled.Load() {
		return maphash.String(e.mapSeed, sql), true
	}
	return sipHash24String(e.sipK0, e.sipK1, sql), true
}

// HashInternalFast hashes trusted internal strings using SSE4.2 CRC32C when
// available and enabled, or its bit-identical pure-Go CRC32C fallback.
func (e *hashEngine) HashInternalFast(s string) uint64 {
	if e.hwAvailable && e.hwEnabled.Load() {
		return hashStringCRC32CHW(s, e.crcSeed1, e.crcSeed2)
	}
	return hashStringCRC32CPureGo(s, e.crcSeed1, e.crcSeed2)
}

// Status returns a secret-free observability snapshot of this hashEngine.
func (e *hashEngine) Status() HashEngineStatus {
	hwOn := e.hwEnabled.Load()
	untrusted := HashBackendDisabled
	if e.keyedReady {
		if hwOn {
			untrusted = HashBackendMapHashKeyed
		} else {
			untrusted = HashBackendSipHash24Keyed
		}
	}
	internal := InternalHashBackendPureGo
	if e.hwAvailable && hwOn {
		internal = InternalHashBackendSSE42
	}
	return HashEngineStatus{
		Version:          RouteHashVersion,
		UntrustedBackend: untrusted,
		InternalBackend:  internal,
		HWAccelAvailable: e.hwAvailable,
		HWAccelEnabled:   hwOn,
		FallbackActive:   !hwOn,
		KeyedReady:       e.keyedReady,
		SelfTestPassed:   e.selfTestPassed,
		SelfTestFailures: e.selfTestFailures.Load(),
	}
}

// HashRouteKey hashes an untrusted client SQL string for route-cache sharding.
// Returns (0, false) if secure hash initialization failed.
func HashRouteKey(sql string) (uint64, bool) {
	return defaultHashEngine.HashUntrustedSQL(sql)
}

// HashEngineMetrics returns the current status of the default gateway hash engine.
func HashEngineMetrics() HashEngineStatus {
	return defaultHashEngine.Status()
}

// SetGatewayHWHashEnabled enables or disables hardware-accelerated hashing at runtime
// and invalidates the route cache so shard assignments stay consistent.
func SetGatewayHWHashEnabled(enabled bool) {
	defaultHashEngine.SetHWAccelEnabled(enabled)
	defaultRouteCache.Invalidate()
}

// HashStable64 computes a deterministic, architecture-independent 64-bit hash
// for non-adversarial stable identifiers (never use for untrusted hash-table keys).
func HashStable64(s string) uint64 {
	return hashStringCRC32CPureGo(s, 0x7f4a7c15, 0x1ce4e5b9)
}

// hwCRC32CU64/U32/U8 match x86-64 SSE4.2 CRC32Q/L/B instruction semantics
// (Castagnoli polynomial, no pre/post bitwise inversion) with zero heap allocations.
func hwCRC32CU8(acc uint32, v byte) uint32 {
	return crc32cCastagnoliTable[byte(acc)^v] ^ (acc >> 8)
}

func hwCRC32CU32(acc uint32, v uint32) uint32 {
	acc = crc32cCastagnoliTable[byte(acc)^byte(v)] ^ (acc >> 8)
	acc = crc32cCastagnoliTable[byte(acc)^byte(v>>8)] ^ (acc >> 8)
	acc = crc32cCastagnoliTable[byte(acc)^byte(v>>16)] ^ (acc >> 8)
	acc = crc32cCastagnoliTable[byte(acc)^byte(v>>24)] ^ (acc >> 8)
	return acc
}

func hwCRC32CU64(acc uint32, v uint64) uint32 {
	acc = crc32cCastagnoliTable[byte(acc)^byte(v)] ^ (acc >> 8)
	acc = crc32cCastagnoliTable[byte(acc)^byte(v>>8)] ^ (acc >> 8)
	acc = crc32cCastagnoliTable[byte(acc)^byte(v>>16)] ^ (acc >> 8)
	acc = crc32cCastagnoliTable[byte(acc)^byte(v>>24)] ^ (acc >> 8)
	acc = crc32cCastagnoliTable[byte(acc)^byte(v>>32)] ^ (acc >> 8)
	acc = crc32cCastagnoliTable[byte(acc)^byte(v>>40)] ^ (acc >> 8)
	acc = crc32cCastagnoliTable[byte(acc)^byte(v>>48)] ^ (acc >> 8)
	acc = crc32cCastagnoliTable[byte(acc)^byte(v>>56)] ^ (acc >> 8)
	return acc
}

// hashStringCRC32CPureGo is the bit-exact portable reference implementation of
// hashStringSSE42 (dual-stream Castagnoli CRC32C + full fmix64 finalizer).
func hashStringCRC32CPureGo(s string, seed1, seed2 uint32) uint64 {
	n := len(s)
	a := hwCRC32CU64(seed1, uint64(n))
	b := hwCRC32CU64(seed2, uint64(n)^0x9e3779b97f4a7c15)

	if n >= 16 {
		i := 0
		for n-i >= 16 {
			v0 := uint64(s[i]) | uint64(s[i+1])<<8 | uint64(s[i+2])<<16 | uint64(s[i+3])<<24 |
				uint64(s[i+4])<<32 | uint64(s[i+5])<<40 | uint64(s[i+6])<<48 | uint64(s[i+7])<<56
			v1 := uint64(s[i+8]) | uint64(s[i+9])<<8 | uint64(s[i+10])<<16 | uint64(s[i+11])<<24 |
				uint64(s[i+12])<<32 | uint64(s[i+13])<<40 | uint64(s[i+14])<<48 | uint64(s[i+15])<<56
			a = hwCRC32CU64(a, v0)
			b = hwCRC32CU64(b, v1)
			i += 16
		}
		if n-i >= 8 {
			v0 := uint64(s[i]) | uint64(s[i+1])<<8 | uint64(s[i+2])<<16 | uint64(s[i+3])<<24 |
				uint64(s[i+4])<<32 | uint64(s[i+5])<<40 | uint64(s[i+6])<<48 | uint64(s[i+7])<<56
			a = hwCRC32CU64(a, v0)
			i += 8
		}
		if n-i >= 4 {
			v := uint32(s[i]) | uint32(s[i+1])<<8 | uint32(s[i+2])<<16 | uint32(s[i+3])<<24
			b = hwCRC32CU32(b, v)
			i += 4
		}
		for i < n {
			c := s[i]
			a = hwCRC32CU8(a, c)
			b = hwCRC32CU8(b, c^0xA5)
			i++
		}
	} else if n >= 8 {
		v0 := uint64(s[0]) | uint64(s[1])<<8 | uint64(s[2])<<16 | uint64(s[3])<<24 |
			uint64(s[4])<<32 | uint64(s[5])<<40 | uint64(s[6])<<48 | uint64(s[7])<<56
		j := n - 8
		v1 := uint64(s[j]) | uint64(s[j+1])<<8 | uint64(s[j+2])<<16 | uint64(s[j+3])<<24 |
			uint64(s[j+4])<<32 | uint64(s[j+5])<<40 | uint64(s[j+6])<<48 | uint64(s[j+7])<<56
		a = hwCRC32CU64(a, v0)
		b = hwCRC32CU64(b, v1)
	} else if n >= 4 {
		v0 := uint32(s[0]) | uint32(s[1])<<8 | uint32(s[2])<<16 | uint32(s[3])<<24
		j := n - 4
		v1 := uint32(s[j]) | uint32(s[j+1])<<8 | uint32(s[j+2])<<16 | uint32(s[j+3])<<24
		a = hwCRC32CU32(a, v0)
		b = hwCRC32CU32(b, v1)
	} else {
		for i := 0; i < n; i++ {
			c := s[i]
			a = hwCRC32CU8(a, c)
			b = hwCRC32CU8(b, c^0xA5)
		}
	}

	h := uint64(a) | (uint64(b) << 32)
	h ^= h >> 33
	h *= 0xff51afd7ed558ccd
	h ^= h >> 33
	h *= 0xc4ceb9fe1a85ec53
	h ^= h >> 33
	return h
}

// sipHash24String computes SipHash-2-4 over a Go string with zero allocations.
// Used as the portable keyed fallback for untrusted client SQL when hardware
// acceleration is disabled.
func sipHash24String(k0, k1 uint64, s string) uint64 {
	v0 := uint64(0x736f6d6570736575) ^ k0
	v1 := uint64(0x646f72616e646f6d) ^ k1
	v2 := uint64(0x6c7967656e657261) ^ k0
	v3 := uint64(0x7465646279746573) ^ k1

	n := len(s)
	i := 0
	for ; i+8 <= n; i += 8 {
		m := uint64(s[i]) | uint64(s[i+1])<<8 | uint64(s[i+2])<<16 | uint64(s[i+3])<<24 |
			uint64(s[i+4])<<32 | uint64(s[i+5])<<40 | uint64(s[i+6])<<48 | uint64(s[i+7])<<56
		v3 ^= m
		// 2 SipRounds
		v0 += v1
		v1 = bits.RotateLeft64(v1, 13)
		v1 ^= v0
		v0 = bits.RotateLeft64(v0, 32)
		v2 += v3
		v3 = bits.RotateLeft64(v3, 16)
		v3 ^= v2
		v0 += v3
		v3 = bits.RotateLeft64(v3, 21)
		v3 ^= v0
		v2 += v1
		v1 = bits.RotateLeft64(v1, 17)
		v1 ^= v2
		v2 = bits.RotateLeft64(v2, 32)

		v0 += v1
		v1 = bits.RotateLeft64(v1, 13)
		v1 ^= v0
		v0 = bits.RotateLeft64(v0, 32)
		v2 += v3
		v3 = bits.RotateLeft64(v3, 16)
		v3 ^= v2
		v0 += v3
		v3 = bits.RotateLeft64(v3, 21)
		v3 ^= v0
		v2 += v1
		v1 = bits.RotateLeft64(v1, 17)
		v1 ^= v2
		v2 = bits.RotateLeft64(v2, 32)
		v0 ^= m
	}

	b := uint64(n) << 56
	switch n - i {
	case 7:
		b |= uint64(s[i+6]) << 48
		fallthrough
	case 6:
		b |= uint64(s[i+5]) << 40
		fallthrough
	case 5:
		b |= uint64(s[i+4]) << 32
		fallthrough
	case 4:
		b |= uint64(s[i+3]) << 24
		fallthrough
	case 3:
		b |= uint64(s[i+2]) << 16
		fallthrough
	case 2:
		b |= uint64(s[i+1]) << 8
		fallthrough
	case 1:
		b |= uint64(s[i])
	}

	v3 ^= b
	for r := 0; r < 2; r++ {
		v0 += v1
		v1 = bits.RotateLeft64(v1, 13)
		v1 ^= v0
		v0 = bits.RotateLeft64(v0, 32)
		v2 += v3
		v3 = bits.RotateLeft64(v3, 16)
		v3 ^= v2
		v0 += v3
		v3 = bits.RotateLeft64(v3, 21)
		v3 ^= v0
		v2 += v1
		v1 = bits.RotateLeft64(v1, 17)
		v1 ^= v2
		v2 = bits.RotateLeft64(v2, 32)
	}
	v0 ^= b

	v2 ^= 0xff
	for r := 0; r < 4; r++ {
		v0 += v1
		v1 = bits.RotateLeft64(v1, 13)
		v1 ^= v0
		v0 = bits.RotateLeft64(v0, 32)
		v2 += v3
		v3 = bits.RotateLeft64(v3, 16)
		v3 ^= v2
		v0 += v3
		v3 = bits.RotateLeft64(v3, 21)
		v3 ^= v0
		v2 += v1
		v1 = bits.RotateLeft64(v1, 17)
		v1 ^= v2
		v2 = bits.RotateLeft64(v2, 32)
	}
	return v0 ^ v1 ^ v2 ^ v3
}

// initEnvDisableHWHash helper used by tests to check env parsing.
func isHWHashDisabledByEnv() bool {
	v := os.Getenv(EnvDisableHWHash)
	return v == "1" || v == "true" || v == "TRUE" || v == "True"
}

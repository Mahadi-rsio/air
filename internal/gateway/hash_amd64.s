//go:build amd64 && !purego

#include "textflag.h"

// func hashStringSSE42(s string, seed1, seed2 uint32) uint64
//
// Hardened dual-stream SSE4.2 CRC32C hash for trusted internal hashing.
// Bit-identical to hashStringCRC32CPureGo for all lengths and inputs.
//
// ABI0 stack layout ($0-32):
//   s_base+0(FP)  : *byte  (8 bytes)
//   s_len+8(FP)   : int    (8 bytes)
//   seed1+16(FP)  : uint32 (4 bytes)
//   seed2+20(FP)  : uint32 (4 bytes)
//   ret+24(FP)    : uint64 (8 bytes)
//
// Register discipline:
//   Uses only caller-saved scratch registers (AX, BX, CX, DX, SI, R8, R9).
//   Does NOT clobber R14 (goroutine g), BP (frame pointer), or SP.
//   Never dereferences SI when s_len == 0; never reads outside [s_base, s_base+s_len).
TEXT ·hashStringSSE42(SB), NOSPLIT, $0-32
	MOVQ s_base+0(FP), SI
	MOVQ s_len+8(FP), CX
	MOVL seed1+16(FP), AX      // zero-extended 32-bit CRC32C accumulator A
	MOVL seed2+20(FP), DX      // zero-extended 32-bit CRC32C accumulator B

	// Guard against negative length (defensive; Go strings are always >= 0)
	TESTQ CX, CX
	JS    hash_zero_len

	// Mix length into both independent CRC32C accumulators
	MOVQ   CX, R8              // preserve original length in R8
	CRC32Q CX, AX
	MOVQ   $0x9e3779b97f4a7c15, BX
	XORQ   CX, BX
	CRC32Q BX, DX

	CMPQ CX, $16
	JB   hash_short

	// Main dual-stream loop: 16 bytes per iteration (two independent CRC32Q chains)
hash_loop16:
	CRC32Q (SI), AX
	CRC32Q 8(SI), DX
	ADDQ   $16, SI
	SUBQ   $16, CX
	CMPQ   CX, $16
	JAE    hash_loop16

	// Tail for len >= 16 (0..15 remaining bytes)
	CMPQ   CX, $8
	JB     hash_long_tail4
	CRC32Q (SI), AX
	ADDQ   $8, SI
	SUBQ   $8, CX

hash_long_tail4:
	CMPQ   CX, $4
	JB     hash_tail1_check
	CRC32L (SI), DX
	ADDQ   $4, SI
	SUBQ   $4, CX

hash_tail1_check:
	TESTQ CX, CX
	JZ    hash_finalize

hash_tail1:
	MOVBLZX (SI), BX
	CRC32B  BX, AX
	XORL    $0xA5, BX
	CRC32B  BX, DX
	INCQ    SI
	DECQ    CX
	JNZ     hash_tail1
	JMP     hash_finalize

	// Short-input path (0..15 bytes): feed BOTH accumulators using in-bounds
	// prefix/suffix windows so all non-empty inputs contribute to both 32-bit streams.
hash_short:
	CMPQ CX, $8
	JB   hash_short4
	// 8..15 bytes: AX hashes [0..7], DX hashes [len-8..len-1]
	CRC32Q (SI), AX
	LEAQ   -8(SI)(CX*1), R9
	CRC32Q (R9), DX
	JMP    hash_finalize

hash_short4:
	CMPQ CX, $4
	JB   hash_tail1_check
	// 4..7 bytes: AX hashes [0..3], DX hashes [len-4..len-1]
	CRC32L (SI), AX
	LEAQ   -4(SI)(CX*1), R9
	CRC32L (R9), DX
	JMP    hash_finalize

hash_zero_len:
	XORQ CX, CX
	CRC32Q CX, AX
	MOVQ   $0x9e3779b97f4a7c15, BX
	CRC32Q BX, DX

hash_finalize:
	// Combine both 32-bit CRC32C accumulators into 64 bits and apply full fmix64 finalizer
	SHLQ  $32, DX
	ORQ   DX, AX
	MOVQ  AX, BX
	SHRQ  $33, BX
	XORQ  BX, AX
	MOVQ  $0xff51afd7ed558ccd, BX
	IMULQ BX, AX
	MOVQ  AX, BX
	SHRQ  $33, BX
	XORQ  BX, AX
	MOVQ  $0xc4ceb9fe1a85ec53, BX
	IMULQ BX, AX
	MOVQ  AX, BX
	SHRQ  $33, BX
	XORQ  BX, AX
	MOVQ  AX, ret+24(FP)
	RET

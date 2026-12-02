//go:build amd64

#include "textflag.h"

// func hashStringSSE42(s string) uint64
// Computes a fast 64-bit hash using dual-stream hardware SSE4.2 CRC32Q instructions.
TEXT ·hashStringSSE42(SB), NOSPLIT, $0-24
	MOVQ s_base+0(FP), SI
	MOVQ s_len+8(FP), CX

	// Seed two independent CRC32C accumulators and mix in length
	MOVQ   $0x9e3779b97f4a7c15, AX
	MOVQ   $0xbf58476d1ce4e5b9, DX
	CRC32Q CX, AX

	CMPQ CX, $16
	JB   hash_tail8

hash_loop16:
	CRC32Q (SI), AX
	CRC32Q 8(SI), DX
	ADDQ   $16, SI
	SUBQ   $16, CX
	CMPQ   CX, $16
	JAE    hash_loop16

hash_tail8:
	CMPQ   CX, $8
	JB     hash_tail4
	CRC32Q (SI), AX
	ADDQ   $8, SI
	SUBQ   $8, CX

hash_tail4:
	CMPQ   CX, $4
	JB     hash_tail1_check
	CRC32L (SI), AX
	ADDQ   $4, SI
	SUBQ   $4, CX

hash_tail1_check:
	TESTQ CX, CX
	JZ    hash_finalize

hash_tail1:
	CRC32B (SI), AX
	INCQ   SI
	DECQ   CX
	JNZ    hash_tail1

hash_finalize:
	// Combine both 32-bit CRC streams into 64 bits and avalanche for power-of-2 shard masking
	SHLQ  $32, DX
	XORQ  DX, AX
	MOVQ  AX, BX
	SHRQ  $33, BX
	XORQ  BX, AX
	MOVQ  $0xff51afd7ed558ccd, BX
	IMULQ BX, AX
	MOVQ  AX, BX
	SHRQ  $33, BX
	XORQ  BX, AX
	MOVQ  AX, ret+16(FP)
	RET

//go:build amd64

#include "textflag.h"

// func isZeroPageAVX2(p *byte, n int) bool
TEXT ·isZeroPageAVX2(SB), NOSPLIT, $0-17
	MOVQ p+0(FP), SI
	MOVQ n+8(FP), CX

	// 4x unrolled 32-byte AVX2 loop (128 bytes/iteration)
	CMPQ CX, $128
	JB   zero_32_check

zero_128_loop:
	VMOVDQU (SI), Y0
	VPOR    32(SI), Y0, Y0
	VPOR    64(SI), Y0, Y0
	VPOR    96(SI), Y0, Y0
	VPTEST  Y0, Y0
	JNZ     not_zero
	ADDQ    $128, SI
	SUBQ    $128, CX
	CMPQ    CX, $128
	JAE     zero_128_loop

zero_32_check:
	CMPQ CX, $32
	JB   zero_8_check

zero_32_loop:
	VMOVDQU (SI), Y0
	VPTEST  Y0, Y0
	JNZ     not_zero
	ADDQ    $32, SI
	SUBQ    $32, CX
	CMPQ    CX, $32
	JAE     zero_32_loop

zero_8_check:
	CMPQ CX, $8
	JB   zero_1_check

zero_8_loop:
	CMPQ (SI), $0
	JNE  not_zero
	ADDQ $8, SI
	SUBQ $8, CX
	CMPQ CX, $8
	JAE  zero_8_loop

zero_1_check:
	TESTQ CX, CX
	JZ    is_zero

zero_1_loop:
	CMPB (SI), $0
	JNE  not_zero
	INCQ SI
	DECQ CX
	JNZ  zero_1_loop

is_zero:
	VZEROUPPER
	MOVB $1, ret+16(FP)
	RET

not_zero:
	VZEROUPPER
	MOVB $0, ret+16(FP)
	RET

// func containsUint32AVX2(p *uint32, n int, target uint32) bool
TEXT ·containsUint32AVX2(SB), NOSPLIT, $0-25
	MOVQ         p+0(FP), SI
	MOVQ         n+8(FP), CX
	MOVL         target+16(FP), DX
	VMOVD        DX, X0
	VPBROADCASTD X0, Y0

	CMPQ CX, $8
	JB   u32_tail_check

u32_avx2_loop:
	VMOVDQU   (SI), Y1
	VPCMPEQD  Y0, Y1, Y1
	VPMOVMSKB Y1, AX
	TESTL     AX, AX
	JNZ       u32_found
	ADDQ      $32, SI
	SUBQ      $8, CX
	CMPQ      CX, $8
	JAE       u32_avx2_loop

u32_tail_check:
	TESTQ CX, CX
	JZ    u32_not_found

u32_tail_loop:
	CMPL (SI), DX
	JE   u32_found
	ADDQ $4, SI
	DECQ CX
	JNZ  u32_tail_loop

u32_not_found:
	VZEROUPPER
	MOVB $0, ret+24(FP)
	RET

u32_found:
	VZEROUPPER
	MOVB $1, ret+24(FP)
	RET

// func unpackLinePointersAMD64(src *byte, dst *uint16, n int)
// Unpacks n 4-byte PostgreSQL ItemIdData entries into n packed 6-byte {Offset, Flags, Length} uint16 triples.
TEXT ·unpackLinePointersAMD64(SB), NOSPLIT, $0-24
	MOVQ src+0(FP), SI
	MOVQ dst+8(FP), DI
	MOVQ n+16(FP), CX

	TESTQ CX, CX
	JLE   lp_done

lp_loop:
	MOVL (SI), AX
	MOVL AX, BX
	ANDL $0x7FFF, BX    // Offset = raw & 0x7FFF
	MOVW BX, 0(DI)
	MOVL AX, DX
	SHRL $15, DX
	ANDL $0x0003, DX    // Flags = (raw >> 15) & 0x0003
	MOVW DX, 2(DI)
	SHRL $17, AX
	ANDL $0x7FFF, AX    // Length = (raw >> 17) & 0x7FFF
	MOVW AX, 4(DI)
	ADDQ $4, SI
	ADDQ $6, DI
	DECQ CX
	JNZ  lp_loop

lp_done:
	RET

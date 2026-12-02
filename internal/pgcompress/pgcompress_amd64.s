//go:build amd64

#include "textflag.h"

// func lz4DecompressBlockAMD64(dst *byte, dstLen int, src *byte, srcLen int) int
TEXT ·lz4DecompressBlockAMD64(SB), NOSPLIT, $0-40
	MOVQ dst+0(FP), DI
	MOVQ dstLen+8(FP), R9
	MOVQ src+16(FP), SI
	MOVQ srcLen+24(FP), R10

	MOVQ DI, R8        // R8 = dstBase
	ADDQ DI, R9        // R9 = dstEnd
	ADDQ SI, R10       // R10 = srcEnd

lz4_main_loop:
	CMPQ SI, R10
	JAE  lz4_done

	// Read sequence token
	MOVBLZX (SI), R11
	INCQ    SI

	// 1. Literal length = token >> 4
	MOVQ R11, CX
	SHRQ $4, CX
	CMPQ CX, $15
	JNE  lz4_lit_len_done

lz4_lit_len_loop:
	CMPQ    SI, R10
	JAE     lz4_err_trunc_lit
	MOVBLZX (SI), AX
	INCQ    SI
	ADDQ    AX, CX
	CMPQ    AX, $255
	JE      lz4_lit_len_loop

lz4_lit_len_done:
	// Bounds check literal read & write
	LEAQ (SI)(CX*1), AX
	CMPQ AX, SI
	JB   lz4_err_lit_oob
	CMPQ AX, R10
	JA   lz4_err_lit_oob

	LEAQ (DI)(CX*1), DX
	CMPQ DX, DI
	JB   lz4_err_lit_oob
	CMPQ DX, R9
	JA   lz4_err_lit_oob

	// Fast literal copy (16B -> 8B -> 1B)
	CMPQ CX, $16
	JB   lz4_lit_copy_8

lz4_lit_copy_16:
	MOVOU (SI), X0
	MOVOU X0, (DI)
	ADDQ  $16, SI
	ADDQ  $16, DI
	SUBQ  $16, CX
	CMPQ  CX, $16
	JAE   lz4_lit_copy_16

lz4_lit_copy_8:
	CMPQ CX, $8
	JB   lz4_lit_copy_1_check
	MOVQ (SI), AX
	MOVQ AX, (DI)
	ADDQ $8, SI
	ADDQ $8, DI
	SUBQ $8, CX

lz4_lit_copy_1_check:
	TESTQ CX, CX
	JZ    lz4_after_lit

lz4_lit_copy_1:
	MOVB (SI), AL
	MOVB AL, (DI)
	INCQ SI
	INCQ DI
	DECQ CX
	JNZ  lz4_lit_copy_1

lz4_after_lit:
	// Last sequence in an LZ4 raw block ends immediately after literals
	CMPQ SI, R10
	JAE  lz4_done

	// 2. Match offset (2-byte little-endian)
	LEAQ 2(SI), AX
	CMPQ AX, R10
	JA   lz4_err_trunc_off
	MOVWLZX (SI), BX
	ADDQ $2, SI

	// Validate 0 < off <= (DI - R8)
	TESTQ BX, BX
	JZ    lz4_err_bad_off
	MOVQ  DI, AX
	SUBQ  R8, AX
	CMPQ  BX, AX
	JA    lz4_err_bad_off

	// 3. Match length = (token & 0x0F) + 4
	MOVQ R11, CX
	ANDQ $0x0F, CX
	ADDQ $4, CX
	CMPQ CX, $19
	JNE  lz4_match_len_done

lz4_match_len_loop:
	CMPQ    SI, R10
	JAE     lz4_err_trunc_mlen
	MOVBLZX (SI), AX
	INCQ    SI
	ADDQ    AX, CX
	CMPQ    AX, $255
	JE      lz4_match_len_loop

lz4_match_len_done:
	// Bounds check match write
	LEAQ (DI)(CX*1), DX
	CMPQ DX, DI
	JB   lz4_err_match_oob
	CMPQ DX, R9
	JA   lz4_err_match_oob

	// Match source pointer R12 = DI - BX
	MOVQ DI, R12
	SUBQ BX, R12

	// Dispatch based on offset for safe wide copies
	CMPQ BX, $16
	JAE  lz4_match_copy_16_check
	CMPQ BX, $8
	JAE  lz4_match_copy_8_check
	CMPQ BX, $1
	JE   lz4_match_rle1

	// Overlapping small offset (2..7): tight byte loop
lz4_match_copy_1:
	MOVB (R12), AL
	MOVB AL, (DI)
	INCQ R12
	INCQ DI
	DECQ CX
	JNZ  lz4_match_copy_1
	JMP  lz4_main_loop

lz4_match_copy_16_check:
	CMPQ CX, $16
	JB   lz4_match_copy_8_check

lz4_match_copy_16:
	MOVOU (R12), X0
	MOVOU X0, (DI)
	ADDQ  $16, R12
	ADDQ  $16, DI
	SUBQ  $16, CX
	CMPQ  CX, $16
	JAE   lz4_match_copy_16

lz4_match_copy_8_check:
	CMPQ CX, $8
	JB   lz4_match_copy_1_tail_check

lz4_match_copy_8:
	MOVQ (R12), AX
	MOVQ AX, (DI)
	ADDQ $8, R12
	ADDQ $8, DI
	SUBQ $8, CX
	CMPQ CX, $8
	JAE  lz4_match_copy_8

lz4_match_copy_1_tail_check:
	TESTQ CX, CX
	JZ    lz4_main_loop
	JMP   lz4_match_copy_1

lz4_match_rle1:
	// Broadcast single byte across 8 bytes
	MOVBLZX (R12), AX
	MOVQ    $0x0101010101010101, R13
	IMULQ   R13, AX
	CMPQ    CX, $8
	JB      lz4_rle1_tail

lz4_rle1_8:
	MOVQ AX, (DI)
	ADDQ $8, DI
	SUBQ $8, CX
	CMPQ CX, $8
	JAE  lz4_rle1_8

lz4_rle1_tail:
	TESTQ CX, CX
	JZ    lz4_main_loop
lz4_rle1_1:
	MOVB AL, (DI)
	INCQ DI
	DECQ CX
	JNZ  lz4_rle1_1
	JMP  lz4_main_loop

lz4_done:
	SUBQ R8, DI
	MOVQ DI, ret+32(FP)
	RET

lz4_err_trunc_lit:
	MOVQ $-1, ret+32(FP)
	RET
lz4_err_lit_oob:
	MOVQ $-2, ret+32(FP)
	RET
lz4_err_trunc_off:
	MOVQ $-3, ret+32(FP)
	RET
lz4_err_bad_off:
	MOVQ $-4, ret+32(FP)
	RET
lz4_err_trunc_mlen:
	MOVQ $-5, ret+32(FP)
	RET
lz4_err_match_oob:
	MOVQ $-6, ret+32(FP)
	RET

// func pglzDecompressAMD64(dst *byte, dstLen int, src *byte, srcLen int) int
TEXT ·pglzDecompressAMD64(SB), NOSPLIT, $0-40
	MOVQ dst+0(FP), DI
	MOVQ dstLen+8(FP), R9
	MOVQ src+16(FP), SI
	MOVQ srcLen+24(FP), R10

	MOVQ DI, R8        // R8 = dstBase
	ADDQ DI, R9        // R9 = dstEnd
	ADDQ SI, R10       // R10 = srcEnd

pglz_outer_loop:
	CMPQ SI, R10
	JAE  pglz_done
	CMPQ DI, R9
	JAE  pglz_done

	// Load control byte and iterate 8 bits
	MOVBLZX (SI), R11
	INCQ    SI
	MOVQ    $8, R13

pglz_bit_loop:
	CMPQ SI, R10
	JAE  pglz_done
	CMPQ DI, R9
	JAE  pglz_done

	SHRQ $1, R11
	JNC  pglz_literal

	// Backreference: need at least 2 bytes (b0, b1)
	LEAQ 2(SI), AX
	CMPQ AX, R10
	JA   pglz_err_trunc

	MOVBLZX (SI), AX   // b0
	MOVBLZX 1(SI), BX  // b1
	ADDQ    $2, SI

	// matchLen = (b0 & 0x0f) + 3
	MOVQ AX, CX
	ANDQ $0x0F, CX
	ADDQ $3, CX

	// matchOff = ((b0 & 0xf0) << 4) | b1
	ANDQ $0xF0, AX
	SHLQ $4, AX
	ORQ  AX, BX

	CMPQ CX, $18
	JNE  pglz_len_ready
	CMPQ SI, R10
	JAE  pglz_err_trunc_ext
	MOVBLZX (SI), DX
	INCQ    SI
	ADDQ    DX, CX

pglz_len_ready:
	// Validate 0 < matchOff <= (DI - R8)
	TESTQ BX, BX
	JZ    pglz_err_bad_off
	MOVQ  DI, AX
	SUBQ  R8, AX
	CMPQ  BX, AX
	JA    pglz_err_bad_off

	// Clamp matchLen to remaining dst capacity (R9 - DI)
	MOVQ    R9, AX
	SUBQ    DI, AX
	CMPQ    CX, AX
	CMOVQGT AX, CX

	MOVQ DI, R12
	SUBQ BX, R12

	CMPQ BX, $8
	JAE  pglz_copy_8_check
	CMPQ BX, $1
	JE   pglz_rle1

pglz_copy_1:
	MOVB (R12), AL
	MOVB AL, (DI)
	INCQ R12
	INCQ DI
	DECQ CX
	JNZ  pglz_copy_1
	JMP  pglz_next_bit

pglz_copy_8_check:
	CMPQ CX, $8
	JB   pglz_copy_1_tail

pglz_copy_8:
	MOVQ (R12), AX
	MOVQ AX, (DI)
	ADDQ $8, R12
	ADDQ $8, DI
	SUBQ $8, CX
	CMPQ CX, $8
	JAE  pglz_copy_8

pglz_copy_1_tail:
	TESTQ CX, CX
	JZ    pglz_next_bit
	JMP   pglz_copy_1

pglz_rle1:
	MOVBLZX (R12), AX
	MOVQ    $0x0101010101010101, DX
	IMULQ   DX, AX
	CMPQ    CX, $8
	JB      pglz_rle1_tail

pglz_rle1_8:
	MOVQ AX, (DI)
	ADDQ $8, DI
	SUBQ $8, CX
	CMPQ CX, $8
	JAE  pglz_rle1_8

pglz_rle1_tail:
	TESTQ CX, CX
	JZ    pglz_next_bit
pglz_rle1_1:
	MOVB AL, (DI)
	INCQ DI
	DECQ CX
	JNZ  pglz_rle1_1
	JMP  pglz_next_bit

pglz_literal:
	MOVB (SI), AL
	MOVB AL, (DI)
	INCQ SI
	INCQ DI

pglz_next_bit:
	DECQ R13
	JNZ  pglz_bit_loop
	JMP  pglz_outer_loop

pglz_done:
	SUBQ R8, DI
	MOVQ DI, ret+32(FP)
	RET

pglz_err_trunc:
	MOVQ $-1, ret+32(FP)
	RET
pglz_err_trunc_ext:
	MOVQ $-2, ret+32(FP)
	RET
pglz_err_bad_off:
	MOVQ $-3, ret+32(FP)
	RET

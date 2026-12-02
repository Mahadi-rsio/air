//go:build !amd64

package pgcompress

// DecompressLZ4BlockInto decompresses raw LZ4 block src into dst (pure-Go fallback).
func DecompressLZ4BlockInto(dst, src []byte) (int, error) {
	return decompressLZ4BlockGo(dst, src)
}

// DecompressPGLZInto decompresses PostgreSQL PGLZ src into dst (pure-Go fallback).
func DecompressPGLZInto(dst, src []byte) (int, error) {
	return decompressPGLZGo(dst, src)
}

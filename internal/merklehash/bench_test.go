package merklehash

import (
	"bytes"
	"testing"
)

func BenchmarkComputeDataHash(b *testing.B) {
	data := bytes.Repeat([]byte("x"), 64*1024)
	b.SetBytes(int64(len(data)))
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		_ = ComputeDataHash(data)
	}
}

func BenchmarkHashHex(b *testing.B) {
	h := ComputeDataHash([]byte("benchmark"))
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		_ = h.Hex()
	}
}

func BenchmarkXorbHash(b *testing.B) {
	entries := make([]ChunkEntry, 64)
	for i := range entries {
		entries[i] = ChunkEntry{
			Hash: ComputeDataHash([]byte{byte(i), byte(i >> 8)}),
			Size: 64 * 1024,
		}
	}
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		_ = XorbHash(entries)
	}
}

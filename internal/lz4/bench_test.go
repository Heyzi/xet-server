package lz4

import (
	"bytes"
	"testing"
)

func BenchmarkDecompressBlock(b *testing.B) {
	// Compress a realistic 64 KiB repetitive block as raw LZ4 literals + matches.
	// Build a valid LZ4 block with a 16-byte literal followed by a long overlapping match (offset 16).
	var src []byte
	src = append(src, 0xFF) // 15 literal len + 15 match len
	src = append(src, 1)    // literal len = 16
	src = append(src, bytes.Repeat([]byte("0123456789abcdef"), 1)...)
	src = append(src, 16, 0) // offset = 16 (LE)
	// Match length = 65520 = 15 + 4 + 65501
	rem := 65501
	for rem >= 255 {
		src = append(src, 255)
		rem -= 255
	}
	src = append(src, byte(rem))

	dst := make([]byte, 65536)
	b.SetBytes(int64(len(dst)))
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		if _, err := decompressBlockInto(src, dst); err != nil {
			b.Fatal(err)
		}
	}
}

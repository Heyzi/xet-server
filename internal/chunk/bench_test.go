package chunk

import (
	"bytes"
	"testing"
)

func BenchmarkSplit(b *testing.B) {
	data := make([]byte, 4*1024*1024)
	for i := range data {
		data[i] = byte(i*31 + i>>7)
	}
	c := NewChunker(16*1024, 64*1024, 128*1024)
	b.SetBytes(int64(len(data)))
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		err := c.Split(bytes.NewReader(data), func(Chunk) error { return nil })
		if err != nil {
			b.Fatal(err)
		}
	}
}

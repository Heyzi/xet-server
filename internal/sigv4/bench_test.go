package sigv4

import (
	"testing"
	"time"
)

func BenchmarkPresign(b *testing.B) {
	s := Signer{
		AccessKey: "AKIAIOSFODNN7EXAMPLE",
		SecretKey: "wJalrXUtnFEMI/K7MDENG/bPxRfiCYEXAMPLEKEY",
		Region:    "us-east-1",
		Service:   "s3",
	}
	now := time.Date(2026, 12, 24, 12, 0, 0, 0, time.UTC)
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		if _, err := s.PresignURL("GET", "https://s3.example.com/bucket/a/b/blob-1234567890abcdef", 3600, now); err != nil {
			b.Fatal(err)
		}
	}
}

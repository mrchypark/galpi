package artifact

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/json"
	"fmt"
	"io"
	"testing"
)

type revisionZeroReader struct{}

func (revisionZeroReader) Read(p []byte) (int, error) { clear(p); return len(p), nil }

func BenchmarkRevisionBodyStaging(b *testing.B) {
	for _, size := range []int64{1 << 20, 16 << 20} {
		b.Run(fmt.Sprintf("%dMiB", size>>20), func(b *testing.B) {
			b.ReportAllocs()
			b.SetBytes(size)
			for i := 0; i < b.N; i++ {
				body, err := stageRevisionBody(context.Background(), io.LimitReader(revisionZeroReader{}, size), size)
				if err != nil {
					b.Fatal(err)
				}
				if body.size != size {
					b.Fatalf("size=%d", body.size)
				}
				if err := body.Close(); err != nil {
					b.Fatal(err)
				}
			}
		})
	}
}

// The baseline reproduces the replaced JSON/base64 decode and digest work.
// Request construction is excluded from both measurements.
func BenchmarkRevisionJSONDecodeBaseline(b *testing.B) {
	for _, size := range []int{1 << 20, 16 << 20} {
		b.Run(fmt.Sprintf("%dMiB", size>>20), func(b *testing.B) {
			payload, err := json.Marshal(struct {
				Body []byte `json:"body"`
			}{make([]byte, size)})
			if err != nil {
				b.Fatal(err)
			}
			b.ReportAllocs()
			b.SetBytes(int64(size))
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				var out struct {
					Body []byte `json:"body"`
				}
				if err := json.NewDecoder(bytes.NewReader(payload)).Decode(&out); err != nil {
					b.Fatal(err)
				}
				if len(out.Body) != size {
					b.Fatal("body size mismatch")
				}
				_ = sha256.Sum256(out.Body)
			}
		})
	}
}

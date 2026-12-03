package artifact

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/json"
	"fmt"
	"runtime"
	"testing"
)

func revisionBenchmarkPayload(size int) []byte {
	payload := make([]byte, size)
	for i := range payload {
		payload[i] = byte(i % 251)
	}
	return payload
}

func BenchmarkRevisionBodyStaging(b *testing.B) {
	for _, size := range []int{1 << 20, 3 << 20, 16 << 20} {
		b.Run(fmt.Sprintf("%dMiB", size>>20), func(b *testing.B) {
			payload := revisionBenchmarkPayload(size)
			expectedHash := revisionHash(payload)
			runtime.GC()
			b.ReportAllocs()
			b.SetBytes(int64(size))
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				body, err := stageRevisionBody(context.Background(), bytes.NewReader(payload), int64(size))
				if err != nil {
					b.Fatal(err)
				}
				if body.size != int64(size) || body.hash != expectedHash {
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
	for _, size := range []int{1 << 20, 3 << 20, 16 << 20} {
		b.Run(fmt.Sprintf("%dMiB", size>>20), func(b *testing.B) {
			data := revisionBenchmarkPayload(size)
			expectedHash := sha256.Sum256(data)
			payload, err := json.Marshal(struct {
				Body []byte `json:"body"`
			}{data})
			if err != nil {
				b.Fatal(err)
			}
			runtime.GC()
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
				if sha256.Sum256(out.Body) != expectedHash {
					b.Fatal("body hash mismatch")
				}
			}
		})
	}
}

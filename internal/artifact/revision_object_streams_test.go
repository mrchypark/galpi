package artifact

import (
	"bytes"
	"context"
	"errors"
	"io"
	"testing"
)

type boundedRevisionReader struct {
	reader io.Reader
	max    int
}

func (r *boundedRevisionReader) Read(p []byte) (int, error) {
	if len(p) > r.max {
		return 0, errors.New("read buffer exceeds stream bound")
	}
	return r.reader.Read(p)
}

type trackedRevisionReader struct {
	io.Reader
	closed   bool
	closeErr error
}

func (r *trackedRevisionReader) Close() error {
	r.closed = true
	return r.closeErr
}

type revisionStreamTestStore struct{ reader *trackedRevisionReader }

func (s revisionStreamTestStore) PutReaderIfAbsent(context.Context, string, io.ReadSeeker, int64) error {
	return nil
}

func (s revisionStreamTestStore) OpenReader(context.Context, string) (io.ReadCloser, error) {
	return s.reader, nil
}

func TestCompareRevisionStreamsUsesBoundedBuffers(t *testing.T) {
	body := bytes.Repeat([]byte("a"), revisionStreamBufferSize*2+17)
	if err := compareRevisionStreams(context.Background(),
		&boundedRevisionReader{reader: bytes.NewReader(body), max: revisionStreamBufferSize},
		&boundedRevisionReader{reader: bytes.NewReader(body), max: revisionStreamBufferSize},
		int64(len(body)),
	); err != nil {
		t.Fatal(err)
	}
	different := bytes.Clone(body)
	different[len(different)-1] = 'b'
	if err := compareRevisionStreams(context.Background(), bytes.NewReader(body), bytes.NewReader(different), int64(len(body))); err == nil {
		t.Fatal("accepted different object bytes")
	}
	oversized := append(bytes.Clone(body), 'b')
	if err := compareRevisionStreams(context.Background(), bytes.NewReader(oversized), bytes.NewReader(body), int64(len(body))); err == nil {
		t.Fatal("accepted oversized object")
	}
	if err := compareRevisionStreams(context.Background(), bytes.NewReader(body[:len(body)-1]), bytes.NewReader(body), int64(len(body))); err == nil {
		t.Fatal("accepted short object")
	}
}

func TestCompareRevisionStreamsHonorsCanceledContext(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if err := compareRevisionStreams(ctx, bytes.NewReader([]byte("body")), bytes.NewReader([]byte("body")), 4); !errors.Is(err, context.Canceled) {
		t.Fatalf("error=%v", err)
	}
}

func TestRewindRevisionStreamRejectsShortAndOversizeSources(t *testing.T) {
	for _, tc := range []struct {
		name string
		body string
		size int64
	}{
		{name: "short", body: "abc", size: 4},
		{name: "oversize", body: "abc", size: 2},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if err := rewindRevisionStream(bytes.NewReader([]byte(tc.body)), tc.size); err == nil {
				t.Fatal("accepted mismatched source size")
			}
		})
	}
}

func TestValidateRevisionObjectStreamUsesConfiguredAndHardLimits(t *testing.T) {
	body := bytes.NewReader([]byte("body"))
	if err := validateRevisionObjectStream(body, 4, 3); err == nil {
		t.Fatal("accepted source above configured limit")
	}
	if err := validateRevisionObjectStream(bytes.NewReader(nil), revisionStreamHardLimit+1, 0); err == nil {
		t.Fatal("accepted source above hard limit")
	}
}

func TestVerifyExistingRevisionStreamClosesReader(t *testing.T) {
	reader := &trackedRevisionReader{Reader: bytes.NewReader([]byte("body"))}
	store := revisionStreamTestStore{reader: reader}
	if err := verifyExistingRevisionStream(context.Background(), store, "key", bytes.NewReader([]byte("body")), 4); err != nil {
		t.Fatal(err)
	}
	if !reader.closed {
		t.Fatal("existing reader was not closed")
	}
}

func TestVerifyExistingRevisionStreamRejectsCloseError(t *testing.T) {
	closeErr := errors.New("close failed")
	reader := &trackedRevisionReader{Reader: bytes.NewReader([]byte("body")), closeErr: closeErr}
	store := revisionStreamTestStore{reader: reader}
	if err := verifyExistingRevisionStream(context.Background(), store, "key", bytes.NewReader([]byte("body")), 4); !errors.Is(err, closeErr) {
		t.Fatalf("error=%v", err)
	}
	if !reader.closed {
		t.Fatal("existing reader was not closed")
	}
}

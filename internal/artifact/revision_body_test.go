package artifact

import (
	"bytes"
	"context"
	"errors"
	"io"
	"os"
	"path/filepath"
	"testing"
)

func TestRevisionBodyStagingLimitsHashRewindAndCleanup(t *testing.T) {
	for _, input := range [][]byte{nil, []byte{0, 255, 1, 0, 128}} {
		body, err := stageRevisionBody(context.Background(), bytes.NewReader(input), 5)
		if err != nil {
			t.Fatal(err)
		}
		name := body.file.Name()
		if body.size != int64(len(input)) || body.hash != revisionHash(input) {
			t.Fatalf("size=%d hash=%s", body.size, body.hash)
		}
		for i := 0; i < 2; i++ {
			if _, err := body.Seek(0, io.SeekStart); err != nil {
				t.Fatal(err)
			}
			got, err := io.ReadAll(body)
			if err != nil || !bytes.Equal(got, input) {
				t.Fatalf("read=%v err=%v", got, err)
			}
		}
		if err := body.Close(); err != nil {
			t.Fatal(err)
		}
		if _, err := os.Stat(name); !errors.Is(err, os.ErrNotExist) {
			t.Fatalf("temporary file remains: %v", err)
		}
		if err := body.Close(); err != nil {
			t.Fatalf("repeated close: %v", err)
		}
	}
}

func TestRevisionBodyStagingFailureRemovesTemporaryFile(t *testing.T) {
	temp := t.TempDir()
	t.Setenv("TMPDIR", temp)
	for _, test := range []struct {
		name   string
		reader io.Reader
		limit  int64
		want   error
	}{
		{"too large", bytes.NewReader([]byte("large")), 4, errRevisionBodySize},
		{"read error", io.MultiReader(bytes.NewReader([]byte("partial")), revisionBodyErrorReader{}), 100, io.ErrUnexpectedEOF},
	} {
		t.Run(test.name, func(t *testing.T) {
			if _, err := stageRevisionBody(context.Background(), test.reader, test.limit); !errors.Is(err, test.want) {
				t.Fatalf("error=%v want=%v", err, test.want)
			}
			files, err := filepath.Glob(filepath.Join(temp, "galpi-revision-*"))
			if err != nil || len(files) != 0 {
				t.Fatalf("files=%v err=%v", files, err)
			}
		})
	}
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if _, err := stageRevisionBody(ctx, bytes.NewReader([]byte("body")), 4); !errors.Is(err, context.Canceled) {
		t.Fatalf("cancel error=%v", err)
	}
}

type revisionBodyErrorReader struct{}

func (revisionBodyErrorReader) Read([]byte) (int, error) { return 0, io.ErrUnexpectedEOF }

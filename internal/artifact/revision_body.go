package artifact

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"os"
	"sync"
)

var errRevisionBodySize = errors.New("revision body exceeds size limit")

// The request owns this private file until every upload attempt finishes.
// Rewindable input lets generation retries reuse bytes without keeping them in RAM.
type stagedRevisionBody struct {
	file      *os.File
	size      int64
	hash      string
	closeOnce sync.Once
	closeErr  error
}

func stageRevisionBody(ctx context.Context, reader io.Reader, limit int64) (*stagedRevisionBody, error) {
	return stageRevisionBodyIn(ctx, reader, limit, "")
}

func stageRevisionBodyIn(ctx context.Context, reader io.Reader, limit int64, dir string) (*stagedRevisionBody, error) {
	if reader == nil || limit < 1 || limit > maxConfiguredBodyBytes {
		return nil, errors.New("invalid revision body staging input")
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	file, err := os.CreateTemp(dir, "galpi-revision-*")
	if err != nil {
		return nil, fmt.Errorf("create revision temporary file: %w", err)
	}
	body := &stagedRevisionBody{file: file}
	keep := false
	defer func() {
		if !keep {
			_ = body.Close()
		}
	}()
	digest := sha256.New()
	body.size, err = io.Copy(io.MultiWriter(file, digest), io.LimitReader(&contextReader{ctx: ctx, r: reader}, limit+1))
	if err != nil {
		return nil, fmt.Errorf("stage revision body: %w", err)
	}
	if body.size > limit {
		return nil, errRevisionBodySize
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	body.hash = hex.EncodeToString(digest.Sum(nil))
	if _, err := file.Seek(0, io.SeekStart); err != nil {
		return nil, err
	}
	keep = true
	return body, nil
}

func (b *stagedRevisionBody) Read(p []byte) (int, error) { return b.file.Read(p) }
func (b *stagedRevisionBody) Seek(offset int64, whence int) (int64, error) {
	return b.file.Seek(offset, whence)
}
func (b *stagedRevisionBody) Close() error {
	if b == nil {
		return nil
	}
	b.closeOnce.Do(func() {
		closeErr := b.file.Close()
		removeErr := os.Remove(b.file.Name())
		if errors.Is(removeErr, os.ErrNotExist) {
			removeErr = nil
		}
		b.closeErr = errors.Join(closeErr, removeErr)
	})
	return b.closeErr
}
